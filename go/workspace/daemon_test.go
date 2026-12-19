package workspace

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/niq-run/niq/app/client/tui/screen"
)

func TestProfileSaveLoadAndConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "profile.json")
	mount := t.TempDir()
	p := Profile{
		BusURL:           "http://gw:9527/p/demo/bus",
		WorkerID:         "ws-laptop",
		Credential:       "secret-token",
		Mounts:           []string{mount},
		Approver:         "user",
		ApproverExplicit: true,
		StateDir:         filepath.Join(dir, "state"),
	}
	if err := SaveProfile(path, p); err != nil {
		t.Fatalf("SaveProfile: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("profile mode = %o, want 600", got)
	}
	loaded, ok, err := LoadProfile(path)
	if err != nil || !ok {
		t.Fatalf("LoadProfile ok=%v err=%v", ok, err)
	}
	if loaded.BusURL != p.BusURL || loaded.WorkerID != p.WorkerID || loaded.Credential != p.Credential {
		t.Fatalf("loaded = %+v", loaded)
	}
	if len(loaded.Mounts) != 1 || loaded.Mounts[0] != p.Mounts[0] {
		t.Fatalf("mounts = %v", loaded.Mounts)
	}
	cfg := loaded.Config()
	if cfg.StateDir != p.StateDir || cfg.WorkerID != p.WorkerID || cfg.BusURL != p.BusURL {
		t.Fatalf("config = %+v", cfg)
	}
}

func TestCollectStatusMergesDeclarationStateAndRuntime(t *testing.T) {
	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	mount := t.TempDir()
	if _, _, err := OpenConfigStore(filepath.Join(stateDir, "config.json"), []string{mount}, "user"); err != nil {
		t.Fatal(err)
	}
	if err := NewStateStore(filepath.Join(stateDir, "state.json")).Save([]byte(`{"mode":"readonly"}`)); err != nil {
		t.Fatal(err)
	}
	if err := writeRuntime(stateDir, &RuntimeInfo{
		PID:           os.Getpid(),
		BusURL:        "http://gw/p/demo/bus",
		WorkerID:      "ws",
		StateDir:      stateDir,
		LogPath:       workerLogPath(stateDir),
		Status:        ConnConnected,
		Started:       nowRFC3339(),
		LastConnected: nowRFC3339(),
		Reconnects:    2,
	}); err != nil {
		t.Fatal(err)
	}
	profile := &Profile{BusURL: "http://gw/p/demo/bus", WorkerID: "ws", Credential: "cred", StateDir: stateDir}
	rep := collectStatus(profile, filepath.Join(dir, "profile.json"))
	if !rep.Configured || !rep.Running {
		t.Fatalf("report configured=%v running=%v", rep.Configured, rep.Running)
	}
	if rep.Connection != ConnConnected || rep.PID != os.Getpid() || rep.Reconnects != 2 {
		t.Fatalf("report runtime = %+v", rep)
	}
	if rep.Mode != "readonly" || rep.Approver != "user" || len(rep.Mounts) != 1 || rep.Mounts[0] != mount {
		t.Fatalf("report workspace = %+v", rep)
	}
	// JSON shape must never include the credential.
	raw, _ := json.Marshal(rep)
	if strings.Contains(string(raw), "cred") {
		t.Fatalf("status JSON leaked credential: %s", raw)
	}

	// A dead pid reads as stopped, and stale error records keep their message.
	if err := writeRuntime(stateDir, &RuntimeInfo{
		PID:    999999,
		Status: ConnError, LastError: "bad credential",
		StateDir: stateDir,
	}); err != nil {
		t.Fatal(err)
	}
	rep = collectStatus(profile, "")
	if rep.Running || rep.Connection != ConnError || rep.LastError != "bad credential" {
		t.Fatalf("dead runtime report = %+v", rep)
	}
}

func TestParseConnectText(t *testing.T) {
	vals, err := parseConnectText("NIQ_BUS_URL=http://gw:9527/p/demo/bus\nNIQ_WORKER_ID=ws\nNIQ_WORKER_CREDENTIAL=tok\n# type=workspace\n")
	if err != nil {
		t.Fatal(err)
	}
	if vals[EnvBusURL] != "http://gw:9527/p/demo/bus" || vals[EnvWorkerID] != "ws" || vals[EnvWorkerCred] != "tok" {
		t.Fatalf("vals = %v", vals)
	}
	vals, err = parseConnectText(`{"bus_url":"http://gw/p/x/bus","worker_id":"id","credential":"c"}`)
	if err != nil {
		t.Fatal(err)
	}
	if vals[EnvBusURL] != "http://gw/p/x/bus" || vals[EnvWorkerID] != "id" || vals[EnvWorkerCred] != "c" {
		t.Fatalf("json vals = %v", vals)
	}
	if _, err := parseConnectText("not a block"); err == nil {
		t.Fatal("malformed block must fail")
	}
}

func TestRunDaemonLifecycleAndBadCredential(t *testing.T) {
	tb := newTestBus(t)
	oldWriter := log.Writer()
	oldFlags := log.Flags()
	log.SetOutput(io.Discard)
	t.Cleanup(func() {
		log.SetOutput(oldWriter)
		log.SetFlags(oldFlags)
	})

	workerID := "ws-daemon"
	cred := tb.token(workerID, "workspace")
	dir := t.TempDir()
	mount := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	pPath := filepath.Join(dir, "profile.json")
	profile := Profile{
		BusURL:     tb.url,
		WorkerID:   workerID,
		Credential: cred,
		Mounts:     []string{mount},
		Approver:   "user",
		StateDir:   stateDir,
	}
	if err := SaveProfile(pPath, profile); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runDaemon(ctx, []string{"--profile", pPath}, io.Discard) }()

	var info *RuntimeInfo
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := readRuntime(stateDir); ok && got.Status == ConnConnected {
			info = got
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if info == nil {
		cancel()
		t.Fatal("daemon never reported connected status")
	}
	if info.PID != os.Getpid() || info.BusURL != tb.url || info.WorkerID != workerID {
		t.Fatalf("runtime info = %+v", info)
	}
	logData, err := os.ReadFile(workerLogPath(stateDir))
	if err != nil || !strings.Contains(string(logData), "serving workspace") {
		t.Fatalf("worker log = %q err=%v", logData, err)
	}
	rep := collectStatus(&profile, pPath)
	if !rep.Running || rep.Connection != ConnConnected || len(rep.Mounts) != 1 {
		t.Fatalf("status report = %+v", rep)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("daemon run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon did not stop")
	}
	if _, ok := readRuntime(stateDir); ok {
		t.Fatal("runtime record must be cleared on clean stop")
	}

	// Bad credential: runDaemon returns an error and leaves an error record for
	// the TUI/status to explain.
	badProfile := profile
	badProfile.WorkerID = "ws-daemon-bad"
	badProfile.Credential = "not-a-token"
	badDir := filepath.Join(dir, "bad")
	badProfile.StateDir = badDir
	badPath := filepath.Join(dir, "bad-profile.json")
	if err := SaveProfile(badPath, badProfile); err != nil {
		t.Fatal(err)
	}
	if err := runDaemon(context.Background(), []string{"--profile", badPath}, io.Discard); err == nil {
		t.Fatal("bad credential daemon must fail")
	}
	if got, ok := readRuntime(badDir); !ok || got.Status != ConnError || got.LastError == "" {
		t.Fatalf("bad credential runtime = %+v ok=%v", got, ok)
	}
}

func TestTUISetupPasteAndRender(t *testing.T) {
	var buf bytes.Buffer
	s := &tuiState{
		version:     "test",
		profilePath: filepath.Join(t.TempDir(), "profile.json"),
		scr:         screen.NewScreen(&buf, 0),
		mode:        tuiSetup,
		fields:      defaultSetupFields(nil),
	}
	s.applyPaste("NIQ_BUS_URL=http://gw:9527/p/demo/bus\nNIQ_WORKER_ID=ws-laptop\nNIQ_WORKER_CREDENTIAL=secret\n# type=workspace\n")
	if s.fields[0].value != "http://gw:9527/p/demo/bus" || s.fields[1].value != "ws-laptop" || s.fields[2].value != "secret" {
		t.Fatalf("pasted fields = %+v", s.fields)
	}
	s.focus = 2
	s.renderSetup()
	out := buf.String()
	for _, want := range []string{"Connect a remote workspace worker", "Bus URL", "Credential", "http://gw:9527/p/demo/bus"} {
		if !strings.Contains(out, want) {
			t.Fatalf("setup render missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "secret") {
		t.Fatalf("credential leaked in setup render:\n%s", out)
	}

	buf.Reset()
	s.mode = tuiDashboard
	s.profile = &Profile{BusURL: "http://gw:9527/p/demo/bus", WorkerID: "ws-laptop", Credential: "secret", Mounts: []string{"/tmp/work"}, StateDir: t.TempDir()}
	s.report = StatusReport{
		Configured: true, Running: true, PID: os.Getpid(), Connection: ConnConnected,
		BusURL: "http://gw:9527/p/demo/bus", WorkerID: "ws-laptop", StateDir: s.profile.StateDir,
		Mounts: []string{"/tmp/work"}, Mode: "readwrite", Approver: "user", Reconnects: 1,
		Started: nowRFC3339(),
	}
	s.logs = []string{"one line", "two line"}
	s.renderDashboard()
	out = buf.String()
	for _, want := range []string{"remote workspace worker", "connected", "ws-laptop", "/tmp/work", "readwrite", "one line"} {
		if !strings.Contains(out, want) {
			t.Fatalf("dashboard render missing %q:\n%s", want, out)
		}
	}
}
