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

func TestProfileSaveLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "worker.json")
	p := Profile{
		Version:    1,
		Type:       WorkerType,
		BusURL:     "http://gw:9527/p/demo/bus",
		WorkerID:   "ws-laptop",
		Credential: "secret-token",
	}
	if err := SaveProfile(path, p); err != nil {
		t.Fatalf("SaveProfile: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("worker.json mode = %o, want 600", got)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"mounts", "approver", "initial_mode", "state_dir"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("worker.json must only hold the bus binding, found %q: %s", forbidden, raw)
		}
	}
	loaded, ok, err := LoadProfile(path)
	if err != nil || !ok {
		t.Fatalf("LoadProfile ok=%v err=%v", ok, err)
	}
	if loaded.BusURL != p.BusURL || loaded.WorkerID != p.WorkerID || loaded.Credential != p.Credential {
		t.Fatalf("loaded = %+v", loaded)
	}
	if loaded.Version != 1 || loaded.Type != WorkerType {
		t.Fatalf("loaded version/type = %d/%q", loaded.Version, loaded.Type)
	}

	// Workspace settings live in config.json, not worker.json.
	mount := t.TempDir()
	declPath := filepath.Join(dir, "config.json")
	decl, existed, err := OpenConfigStore(declPath, []string{mount}, "user", "readonly")
	if err != nil || existed {
		t.Fatalf("OpenConfigStore existed=%v err=%v", existed, err)
	}
	if got := decl.Mounts(); len(got) != 1 || got[0] != mount {
		t.Fatalf("mounts = %v", got)
	}
	if got := decl.InitialMode(); got != "readonly" {
		t.Fatalf("initial mode = %q, want readonly", got)
	}
	decl2, existed, err := OpenConfigStore(declPath, []string{filepath.Join(dir, "other")}, "someone", "readwrite")
	if err != nil || !existed {
		t.Fatalf("reload existed=%v err=%v", existed, err)
	}
	if got := decl2.InitialMode(); got != "readonly" {
		t.Fatalf("persisted initial mode = %q, want readonly", got)
	}
}

func TestCollectStatusMergesDeclarationStateAndRuntime(t *testing.T) {
	stateDir := t.TempDir()
	mount := t.TempDir()
	if _, _, err := OpenConfigStore(configFilePath(stateDir), []string{mount}, "user", "readwrite"); err != nil {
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
	if _, err := os.Stat(filepath.Join(stateDir, "runtime.json")); err != nil {
		t.Fatalf("runtime.json not written: %v", err)
	}
	profile := &Profile{Version: 1, Type: WorkerType, BusURL: "http://gw/p/demo/bus", WorkerID: "ws", Credential: "cred"}
	rep := collectStatus(profile, stateDir)
	if !rep.Configured || !rep.Running {
		t.Fatalf("report configured=%v running=%v", rep.Configured, rep.Running)
	}
	if rep.Connection != ConnConnected || rep.PID != os.Getpid() || rep.Reconnects != 2 {
		t.Fatalf("report runtime = %+v", rep)
	}
	if rep.StateDir != stateDir {
		t.Fatalf("report state dir = %q, want %q", rep.StateDir, stateDir)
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
	rep = collectStatus(profile, stateDir)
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
	t.Setenv(EnvHome, t.TempDir())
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
	mount := t.TempDir()
	instanceDir, err := ensureDir(instanceDirFor(workerID))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenConfigStore(configFilePath(instanceDir), []string{mount}, "user", "readwrite"); err != nil {
		t.Fatal(err)
	}
	pPath := workerFilePath(instanceDir)
	profile := Profile{
		Version:    1,
		Type:       WorkerType,
		BusURL:     tb.url,
		WorkerID:   workerID,
		Credential: cred,
	}
	if err := SaveProfile(pPath, profile); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runDaemon(ctx, []string{"--worker-file", pPath}, io.Discard) }()

	var info *RuntimeInfo
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := readRuntime(instanceDir); ok && got.Status == ConnConnected {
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
	logData, err := os.ReadFile(workerLogPath(instanceDir))
	if err != nil || !strings.Contains(string(logData), "serving workspace") {
		t.Fatalf("worker log = %q err=%v", logData, err)
	}
	rep := collectStatus(&profile, instanceDir)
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
	if _, ok := readRuntime(instanceDir); ok {
		t.Fatal("runtime record must be cleared on clean stop")
	}

	// Bad credential: runDaemon returns an error and leaves an error record for
	// the TUI/status to explain.
	badProfile := profile
	badProfile.WorkerID = "ws-daemon-bad"
	badProfile.Credential = "not-a-token"
	badDir, err := ensureDir(instanceDirFor("ws-daemon-bad"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenConfigStore(configFilePath(badDir), []string{mount}, "user", "readwrite"); err != nil {
		t.Fatal(err)
	}
	badPath := workerFilePath(badDir)
	if err := SaveProfile(badPath, badProfile); err != nil {
		t.Fatal(err)
	}
	if err := runDaemon(context.Background(), []string{"--worker-file", badPath}, io.Discard); err == nil {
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
		scr:         screen.NewScreen(&buf, 0),
		mode:        tuiSetup,
		fields:      defaultSetupFields(nil, ""),
		actions:     make(chan tuiResult, 4),
		profilePath: filepath.Join(t.TempDir(), "worker.json"),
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
	s.profile = &Profile{
		Version: 1, Type: WorkerType,
		BusURL: "http://gw:9527/p/demo/bus", WorkerID: "ws-laptop", Credential: "secret",
	}
	instanceDir := t.TempDir()
	s.report = StatusReport{
		Configured: true, Running: true, PID: os.Getpid(), Connection: ConnConnected,
		BusURL: "http://gw:9527/p/demo/bus", WorkerID: "ws-laptop", StateDir: instanceDir,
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
