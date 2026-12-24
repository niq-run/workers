package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/niq-run/niq/core/itfs/bus"
	"github.com/niq-run/niq/core/itfs/event"
	"github.com/niq-run/niq/core/runtime/eventbus"
	"github.com/niq-run/niq/core/runtime/transport/httptrans"
	coreworkspace "github.com/niq-run/niq/core/workers/workspace"
)

// testBus starts a real HTTP/SSE bus server with an in-memory registry and
// token signer. It exercises the same transport a remote worker dials in
// production.
type testBus struct {
	t        *testing.T
	registry *eventbus.MemoryIdentityRegistry
	signer   *eventbus.TokenSigner
	engine   *eventbus.Engine
	srv      *httptrans.Server
	url      string
	cancel   context.CancelFunc
}

func newTestBus(t *testing.T) *testBus {
	t.Helper()
	reg := eventbus.NewMemoryIdentityRegistry()
	signer := eventbus.NewTokenSigner([]byte("workspaceworker-test-secret"))
	eng := eventbus.NewEngine(reg, nil)
	srv := httptrans.NewServer(eng, reg, signer, "127.0.0.1:0")
	addr, err := srv.Bind()
	if err != nil {
		t.Fatalf("bind test bus: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = srv.Start(ctx) }()
	tb := &testBus{
		t: t, registry: reg, signer: signer, engine: eng, srv: srv,
		url: "http://" + addr, cancel: cancel,
	}
	t.Cleanup(cancel)
	return tb
}

func (b *testBus) token(id, typ string) string {
	b.t.Helper()
	tok, err := b.signer.Mint(id, time.Hour)
	if err != nil {
		b.t.Fatalf("mint %s: %v", id, err)
	}
	err = b.registry.Register(bus.Identity{
		WorkerID:       id,
		Type:           typ,
		Remote:         true,
		Credential:     tok,
		PublishAllow:   []event.PublishPattern{event.NewPublishPattern("*")},
		SubscribeAllow: []event.EventPattern{event.NewPattern("*")},
	})
	if err != nil {
		b.t.Fatalf("register %s: %v", id, err)
	}
	return tok
}

// testPeer is an ordinary remote participant used to call the worker under
// test. It connects over the real SSE transport.
type testPeer struct {
	id       string
	ws       *httptrans.WorkerSide
	in       <-chan event.Event
	events   chan event.Event
	stop     chan struct{}
	mu       sync.Mutex
	seen     []event.Event
	failures chan error
}

func (b *testBus) peer(id string) *testPeer {
	b.t.Helper()
	tok := b.token(id, "e2e")
	ctx, cancel := context.WithCancel(context.Background())
	ws := httptrans.NewWorkerSide(b.url, id, tok)
	if err := ws.Connect(ctx, b.url); err != nil {
		cancel()
		b.t.Fatalf("connect peer %s: %v", id, err)
	}
	in, err := ws.Receive(ctx)
	if err != nil {
		cancel()
		b.t.Fatalf("receive peer %s: %v", id, err)
	}
	p := &testPeer{id: id, ws: ws, in: in, events: make(chan event.Event, 128), stop: make(chan struct{}), failures: make(chan error, 1)}
	go func() {
		for {
			select {
			case evt, ok := <-in:
				if !ok {
					close(p.events)
					return
				}
				p.mu.Lock()
				p.seen = append(p.seen, evt)
				p.mu.Unlock()
				select {
				case p.events <- evt:
				case <-p.stop:
					return
				}
			case <-ctx.Done():
				close(p.events)
				return
			}
		}
	}()
	b.t.Cleanup(func() {
		close(p.stop)
		cancel()
		_ = ws.Close()
	})
	return p
}

func (p *testPeer) send(evt event.Event, targets ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return p.ws.Send(ctx, evt, targets...)
}

// await waits for an event matching pred, skipping earlier traffic.
func (p *testPeer) await(t *testing.T, what string, timeout time.Duration, pred func(event.Event) bool) event.Event {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case evt, ok := <-p.events:
			if !ok {
				t.Fatalf("peer %s stream closed while waiting for %s", p.id, what)
			}
			if pred(evt) {
				return evt
			}
		case <-deadline:
			p.mu.Lock()
			seen := append([]event.Event(nil), p.seen...)
			p.mu.Unlock()
			t.Fatalf("timed out waiting for %s on %s; seen=%d", what, p.id, len(seen))
			return event.Event{}
		}
	}
}

// call sends a tool/capability request and returns its terminal reply.
func (p *testPeer) call(t *testing.T, target, typ string, args map[string]any, timeout time.Duration) event.Event {
	t.Helper()
	req := event.New(event.EventType(typ), p.id, args)
	req.RequestId = fmt.Sprintf("%s-%s-%d", p.id, typ, time.Now().UnixNano())
	if err := p.send(req, target); err != nil {
		t.Fatalf("send %s: %v", typ, err)
	}
	return p.await(t, typ+" reply", timeout, func(evt event.Event) bool {
		return evt.RequestId == req.RequestId &&
			(evt.Type == event.TypeRequestCompleted || evt.Type == event.TypeRequestFailed || evt.Type == event.TypeRequestRejected)
	})
}

func resultText(evt event.Event) string {
	if s, ok := evt.Payload["result"].(string); ok {
		return s
	}
	return ""
}

func waitReady(t *testing.T, p *testPeer, workerID string) {
	t.Helper()
	p.await(t, "workspace ready", 5*time.Second, func(evt event.Event) bool {
		return evt.Type == event.TypeWorkerReady && evt.WorkerId == workerID
	})
}

func startWorker(t *testing.T, tb *testBus, cfg Config) (context.CancelFunc, <-chan error) {
	t.Helper()
	if cfg.BusURL == "" {
		cfg.BusURL = tb.url
	}
	if cfg.Credential == "" {
		cfg.Credential = tb.token(cfg.WorkerID, "workspace")
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- Run(ctx, cfg)
		close(errCh)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-errCh:
		case <-time.After(1 * time.Second):
		}
	})
	return cancel, errCh
}

func waitErr(t *testing.T, cancel context.CancelFunc, errCh <-chan error) {
	t.Helper()
	cancel()
	select {
	case err, ok := <-errCh:
		if ok && err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}

func TestRunEndToEndParityAndPersistence(t *testing.T) {
	tb := newTestBus(t)
	user := tb.peer("user")
	mount := t.TempDir()
	extra := t.TempDir()
	stateDir := t.TempDir()
	workerID := "ws-remote"
	cred := tb.token(workerID, "workspace")

	cfg := Config{
		WorkerID:   workerID,
		Credential: cred,
		Mounts:     []string{mount},
		Approver:   "user",
		StateDir:   stateDir,
	}
	cancel, errCh := startWorker(t, tb, cfg)
	waitReady(t, user, workerID)

	// Presence/contract: discover index reports the workspace type and the
	// same capabilities as the built-in worker.
	discover := user.call(t, workerID, string(event.TypeWorkerDiscover), map[string]any{}, 5*time.Second)
	if discover.Type != event.TypeRequestCompleted {
		t.Fatalf("discover reply = %s (%+v)", discover.Type, discover.Payload)
	}
	if discover.Payload["type"] != "workspace" {
		t.Fatalf("discover type = %v, want workspace", discover.Payload["type"])
	}
	rawCaps, _ := json.Marshal(discover.Payload["responds_to"])
	for _, want := range []string{"read", "write", "bash", "mount.add", "mode.set", "approver.set", "approval.decision", "skills", "worker.readme"} {
		if !strings.Contains(string(rawCaps), `"event":"`+want+`"`) {
			t.Fatalf("discover missing capability %q: %s", want, rawCaps)
		}
	}

	// write / read / bash over the real remote transport.
	reply := user.call(t, workerID, "write", map[string]any{"path": "a.txt", "content": "hello remote"}, 5*time.Second)
	if reply.Type != event.TypeRequestCompleted {
		t.Fatalf("write = %s %+v", reply.Type, reply.Payload)
	}
	if got, err := os.ReadFile(filepath.Join(mount, "a.txt")); err != nil || string(got) != "hello remote" {
		t.Fatalf("written file = %q, %v", got, err)
	}
	reply = user.call(t, workerID, "read", map[string]any{"path": "a.txt"}, 5*time.Second)
	if reply.Type != event.TypeRequestCompleted || !strings.Contains(resultText(reply), "hello remote") {
		t.Fatalf("read = %s %q", reply.Type, resultText(reply))
	}
	reply = user.call(t, workerID, "bash", map[string]any{"command": "printf shell-ok"}, 5*time.Second)
	if reply.Type != event.TypeRequestCompleted || !strings.Contains(resultText(reply), "shell-ok") {
		t.Fatalf("bash = %s %q", reply.Type, resultText(reply))
	}

	// Readme reflects the live declaration.
	readme := user.call(t, workerID, string(event.TypeWorkerReadme), nil, 5*time.Second)
	if readme.Type != event.TypeRequestCompleted || !strings.Contains(resultText(readme), mount) {
		t.Fatalf("readme = %s %q", readme.Type, resultText(readme))
	}

	// Runtime mount.add from the approver persists into config.json.
	reply = user.call(t, workerID, string(coreworkspace.TypeMountAdd), map[string]any{"path": extra}, 5*time.Second)
	if reply.Type != event.TypeRequestCompleted {
		t.Fatalf("mount.add = %s %+v", reply.Type, reply.Payload)
	}
	cfgBytes, err := os.ReadFile(filepath.Join(stateDir, "config.json"))
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if !strings.Contains(string(cfgBytes), extra) {
		t.Fatalf("config.json does not contain added mount: %s", cfgBytes)
	}

	// Read-only mode persists in state.json.
	reply = user.call(t, workerID, string(coreworkspace.TypeModeSet), map[string]any{"mode": "readonly"}, 5*time.Second)
	if reply.Type != event.TypeRequestCompleted {
		t.Fatalf("mode.set = %s %+v", reply.Type, reply.Payload)
	}
	reply = user.call(t, workerID, "write", map[string]any{"path": "nope.txt", "content": "x"}, 5*time.Second)
	if reply.Type != event.TypeRequestFailed || !strings.Contains(reply.Payload["error"].(string), "read-only") {
		t.Fatalf("write in readonly = %s %+v", reply.Type, reply.Payload)
	}

	// Stop and restart: declaration (mounts) and snapshot (mode) both restore.
	waitErr(t, cancel, errCh)
	if _, err := os.Stat(filepath.Join(stateDir, "state.json")); err != nil {
		t.Fatalf("state.json not written: %v", err)
	}

	// Restart with DIFFERENT initial mount/approver: existing declaration wins.
	cfg2 := Config{
		WorkerID:   workerID,
		Credential: cred,
		Mounts:     []string{t.TempDir()},
		Approver:   "",
		StateDir:   stateDir,
	}
	cancel2, errCh2 := startWorker(t, tb, cfg2)
	waitReady(t, user, workerID)

	reply = user.call(t, workerID, string(coreworkspace.TypeMountList), map[string]any{}, 5*time.Second)
	if reply.Type != event.TypeRequestCompleted {
		t.Fatalf("mount.list after restart = %s %+v", reply.Type, reply.Payload)
	}
	encoded, _ := json.Marshal(reply.Payload)
	if !strings.Contains(string(encoded), mount) || !strings.Contains(string(encoded), extra) {
		t.Fatalf("mount.list after restart = %s, want original + added mounts", encoded)
	}

	// Restored mode is still read-only: read still works, the mutating tool
	// is rejected, and the readme reports the restored mode.
	readme = user.call(t, workerID, string(event.TypeWorkerReadme), nil, 5*time.Second)
	if readme.Type != event.TypeRequestCompleted || !strings.Contains(resultText(readme), "- mode: readonly") {
		t.Fatalf("readme after restart = %s %q, want restored read-only mode", readme.Type, resultText(readme))
	}
	reply = user.call(t, workerID, "read", map[string]any{"path": "a.txt"}, 5*time.Second)
	if reply.Type != event.TypeRequestCompleted {
		t.Fatalf("read after restart = %s %+v", reply.Type, reply.Payload)
	}
	reply = user.call(t, workerID, "write", map[string]any{"path": "b.txt", "content": "x"}, 5*time.Second)
	if reply.Type != event.TypeRequestFailed {
		t.Fatalf("write after restart = %s %+v, want rejected in restored read-only mode", reply.Type, reply.Payload)
	}
	errText, _ := reply.Payload["error"].(string)
	if !strings.Contains(errText, "read-only") && !strings.Contains(errText, "does not serve") {
		t.Fatalf("write after restart error = %q, want read-only rejection", errText)
	}

	waitErr(t, cancel2, errCh2)
}

func TestApprovalFlowOverRemoteBus(t *testing.T) {
	tb := newTestBus(t)
	user := tb.peer("user")
	mount := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("approved content"), 0o644); err != nil {
		t.Fatal(err)
	}
	stateDir := t.TempDir()
	cfg := Config{
		WorkerID: "ws-approval-remote",
		Mounts:   []string{mount},
		Approver: "user",
		StateDir: stateDir,
	}
	cancel, errCh := startWorker(t, tb, cfg)
	waitReady(t, user, cfg.WorkerID)

	// Escaping read parks and sends approval.request to user.
	call := event.New("read", user.id, map[string]any{"path": outsideFile})
	call.RequestId = "escape-read-1"
	if err := user.send(call, cfg.WorkerID); err != nil {
		t.Fatalf("send read: %v", err)
	}
	appr := user.await(t, "approval.request", 5*time.Second, func(evt event.Event) bool {
		return evt.Type == event.TypeApprovalRequest && evt.WorkerId == cfg.WorkerID
	})
	if appr.Payload["path"] != outsideFile || appr.Payload["action"] != "mount.add" {
		t.Fatalf("approval.request payload = %+v", appr.Payload)
	}
	decision := event.New(event.TypeApprovalDecision, "user", map[string]any{"approved": true})
	decision.RequestId = appr.RequestId
	if err := user.send(decision, cfg.WorkerID); err != nil {
		t.Fatalf("send decision: %v", err)
	}
	complete := user.await(t, "parked read completion", 5*time.Second, func(evt event.Event) bool {
		return evt.RequestId == call.RequestId && evt.Type == event.TypeRequestCompleted
	})
	if !strings.Contains(resultText(complete), "approved content") {
		t.Fatalf("approved read result = %q", resultText(complete))
	}

	// Approved mount persisted to declaration.
	raw, err := os.ReadFile(filepath.Join(stateDir, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), outside) {
		t.Fatalf("approved mount missing from declaration: %s", raw)
	}

	waitErr(t, cancel, errCh)
}

func TestRunFailsFastOnBadCredential(t *testing.T) {
	tb := newTestBus(t)
	_ = tb.token("ws-bad", "workspace")
	cfg := Config{
		BusURL:     tb.url,
		WorkerID:   "ws-bad",
		Credential: "not-a-valid-token",
		Mounts:     []string{t.TempDir()},
		StateDir:   t.TempDir(),
	}
	err := Run(context.Background(), cfg)
	if err == nil {
		t.Fatal("Run with a bad credential must fail")
	}
	if !strings.Contains(err.Error(), "connect") {
		t.Fatalf("error = %v, want connect failure", err)
	}
}

func TestRunRequiresConnectionFields(t *testing.T) {
	cases := []Config{
		{BusURL: "http://x", Credential: "c"},
		{BusURL: "http://x", WorkerID: "w"},
		{WorkerID: "w", Credential: "c"},
	}
	for i, cfg := range cases {
		if err := Run(context.Background(), cfg); err == nil {
			t.Fatalf("case %d: Run accepted incomplete connection config", i)
		}
	}
}

func TestOpenConfigStoreCreateAndPatch(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	store, existed, err := OpenConfigStore(path, []string{"/tmp/a"}, "user", "readwrite")
	if err != nil {
		t.Fatalf("OpenConfigStore: %v", err)
	}
	if existed {
		t.Fatal("new config should report existed=false")
	}
	if got := store.Mounts(); len(got) != 1 || got[0] != "/tmp/a" {
		t.Fatalf("mounts = %v", got)
	}
	if err := store.Patch(map[string]any{"mounts": []string{"/tmp/a", "/tmp/b"}}); err != nil {
		t.Fatalf("patch mounts: %v", err)
	}
	if err := store.Patch(map[string]any{"approver": ""}); err != nil {
		t.Fatalf("patch approver: %v", err)
	}
	if got := store.Approver(); got != "" {
		t.Fatalf("approver = %q, want explicit empty", got)
	}
	// Reload: persisted declaration wins over bootstrap values.
	store2, existed, err := OpenConfigStore(path, []string{"/tmp/other"}, "someone", "readwrite")
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if !existed {
		t.Fatal("reload should report existed=true")
	}
	if got := store2.Mounts(); len(got) != 2 || got[1] != "/tmp/b" {
		t.Fatalf("reloaded mounts = %v", got)
	}
	if got := store2.Approver(); got != "" {
		t.Fatalf("reloaded approver = %q, want empty preserved", got)
	}
}

func TestConfigStorePreservesUnknownFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"mounts":["/tmp/a"],"approver":"user","future_setting":{"x":1}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	store, existed, err := OpenConfigStore(path, nil, "", "readwrite")
	if err != nil || !existed {
		t.Fatalf("open: existed=%v err=%v", existed, err)
	}
	if err := store.Patch(map[string]any{"approver": "reason"}); err != nil {
		t.Fatalf("patch: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if _, ok := m["future_setting"]; !ok {
		t.Fatalf("unknown field dropped: %s", raw)
	}
	if m["approver"] != "reason" {
		t.Fatalf("approver = %v", m["approver"])
	}
}

func TestConfigStorePatchValidationLeavesStoreUnchanged(t *testing.T) {
	store, _, err := OpenConfigStore(filepath.Join(t.TempDir(), "config.json"), []string{"/tmp/a"}, "user", "readwrite")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Patch(map[string]any{"mounts": []string{}}); err == nil {
		t.Fatal("empty mounts patch must fail")
	}
	if err := store.Patch(map[string]any{"approver": 42}); err == nil {
		t.Fatal("non-string approver must fail")
	}
	if got := store.Mounts(); len(got) != 1 || got[0] != "/tmp/a" {
		t.Fatalf("mounts changed after failed patch: %v", got)
	}
	if got := store.Approver(); got != "user" {
		t.Fatalf("approver changed after failed patch: %q", got)
	}
}

func TestStateStoreAndCheckpointer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	st := NewStateStore(path)
	if _, ok, err := st.Load(); err != nil || ok {
		t.Fatalf("missing load ok=%v err=%v, want false,nil", ok, err)
	}
	if err := st.Save([]byte(`{"mode":"readonly"}`)); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, ok, err := st.Load()
	if err != nil || !ok || string(got) != `{"mode":"readonly"}` {
		t.Fatalf("load = %q ok=%v err=%v", got, ok, err)
	}

	seq := 0
	cp := NewCheckpointer(st, func() ([]byte, error) {
		seq++
		return []byte(fmt.Sprintf(`{"seq":%d}`, seq)), nil
	})
	if err := cp.Checkpoint(); err != nil {
		t.Fatalf("checkpoint 1: %v", err)
	}
	if err := cp.Checkpoint(); err != nil {
		t.Fatalf("checkpoint 2: %v", err)
	}
	got, _, _ = st.Load()
	if string(got) != `{"seq":2}` {
		t.Fatalf("state = %q, want seq 2", got)
	}

	// A snapshot error propagates without overwriting the last good state.
	bad := NewCheckpointer(st, func() ([]byte, error) { return nil, errors.New("boom") })
	if err := bad.Checkpoint(); err == nil {
		t.Fatal("checkpoint error must propagate")
	}
	got, _, _ = st.Load()
	if string(got) != `{"seq":2}` {
		t.Fatalf("state overwritten on error: %q", got)
	}
}

func TestWriteFileAtomicLeavesNoTempOnSuccess(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "x.json")
	if err := writeFileAtomic(path, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(path)
	if string(raw) != "hello" {
		t.Fatalf("content = %q", raw)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("dir entries = %v, want only x.json", entries)
	}
}
