package workspace

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	coreworkspace "github.com/niq-run/niq/core/workers/workspace"
)

func envLookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestParseOptionsFlagsOverEnvOverConnectFile(t *testing.T) {
	dir := t.TempDir()
	connect := filepath.Join(dir, "block.txt")
	block := "NIQ_BUS_URL=http://file-gw:9527/p/demo/bus\n" +
		"NIQ_WORKER_ID=ws-file\n" +
		"NIQ_WORKER_CREDENTIAL=file-cred\n" +
		"# type=workspace\n"
	if err := os.WriteFile(connect, []byte(block), 0o600); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{
		EnvBusURL:     "http://env-gw:9527/p/demo/bus",
		EnvWorkerID:   "ws-env",
		EnvWorkerCred: "env-cred",
		EnvMounts:     `["/tmp/m1", "/tmp/m2"]`,
		EnvApprover:   "",
		EnvMode:       "readonly",
		EnvStateDir:   filepath.Join(dir, "state"),
		EnvHome:       filepath.Join(dir, "home"),
	}
	opts, action, err := ParseOptions([]string{
		"--connect-file", connect,
		"--bus-url", "http://flag-gw:9527/p/demo/bus",
		"--mount", "/tmp/flag-mount",
		"--approver", "flag-approver",
	}, envLookup(env))
	if err != nil {
		t.Fatalf("ParseOptions: %v", err)
	}
	if action != "" {
		t.Fatalf("action = %q", action)
	}
	if opts.cfg.BusURL != "http://flag-gw:9527/p/demo/bus" {
		t.Fatalf("bus url = %q, want flag value", opts.cfg.BusURL)
	}
	if opts.cfg.WorkerID != "ws-env" {
		t.Fatalf("worker id = %q, want env over file", opts.cfg.WorkerID)
	}
	if opts.cfg.Credential != "env-cred" {
		t.Fatalf("credential = %q, want env over file", opts.cfg.Credential)
	}
	if len(opts.cfg.Mounts) != 1 || opts.cfg.Mounts[0] != "/tmp/flag-mount" {
		t.Fatalf("mounts = %v, want flag mount over env", opts.cfg.Mounts)
	}
	if opts.cfg.Approver != "flag-approver" || !opts.cfg.ApproverExplicit {
		t.Fatalf("approver = %q explicit=%v", opts.cfg.Approver, opts.cfg.ApproverExplicit)
	}
	if opts.cfg.Mode != coreworkspace.ModeReadOnly {
		t.Fatalf("mode = %v, want readonly from env", opts.cfg.Mode)
	}
	if opts.cfg.StateDir != env[EnvStateDir] {
		t.Fatalf("state dir = %q", opts.cfg.StateDir)
	}
	if opts.cfg.ConfigPath != filepath.Join(env[EnvStateDir], "config.json") {
		t.Fatalf("config path = %q", opts.cfg.ConfigPath)
	}
}

func TestParseOptionsExplicitEmptyApproverDisables(t *testing.T) {
	env := map[string]string{
		EnvBusURL:     "http://gw/p/demo/bus",
		EnvWorkerID:   "ws",
		EnvWorkerCred: "cred",
	}
	opts, _, err := ParseOptions([]string{"--approver", ""}, envLookup(env))
	if err != nil {
		t.Fatalf("ParseOptions: %v", err)
	}
	if opts.cfg.Approver != "" || !opts.cfg.ApproverExplicit {
		t.Fatalf("approver = %q explicit=%v, want explicit empty", opts.cfg.Approver, opts.cfg.ApproverExplicit)
	}
	if opts.cfg.Mounts == nil || len(opts.cfg.Mounts) == 0 {
		t.Fatalf("default mount should be cwd, got %v", opts.cfg.Mounts)
	}
}

func TestParseOptionsDefaultApproverIsUser(t *testing.T) {
	env := map[string]string{
		EnvBusURL:     "http://gw/p/demo/bus",
		EnvWorkerID:   "ws",
		EnvWorkerCred: "cred",
	}
	opts, _, err := ParseOptions(nil, envLookup(env))
	if err != nil {
		t.Fatalf("ParseOptions: %v", err)
	}
	if opts.cfg.Approver != DefaultApprover || opts.cfg.ApproverExplicit {
		t.Fatalf("approver = %q explicit=%v, want implicit default", opts.cfg.Approver, opts.cfg.ApproverExplicit)
	}
}

func TestParseOptionsMissingConnectionNamesFields(t *testing.T) {
	_, _, err := ParseOptions(nil, envLookup(map[string]string{}))
	if err == nil || !strings.Contains(err.Error(), "NIQ_BUS_URL") || !strings.Contains(err.Error(), "NIQ_WORKER_CREDENTIAL") {
		t.Fatalf("error = %v, want all missing fields named", err)
	}
}

func TestParseOptionsJSONConnectFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "conn.json")
	if err := os.WriteFile(path, []byte(`{"bus_url":"http://json-gw/p/x/bus","worker_id":"ws-json","credential":"jcred"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	opts, _, err := ParseOptions([]string{"--connect-file", path}, envLookup(map[string]string{}))
	if err != nil {
		t.Fatalf("ParseOptions: %v", err)
	}
	if opts.cfg.BusURL != "http://json-gw/p/x/bus" || opts.cfg.WorkerID != "ws-json" || opts.cfg.Credential != "jcred" {
		t.Fatalf("cfg = %+v", opts.cfg)
	}
}

func TestParseOptionsMountsEnvCommaSeparated(t *testing.T) {
	env := map[string]string{
		EnvBusURL:     "http://gw/p/demo/bus",
		EnvWorkerID:   "ws",
		EnvWorkerCred: "cred",
		EnvMounts:     "/tmp/a, /tmp/b",
	}
	opts, _, err := ParseOptions(nil, envLookup(env))
	if err != nil {
		t.Fatalf("ParseOptions: %v", err)
	}
	if len(opts.cfg.Mounts) != 2 || opts.cfg.Mounts[0] != "/tmp/a" || opts.cfg.Mounts[1] != "/tmp/b" {
		t.Fatalf("mounts = %v", opts.cfg.Mounts)
	}
}

func TestParseOptionsInvalidMode(t *testing.T) {
	env := map[string]string{
		EnvBusURL:     "http://gw/p/demo/bus",
		EnvWorkerID:   "ws",
		EnvWorkerCred: "cred",
	}
	if _, _, err := ParseOptions([]string{"--mode", "weird"}, envLookup(env)); err == nil {
		t.Fatal("invalid mode must fail")
	}
}

func TestRunCLIHelpAndVersion(t *testing.T) {
	var out, errOut strings.Builder
	if err := RunCLI(nil, []string{"--help"}, &out, &errOut, "1.2.3"); err != nil {
		t.Fatalf("help: %v", err)
	}
	if !strings.Contains(out.String(), "niq-workspace") {
		t.Fatalf("help output = %q", out.String())
	}
	out.Reset()
	if err := RunCLI(nil, []string{"--version"}, &out, &errOut, "1.2.3"); err != nil {
		t.Fatalf("version: %v", err)
	}
	if strings.TrimSpace(out.String()) != "niq-workspace 1.2.3" {
		t.Fatalf("version output = %q", out.String())
	}
}

func TestInstanceLayoutAndResolution(t *testing.T) {
	home := t.TempDir()
	t.Setenv(EnvHome, home)
	t.Setenv(EnvInstance, "")
	t.Setenv(EnvStateDir, "")

	// Default flags/env path: instances/<worker-id> with worker.json + config.json.
	opts, _, err := ParseOptions([]string{
		"--bus-url", "http://gw/p/demo/bus",
		"--worker-id", "ws-default",
		"--credential", "cred",
	}, envLookup(map[string]string{}))
	if err != nil {
		t.Fatalf("ParseOptions: %v", err)
	}
	wantDir := filepath.Join(home, "workers", "workspace-worker", "instances", "ws-default")
	if opts.cfg.StateDir != wantDir {
		t.Fatalf("StateDir = %q, want %q", opts.cfg.StateDir, wantDir)
	}
	if opts.cfg.ConfigPath != filepath.Join(wantDir, "config.json") {
		t.Fatalf("ConfigPath = %q", opts.cfg.ConfigPath)
	}

	// Nothing configured yet.
	if _, _, _, ok, err := resolveInstance("", nil); err != nil || ok {
		t.Fatalf("empty resolveInstance ok=%v err=%v", ok, err)
	}

	// One instance auto-selects; two require an explicit choice.
	mk := func(name string) {
		dir := instanceDirFor(name)
		if err := SaveProfile(workerFilePath(dir), Profile{
			Version: 1, Type: WorkerType,
			BusURL: "http://gw/p/demo/bus", WorkerID: name, Credential: "cred",
		}); err != nil {
			t.Fatal(err)
		}
	}
	mk("alpha")
	name, dir, file, ok, err := resolveInstance("", nil)
	if err != nil || !ok || name != "alpha" || dir != instanceDirFor("alpha") || file != workerFilePath(dir) {
		t.Fatalf("single resolve = %q %q %q %v %v", name, dir, file, ok, err)
	}
	mk("beta")
	if _, _, _, _, err := resolveInstance("", nil); err == nil || !strings.Contains(err.Error(), "alpha") || !strings.Contains(err.Error(), "beta") {
		t.Fatalf("multiple resolve error = %v", err)
	}
	name, _, _, ok, err = resolveInstance("beta", nil)
	if err != nil || !ok || name != "beta" {
		t.Fatalf("explicit resolve = %q %v %v", name, ok, err)
	}
	// Environment selection and NIQ_STATE_DIR direct instance directory.
	name, _, _, ok, err = resolveInstance("", envLookup(map[string]string{EnvInstance: "alpha"}))
	if err != nil || !ok || name != "alpha" {
		t.Fatalf("env resolve = %q %v %v", name, ok, err)
	}
	custom := instanceDirFor("custom")
	if err := SaveProfile(workerFilePath(custom), Profile{
		Version: 1, Type: WorkerType,
		BusURL: "http://gw/p/demo/bus", WorkerID: "custom", Credential: "cred",
	}); err != nil {
		t.Fatal(err)
	}
	_, dir, _, ok, err = resolveInstance("", envLookup(map[string]string{EnvStateDir: custom}))
	if err != nil || !ok || dir != custom {
		t.Fatalf("state-dir resolve = %q %v %v", dir, ok, err)
	}
}

func TestNormalizeMountsExpandsHomeAndCleans(t *testing.T) {
	home, _ := os.UserHomeDir()
	got := NormalizeMounts([]string{"~/work", " rel/path ", ""})
	if len(got) != 2 {
		t.Fatalf("mounts = %v", got)
	}
	if got[0] != filepath.Join(home, "work") {
		t.Fatalf("home mount = %q", got[0])
	}
	if !filepath.IsAbs(got[1]) {
		t.Fatalf("relative mount not absolutized: %q", got[1])
	}
}
