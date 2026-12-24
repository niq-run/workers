package workspace

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	coreworkspace "github.com/niq-run/niq/core/workers/workspace"
)

// Env var names shared with the rest of niq. The bus trio is the connect block
// the gateway/WebUI hands out for a remote worker (and the supervisor
// convention for a managed-process child).
const (
	EnvBusURL     = "NIQ_BUS_URL"
	EnvWorkerID   = "NIQ_WORKER_ID"
	EnvWorkerCred = "NIQ_WORKER_CREDENTIAL"
	EnvStateDir   = "NIQ_STATE_DIR"
	EnvHome       = "NIQ_HOME"
	EnvInstance   = "NIQ_WORKER_INSTANCE"

	EnvMounts   = "NIQ_WORKSPACE_MOUNTS"
	EnvApprover = "NIQ_WORKSPACE_APPROVER"
	EnvMode     = "NIQ_WORKSPACE_MODE"
	EnvConfig   = "NIQ_WORKSPACE_CONFIG"
)

// resolvedOptions is the resolved configuration ParseOptions returns.
type resolvedOptions struct {
	cfg Config
}

// RunCLI is the niq-workspace command dispatcher.
//
// Bare `niq-workspace` opens the interactive TUI (which manages the background
// daemon); `run` is the foreground service mode; `start`/`status`/`stop`/
// `restart` drive the background daemon; flags at the root remain a
// backwards-compatible alias for `run`.
func RunCLI(ctx context.Context, args []string, stdout, stderr io.Writer, version string) error {
	if len(args) > 0 {
		switch args[0] {
		case "help", "--help", "-h":
			fmt.Fprint(stdout, usageText())
			return nil
		case "version", "--version", "-v":
			fmt.Fprintf(stdout, "niq-workspace %s\n", version)
			return nil
		case "status", "s":
			return runStatus(args[1:], stdout)
		case "stop":
			return runStop(args[1:], stdout)
		case "restart":
			return runRestart(ctx, args[1:], stdout, stderr)
		case "start", "up":
			return runStart(ctx, args[1:], stdout, stderr)
		case "run":
			return runForeground(ctx, args[1:], stdout)
		case "tui":
			return runTUI(ctx, stdout, stderr, version)
		case "_daemon":
			return runDaemon(ctx, args[1:], stderr)
		}
	}
	if len(args) == 0 {
		return runTUI(ctx, stdout, stderr, version)
	}
	// Legacy root flags (`niq-workspace --bus-url ...`) keep running the worker
	// in the foreground, so existing supervisors/unit files keep working.
	return runForeground(ctx, args, stdout)
}

func runForeground(ctx context.Context, args []string, stdout io.Writer) error {
	opts, action, err := ParseOptions(args, os.LookupEnv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	switch action {
	case "help":
		fmt.Fprint(stdout, usageText())
		return nil
	case "version":
		fmt.Fprintln(stdout, "niq-workspace")
		return nil
	}
	return Run(ctx, opts.cfg)
}

// ParseOptions resolves CLI flags over environment over an optional connect
// file. It is exported so tests and embedders can inspect the resolved config.
// The returned action is "help", "version", or "".
func ParseOptions(args []string, lookupEnv func(string) (string, bool)) (resolvedOptions, string, error) {
	var (
		busURL      string
		workerID    string
		credential  string
		connectFile string
		stateDir    string
		instance    string
		configPath  string
		approver    string
		mode        string
		mountFlags  multiString
		showVersion bool
		showHelp    bool
	)

	fs := flag.NewFlagSet("niq-workspace", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&busURL, "bus-url", "", "bus URL (default $NIQ_BUS_URL, else connect file)")
	fs.StringVar(&workerID, "worker-id", "", "worker identity (default $NIQ_WORKER_ID, else connect file)")
	fs.StringVar(&credential, "credential", "", "bus credential (default $NIQ_WORKER_CREDENTIAL, else connect file)")
	fs.StringVar(&connectFile, "connect-file", "", "read NIQ_BUS_URL / NIQ_WORKER_ID / NIQ_WORKER_CREDENTIAL from an env block or JSON file")
	fs.Var(&mountFlags, "mount", "initial mount directory (repeatable; used only if no declaration exists yet)")
	fs.StringVar(&approver, "approver", "", "initial approver worker id; empty disables approvals (default user)")
	fs.StringVar(&mode, "mode", "", "initial mode: readwrite (default) or readonly")
	fs.StringVar(&stateDir, "state-dir", "", "instance directory (default $NIQ_STATE_DIR, else $NIQ_HOME/workers/workspace-worker/instances/<id>)")
	fs.StringVar(&instance, "instance", "", "local instance name under $NIQ_HOME/workers/workspace-worker/instances (else $"+EnvInstance+")")
	fs.StringVar(&configPath, "config", "", "declaration file path (default <instance-dir>/config.json)")
	fs.BoolVar(&showVersion, "version", false, "print version and exit")
	fs.BoolVar(&showHelp, "help", false, "print this help and exit")
	fs.BoolVar(&showHelp, "h", false, "print this help and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return resolvedOptions{}, "help", nil
		}
		return resolvedOptions{}, "", err
	}
	if showHelp {
		return resolvedOptions{}, "help", nil
	}
	if showVersion {
		return resolvedOptions{}, "version", nil
	}
	if fs.NArg() > 0 {
		return resolvedOptions{}, "", fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	getenv := func(name string) (string, bool) {
		if lookupEnv == nil {
			return "", false
		}
		v, ok := lookupEnv(name)
		if !ok || strings.TrimSpace(v) == "" {
			// An explicitly empty env var is treated as unset for connection
			// and mount fields; approver handles emptiness separately below.
			return "", false
		}
		return v, true
	}

	// 1. Optional connect file (base layer).
	fromFile := map[string]string{}
	if cf := strings.TrimSpace(connectFile); cf != "" {
		vals, err := parseConnectFile(cf)
		if err != nil {
			return resolvedOptions{}, "", err
		}
		fromFile = vals
	}

	// 2. Connection: flags > env > connect file.
	pick := func(flagName, flagVal, envName, fileKey string) string {
		if set[flagName] {
			return strings.TrimSpace(flagVal)
		}
		if v, ok := getenv(envName); ok {
			return strings.TrimSpace(v)
		}
		return strings.TrimSpace(fromFile[fileKey])
	}
	resolvedBus := pick("bus-url", busURL, EnvBusURL, EnvBusURL)
	resolvedID := pick("worker-id", workerID, EnvWorkerID, EnvWorkerID)
	resolvedCred := pick("credential", credential, EnvWorkerCred, EnvWorkerCred)
	if resolvedBus == "" || resolvedID == "" || resolvedCred == "" {
		missing := make([]string, 0, 3)
		if resolvedBus == "" {
			missing = append(missing, "--bus-url / "+EnvBusURL)
		}
		if resolvedID == "" {
			missing = append(missing, "--worker-id / "+EnvWorkerID)
		}
		if resolvedCred == "" {
			missing = append(missing, "--credential / "+EnvWorkerCred)
		}
		return resolvedOptions{}, "", fmt.Errorf("missing bus connection: %s", strings.Join(missing, ", "))
	}

	// 3. Initial mounts: --mount flags > NIQ_WORKSPACE_MOUNTS > current dir.
	var initialMounts []string
	explicitMounts := false
	if len(mountFlags) > 0 {
		initialMounts = []string(mountFlags)
		explicitMounts = true
	} else if v, ok := getenv(EnvMounts); ok {
		parsed, err := parseMountsList(v)
		if err != nil {
			return resolvedOptions{}, "", fmt.Errorf("%s: %w", EnvMounts, err)
		}
		initialMounts = parsed
		explicitMounts = true
	}

	// 4. Approver: --approver flag (including explicit empty) > env (including
	// present-empty) > default "user".
	resolvedApprover := DefaultApprover
	explicitApprover := false
	if set["approver"] {
		resolvedApprover = strings.TrimSpace(approver)
		explicitApprover = true
	} else if lookupEnv != nil {
		if v, ok := lookupEnv(EnvApprover); ok {
			resolvedApprover = strings.TrimSpace(v)
			explicitApprover = true
		}
	}

	// 5. Initial mode.
	modeName := strings.TrimSpace(mode)
	if !set["mode"] {
		if v, ok := getenv(EnvMode); ok {
			modeName = strings.TrimSpace(v)
		}
	}
	var initialMode coreworkspace.Mode
	switch modeName {
	case "", "readwrite":
		initialMode = coreworkspace.ModeFull
	case "readonly":
		initialMode = coreworkspace.ModeReadOnly
	default:
		return resolvedOptions{}, "", fmt.Errorf("invalid mode %q: use readwrite or readonly", modeName)
	}

	// 6. Instance/state dir: flag > NIQ_STATE_DIR > named instance > worker id.
	resolvedStateDir := ""
	if set["state-dir"] {
		resolvedStateDir = strings.TrimSpace(stateDir)
	} else if v, ok := getenv(EnvStateDir); ok {
		resolvedStateDir = strings.TrimSpace(v)
	}
	if resolvedStateDir == "" {
		instanceName := strings.TrimSpace(instance)
		if !set["instance"] {
			if v, ok := getenv(EnvInstance); ok {
				instanceName = strings.TrimSpace(v)
			}
		}
		if instanceName == "" {
			instanceName = resolvedID
		}
		resolvedStateDir = instanceDirFor(instanceName)
	}
	if abs, err := absPath(resolvedStateDir); err == nil {
		resolvedStateDir = abs
	}

	// 7. Declaration path: flag > NIQ_WORKSPACE_CONFIG > <instance-dir>/config.json.
	resolvedConfig := ""
	if set["config"] {
		resolvedConfig = strings.TrimSpace(configPath)
	} else if v, ok := getenv(EnvConfig); ok {
		resolvedConfig = strings.TrimSpace(v)
	}
	if resolvedConfig == "" {
		resolvedConfig = filepath.Join(resolvedStateDir, "config.json")
	}

	// Default mount is the current directory when the declaration does not
	// exist yet. If a declaration already exists, Run ignores these initial
	// values anyway.
	if len(initialMounts) == 0 {
		if wd, err := os.Getwd(); err == nil {
			initialMounts = []string{wd}
		}
	}

	return resolvedOptions{
		cfg: Config{
			BusURL:           resolvedBus,
			WorkerID:         resolvedID,
			Credential:       resolvedCred,
			Mounts:           NormalizeMounts(initialMounts),
			MountsExplicit:   explicitMounts,
			Approver:         resolvedApprover,
			ApproverExplicit: explicitApprover,
			Mode:             initialMode,
			StateDir:         resolvedStateDir,
			ConfigPath:       resolvedConfig,
		},
	}, "", nil
}

type multiString []string

func (m *multiString) String() string { return strings.Join(*m, ",") }
func (m *multiString) Set(v string) error {
	if strings.TrimSpace(v) == "" {
		return errors.New("mount path is empty")
	}
	*m = append(*m, v)
	return nil
}

func parseMountsList(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if strings.HasPrefix(raw, "[") {
		var out []string
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			return nil, fmt.Errorf("invalid JSON array: %w", err)
		}
		return out, nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return out, nil
}

func parseConnectFile(path string) (map[string]string, error) {
	path = expandHome(strings.TrimSpace(path))
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read connect file %s: %w", path, err)
	}
	vals, err := parseConnectText(string(data))
	if err != nil {
		return nil, fmt.Errorf("connect file %s: %w", path, err)
	}
	return vals, nil
}

// parseConnectText parses the WebUI's env-style connect block
// (NIQ_BUS_URL=... / NIQ_WORKER_ID=... / NIQ_WORKER_CREDENTIAL=...) or a JSON
// object with those fields. Unknown lines/keys are ignored, so a pasted block
// with its `# type=...` comment parses cleanly.
func parseConnectText(text string) (map[string]string, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, fmt.Errorf("connect block is empty")
	}
	vals := map[string]string{}
	if strings.HasPrefix(text, "{") {
		var raw map[string]any
		if err := json.Unmarshal([]byte(text), &raw); err != nil {
			return nil, err
		}
		aliases := map[string]string{
			"bus_url": EnvBusURL, "url": EnvBusURL, EnvBusURL: EnvBusURL,
			"worker_id": EnvWorkerID, "id": EnvWorkerID, EnvWorkerID: EnvWorkerID,
			"credential": EnvWorkerCred, "token": EnvWorkerCred, EnvWorkerCred: EnvWorkerCred,
		}
		for k, v := range raw {
			key, ok := aliases[k]
			if !ok {
				continue
			}
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				vals[key] = strings.TrimSpace(s)
			}
		}
		return vals, nil
	}
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("line %d: expected KEY=VALUE", i+1)
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		v = strings.Trim(v, `"'`)
		switch k {
		case EnvBusURL, EnvWorkerID, EnvWorkerCred:
			if v != "" {
				vals[k] = v
			}
		}
	}
	return vals, nil
}

func absPath(p string) (string, error) {
	abs, err := filepath.Abs(expandHome(strings.TrimSpace(p)))
	if err != nil {
		return "", fmt.Errorf("resolve path %q: %w", p, err)
	}
	return filepath.Clean(abs), nil
}

func usageText() string {
	return `usage: niq-workspace [command] [flags]

Run niq's built-in workspace worker as a standalone remote process and connect
it to a niq gateway bus with an issued credential. All workspace capabilities
(read/readImg/write/edit/bash/grep/find/ls/skills, mount.add/list/remove,
mode.set, approver.set, approval.decision, worker.readme/discover) are the same
code as the in-process workspace worker.

Commands:
  niq-workspace                 open the interactive TUI (starts/attaches to the
                                background worker; first run configures it)
  niq-workspace start [flags]   start the background worker from saved profile,
                                or save flags/env as the profile and start it
  niq-workspace status [--json] show worker/daemon connection status
  niq-workspace stop            stop the background worker
  niq-workspace restart         restart the background worker
  niq-workspace run [flags]     run in the foreground (service/supervisor mode)
  niq-workspace --help          print this help
  niq-workspace --version       print version

Connection flags (used by run, start, or legacy foreground invocation):
  --bus-url <url>               bus URL, e.g. http://<gateway>:9527/p/<project>/bus
                                (else $` + EnvBusURL + `)
  --worker-id <id>              bus identity (else $` + EnvWorkerID + `)
  --credential <token>          bus credential (else $` + EnvWorkerCred + `)
  --connect-file <path>         read the env block or JSON file the gateway gives

Workspace declaration (initial values, used only when no config file exists):
  --mount <dir>                 mount directory; repeat for multiple mounts
                                (else $` + EnvMounts + ` as JSON array or comma-separated)
  --approver <id>               approval role; "" disables approvals
                                (else $` + EnvApprover + `; default: user)
  --mode <readwrite|readonly>   initial mode when no state snapshot exists
                                (else $` + EnvMode + `; default: readwrite)

Persistence (one directory per worker instance):
  --instance <name>             local instance name (else $` + EnvInstance + `)
  --state-dir <dir>             instance directory containing worker.json,
                                config.json, state.json, runtime.json and
                                worker.log (else $` + EnvStateDir + `; default:
                                $` + EnvHome + `/workers/workspace-worker/instances/<id>)
  --config <path>               declaration file override
                                (else $` + EnvConfig + `; default: <instance-dir>/config.json)

worker.json holds only the bus connection binding (bus_url, worker_id,
credential, type) and is written 0600. config.json holds the durable workspace
declaration (mounts, approver, initial_mode); state.json holds the durable
snapshot; runtime.json is the daemon live status and worker.log its log.

Without --instance / $` + EnvInstance + ` / --state-dir, the sole configured
instance under $` + EnvHome + `/workers/workspace-worker/instances is used;
multiple instances require an explicit choice. ` + "`--instance`" + ` names a local
alias; the identity on the bus is (bus_url, worker_id) from worker.json.

The TUI configures/starts one instance (default alias = worker id). Closing the
TUI with q or Ctrl-C leaves the background worker running. Use
` + "`niq-workspace stop`" + ` to stop it.

The declaration file is the single durable home of mounts, approver and the
initial mode: runtime mount.add / mount.remove / approver.set patch it, and
later starts use it even if --mount / --approver are present. Delete the file
to reseed from flags/env.
`
}

// dirName maps a worker id to a per-worker directory name. It mirrors the
// layout rule niq uses for worker state directories: path-safe ids keep their
// plain form and anything else is hex-encoded behind a '%' prefix, so two
// different ids never collide on one directory.
func dirName(id string) string {
	safe := func(s string) bool {
		if s == "" {
			return false
		}
		for _, r := range s {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.') {
				return false
			}
		}
		return true
	}
	if safe(id) {
		return id
	}
	return "%" + hex.EncodeToString([]byte(id))
}
