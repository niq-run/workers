package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const daemonStartTimeout = 20 * time.Second

// daemonStatus writes the daemon's public runtime.json as connection state
// changes. All writes are serialized and atomic.
type daemonStatus struct {
	mu   sync.Mutex
	info RuntimeInfo
}

func newDaemonStatus(profile *Profile, instanceDir string, pid int) *daemonStatus {
	info := RuntimeInfo{
		PID:      pid,
		BusURL:   profile.BusURL,
		WorkerID: profile.WorkerID,
		StateDir: instanceDir,
		LogPath:  workerLogPath(instanceDir),
		Status:   ConnStarting,
		Started:  nowRFC3339(),
		Updated:  nowRFC3339(),
	}
	s := &daemonStatus{info: info}
	s.writeLocked()
	return s
}

func (s *daemonStatus) writeLocked() {
	s.info.Updated = nowRFC3339()
	if err := writeRuntime(s.info.StateDir, &s.info); err != nil {
		log.Printf("[workspaceworker] write runtime status: %v", err)
	}
}

func (s *daemonStatus) updateConn(cs ConnStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.info.Status = ConnReconnecting
	if cs.Connected {
		s.info.Status = ConnConnected
	} else if cs.LastError == "" {
		s.info.Status = ConnStarting
	}
	s.info.LastError = cs.LastError
	s.info.Reconnects = cs.Reconnects
	if !cs.LastConnected.IsZero() {
		s.info.LastConnected = cs.LastConnected.Format(time.RFC3339)
	}
	s.writeLocked()
}

func (s *daemonStatus) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.info.Status = ConnError
	s.info.LastError = err.Error()
	s.writeLocked()
}

// StartDaemon launches this executable as a detached background daemon for the
// saved worker.json and waits until it reports a connected runtime record.
func StartDaemon(workerFile string, profile *Profile) (*RuntimeInfo, error) {
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	instanceDir := filepath.Dir(workerFile)
	instanceDir, err := ensureDir(instanceDir)
	if err != nil {
		return nil, err
	}
	if info, ok := readRuntime(instanceDir); ok && info.Running() {
		return info, nil
	}

	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("resolve executable: %w", err)
	}
	cmd := exec.Command(exe, "_daemon", "--worker-file", workerFile)
	cmd.SysProcAttr = detachedProcAttr()
	cmd.Env = os.Environ()
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start background worker: %w", err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	deadline := time.Now().Add(daemonStartTimeout)
	for {
		if info, ok := readRuntime(instanceDir); ok && info.PID == cmd.Process.Pid {
			switch info.Status {
			case ConnConnected:
				return info, nil
			case ConnError:
				return nil, fmt.Errorf("worker failed to start: %s\n%s", info.LastError, formatLogTail(workerLogPath(instanceDir), 8))
			}
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("worker did not connect within %s; see %s:\n%s",
				daemonStartTimeout, workerLogPath(instanceDir), formatLogTail(workerLogPath(instanceDir), 10))
		}
		select {
		case err := <-exited:
			if err == nil {
				err = errors.New("worker exited")
			}
			return nil, fmt.Errorf("worker exited during startup: %v; see %s:\n%s",
				err, workerLogPath(instanceDir), formatLogTail(workerLogPath(instanceDir), 10))
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// runDaemon is the hidden `_daemon --worker-file <path>` child entry.
func runDaemon(ctx context.Context, args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("_daemon", flag.ContinueOnError)
	fs.SetOutput(stderr)
	workerFile := fs.String("worker-file", "", "worker.json path")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if strings.TrimSpace(*workerFile) == "" {
		return errors.New("_daemon: --worker-file is required")
	}
	profile, ok, err := LoadProfile(*workerFile)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("worker file not found: %s", *workerFile)
	}
	if err := profile.Validate(); err != nil {
		return err
	}
	instanceDir, err := ensureDir(filepath.Dir(*workerFile))
	if err != nil {
		return err
	}
	if old, ok := readRuntime(instanceDir); ok && old.Running() && old.PID != os.Getpid() {
		return fmt.Errorf("worker is already running (pid %d)", old.PID)
	}

	logFile, err := os.OpenFile(workerLogPath(instanceDir), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open worker log: %w", err)
	}
	defer logFile.Close()
	log.SetOutput(logFile)
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Printf("[workspaceworker] %s: daemon starting (pid %d, bus %s)", profile.WorkerID, os.Getpid(), profile.BusURL)

	st := newDaemonStatus(profile, instanceDir, os.Getpid())
	cfg := Config{
		BusURL:     profile.BusURL,
		WorkerID:   profile.WorkerID,
		Credential: profile.Credential,
		StateDir:   instanceDir,
	}
	err = runWithHooks(ctx, cfg, RunHooks{OnConnStatus: st.updateConn})
	if err != nil {
		st.fail(err)
		log.Printf("[workspaceworker] %s: daemon exiting: %v", profile.WorkerID, err)
		return err
	}
	clearRuntime(instanceDir, os.Getpid())
	log.Printf("[workspaceworker] %s: daemon stopped", profile.WorkerID)
	return nil
}

// stopDaemon terminates the recorded background daemon for an instance
// directory. It returns whether a live daemon was stopped.
func stopDaemon(instanceDir string) (bool, error) {
	if strings.TrimSpace(instanceDir) == "" {
		return false, nil
	}
	info, ok := readRuntime(instanceDir)
	if !ok {
		return false, nil
	}
	if !info.Running() {
		clearRuntime(instanceDir, info.PID)
		return false, nil
	}
	if err := terminateProcess(info.PID); err != nil {
		return false, fmt.Errorf("stop pid %d: %w", info.PID, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for info.Running() {
		if time.Now().After(deadline) {
			return false, fmt.Errorf("worker (pid %d) did not exit within 10s", info.PID)
		}
		time.Sleep(100 * time.Millisecond)
	}
	clearRuntime(instanceDir, info.PID)
	return true, nil
}

func formatLogTail(path string, n int) string {
	lines := logTail(path, n)
	if len(lines) == 0 {
		return "(no log)"
	}
	return strings.Join(lines, "\n")
}

// runStatus prints the one-shot status report (`status [--json]`).
func runStatus(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("niq-workspace status", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "Print status as JSON")
	instanceFlag := fs.String("instance", "", "local instance name")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	_, instanceDir, pPath, ok, err := resolveInstance(*instanceFlag, os.LookupEnv)
	if err != nil {
		return err
	}
	if !ok {
		if *asJSON {
			return json.NewEncoder(stdout).Encode(collectStatus(nil, ""))
		}
		fmt.Fprintln(stdout, "niq-workspace is not configured")
		fmt.Fprintln(stdout, "Run `niq-workspace` to open the setup TUI, or `niq-workspace start --connect-file <file>`.")
		return nil
	}
	profile, exists, err := LoadProfile(pPath)
	if err != nil {
		return err
	}
	if !exists {
		if *asJSON {
			return json.NewEncoder(stdout).Encode(collectStatus(nil, ""))
		}
		fmt.Fprintln(stdout, "niq-workspace is not configured")
		fmt.Fprintln(stdout, "Run `niq-workspace` to open the setup TUI, or `niq-workspace start --connect-file <file>`.")
		return nil
	}
	rep := collectStatus(profile, instanceDir)
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(rep)
	}
	printStatusReport(stdout, rep)
	return nil
}

func printStatusReport(w io.Writer, rep StatusReport) {
	if !rep.Configured {
		fmt.Fprintln(w, "niq-workspace is not configured")
		return
	}
	state := "stopped"
	if rep.Running {
		state = "running"
	}
	fmt.Fprintf(w, "[worker] %s · pid %d\n", state, rep.PID)
	if !rep.Running {
		fmt.Fprintf(w, "  connection   %s\n", rep.Connection)
	} else {
		fmt.Fprintf(w, "  connection   %s (reconnects %d)\n", rep.Connection, rep.Reconnects)
		if rep.LastConnected != "" {
			fmt.Fprintf(w, "  connected    %s\n", rep.LastConnected)
		}
	}
	fmt.Fprintf(w, "  bus URL      %s\n", rep.BusURL)
	fmt.Fprintf(w, "  worker id    %s\n", rep.WorkerID)
	fmt.Fprintf(w, "  state dir    %s\n", rep.StateDir)
	fmt.Fprintf(w, "  log          %s\n", rep.LogPath)
	if rep.LastError != "" {
		fmt.Fprintf(w, "  last error   %s\n", rep.LastError)
	}
	fmt.Fprintln(w, "[workspace]")
	fmt.Fprintf(w, "  mode         %s\n", rep.Mode)
	fmt.Fprintf(w, "  approver     %s\n", rep.Approver)
	mounts := rep.Mounts
	if len(mounts) == 0 {
		fmt.Fprintln(w, "  mounts       (none)")
	} else {
		for i, m := range mounts {
			if i == 0 {
				fmt.Fprintf(w, "  mounts       %s\n", m)
			} else {
				fmt.Fprintf(w, "               %s\n", m)
			}
		}
	}
}

// parseInstanceFlag parses an optional --instance for stop/restart.
func parseInstanceFlag(name string, args []string) (string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	instance := fs.String("instance", "", "local instance name")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return "", nil
		}
		return "", err
	}
	if fs.NArg() > 0 {
		return "", fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	return *instance, nil
}

// runStop stops the background daemon (`stop`).
func runStop(args []string, stdout io.Writer) error {
	instanceFlag, err := parseInstanceFlag("niq-workspace stop", args)
	if err != nil {
		return err
	}
	_, instanceDir, _, ok, err := resolveInstance(instanceFlag, os.LookupEnv)
	if err != nil {
		return err
	}
	if !ok {
		fmt.Fprintln(stdout, "niq-workspace is not configured")
		return nil
	}
	stopped, err := stopDaemon(instanceDir)
	if err != nil {
		return err
	}
	if stopped {
		fmt.Fprintln(stdout, "niq-workspace stopped (background worker)")
	} else {
		fmt.Fprintln(stdout, "niq-workspace is not running")
	}
	return nil
}

// runStart saves an instance (when flags are given) and starts the background
// daemon (`start [connection flags]`).
func runStart(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	var instanceDir, workerFile string
	if len(args) > 0 {
		opts, action, err := ParseOptions(args, os.LookupEnv)
		if err != nil {
			return err
		}
		switch action {
		case "help":
			fmt.Fprint(stdout, usageText())
			return nil
		case "version":
			return nil
		}
		cfg := opts.cfg
		instanceDir, err = ensureDir(cfg.StateDir)
		if err != nil {
			return err
		}
		workerFile = workerFilePath(instanceDir)
		profile := ProfileFromConfig(cfg)
		if err := SaveProfile(workerFile, profile); err != nil {
			return err
		}
		approver := strings.TrimSpace(cfg.Approver)
		if approver == "" && !cfg.ApproverExplicit {
			approver = DefaultApprover
		}
		configPath := strings.TrimSpace(cfg.ConfigPath)
		if configPath == "" {
			configPath = configFilePath(instanceDir)
		}
		configPath, err = absPath(configPath)
		if err != nil {
			return err
		}
		if _, _, err := OpenConfigStore(configPath, NormalizeMounts(cfg.Mounts), approver, modeName(cfg.Mode)); err != nil {
			return err
		}
	} else {
		_, dir, file, ok, err := resolveInstance("", os.LookupEnv)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("no saved profile; run `niq-workspace` to configure one, or `niq-workspace start --connect-file <file>`")
		}
		instanceDir, workerFile = dir, file
	}
	profile, ok, err := LoadProfile(workerFile)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("no saved profile; run `niq-workspace` to configure one, or `niq-workspace start --connect-file <file>`")
	}
	if _, err := StartDaemon(workerFile, profile); err != nil {
		return err
	}
	printStatusReport(stdout, collectStatus(profile, instanceDir))
	return nil
}

func runRestart(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	instanceFlag, err := parseInstanceFlag("niq-workspace restart", args)
	if err != nil {
		return err
	}
	_, instanceDir, workerFile, ok, err := resolveInstance(instanceFlag, os.LookupEnv)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("niq-workspace is not configured; run `niq-workspace` first")
	}
	profile, exists, err := LoadProfile(workerFile)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("niq-workspace is not configured; run `niq-workspace` first")
	}
	if _, err := stopDaemon(instanceDir); err != nil {
		return err
	}
	if _, err := StartDaemon(workerFile, profile); err != nil {
		return err
	}
	printStatusReport(stdout, collectStatus(profile, instanceDir))
	return nil
}
