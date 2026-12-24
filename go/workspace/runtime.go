package workspace

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Connection status values written to runtime.json and shown by status/TUI.
const (
	ConnStarting     = "starting"
	ConnConnected    = "connected"
	ConnReconnecting = "reconnecting"
	ConnStopped      = "stopped"
	ConnError        = "error"
)

// RuntimeInfo is the daemon's public status record, stored at
// <instance-dir>/runtime.json. It deliberately carries no credential.
type RuntimeInfo struct {
	PID           int    `json:"pid"`
	BusURL        string `json:"bus_url"`
	WorkerID      string `json:"worker_id"`
	StateDir      string `json:"state_dir"`
	LogPath       string `json:"log_path"`
	Status        string `json:"status"` // connected | reconnecting | connecting | stopped
	Started       string `json:"started,omitempty"`
	LastConnected string `json:"last_connected,omitempty"`
	LastError     string `json:"last_error,omitempty"`
	Reconnects    int    `json:"reconnects,omitempty"`
	Updated       string `json:"updated,omitempty"`
}

// Running reports whether the daemon process recorded in info is alive.
func (r *RuntimeInfo) Running() bool {
	return r != nil && r.PID > 0 && processAlive(r.PID)
}

func runtimePath(stateDir string) string   { return filepath.Join(stateDir, "runtime.json") }
func workerLogPath(stateDir string) string { return filepath.Join(stateDir, "worker.log") }

func readRuntime(stateDir string) (*RuntimeInfo, bool) {
	data, err := os.ReadFile(runtimePath(stateDir))
	if err != nil {
		return nil, false
	}
	var info RuntimeInfo
	if err := json.Unmarshal(data, &info); err != nil || info.PID <= 0 {
		return nil, false
	}
	return &info, true
}

func writeRuntime(stateDir string, info *RuntimeInfo) error {
	data, err := json.MarshalIndent(info, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(runtimePath(stateDir), append(data, '\n'), 0o644)
}

func clearRuntime(stateDir string, pid int) {
	info, ok := readRuntime(stateDir)
	if ok && pid > 0 && info.PID != pid {
		return
	}
	_ = os.Remove(runtimePath(stateDir))
}

func logTail(path string, n int) []string {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	text := strings.TrimRight(string(data), "\n")
	if text == "" {
		return nil
	}
	lines := strings.Split(text, "\n")
	if n > 0 && len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines
}

// StatusReport is the read-only snapshot printed by `status` and rendered by
// the TUI dashboard.
type StatusReport struct {
	Configured    bool     `json:"configured"`
	Running       bool     `json:"running"`
	PID           int      `json:"pid,omitempty"`
	Connection    string   `json:"connection,omitempty"`
	BusURL        string   `json:"bus_url,omitempty"`
	WorkerID      string   `json:"worker_id,omitempty"`
	StateDir      string   `json:"state_dir,omitempty"`
	Mounts        []string `json:"mounts,omitempty"`
	Mode          string   `json:"mode,omitempty"`
	Approver      string   `json:"approver,omitempty"`
	Started       string   `json:"started,omitempty"`
	LastConnected string   `json:"last_connected,omitempty"`
	LastError     string   `json:"last_error,omitempty"`
	Reconnects    int      `json:"reconnects,omitempty"`
	LogPath       string   `json:"log_path,omitempty"`
}

// collectStatus merges the saved worker.json, the daemon runtime record, the
// live declaration and the state snapshot into one status view.
func collectStatus(profile *Profile, instanceDir string) StatusReport {
	var rep StatusReport
	rep.StateDir = instanceDir
	if profile == nil {
		return rep
	}
	rep.Configured = true
	rep.BusURL = profile.BusURL
	rep.WorkerID = profile.WorkerID
	rep.LogPath = workerLogPath(instanceDir)

	// Declaration (mounts / approver / initial_mode) and state snapshot (mode).
	initialMode := "readwrite"
	if decl, ok, err := OpenDeclarationView(filepath.Join(instanceDir, "config.json")); err == nil && ok && decl != nil {
		rep.Mounts = decl.Mounts()
		rep.Approver = decl.Approver()
		if mode := decl.InitialMode(); mode != "" {
			initialMode = mode
		}
	}
	if rep.Approver == "" && rep.Mounts == nil {
		// No declaration file (e.g. a manually created worker.json).
		rep.Approver = DefaultApprover
	}
	rep.Mode = initialMode
	if data, err := os.ReadFile(filepath.Join(instanceDir, "state.json")); err == nil && len(data) > 0 {
		var snap struct {
			Mode string `json:"mode"`
		}
		if json.Unmarshal(data, &snap) == nil && snap.Mode != "" {
			rep.Mode = snap.Mode
		}
	}

	info, ok := readRuntime(instanceDir)
	if !ok || !info.Running() {
		rep.Running = false
		rep.Connection = ConnStopped
		if ok {
			rep.LastError = info.LastError
			if info.Status == ConnError {
				rep.Connection = ConnError
			}
		}
		return rep
	}
	rep.Running = true
	rep.PID = info.PID
	rep.Connection = info.Status
	if rep.Connection == "" {
		rep.Connection = ConnConnected
	}
	rep.Started = info.Started
	rep.LastConnected = info.LastConnected
	rep.LastError = info.LastError
	rep.Reconnects = info.Reconnects
	if info.BusURL != "" {
		rep.BusURL = info.BusURL
	}
	if info.WorkerID != "" {
		rep.WorkerID = info.WorkerID
	}
	if info.LogPath != "" {
		rep.LogPath = info.LogPath
	}
	return rep
}

// OpenDeclarationView loads a declaration file read-only for status display.
func OpenDeclarationView(path string) (*ConfigStore, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read %s: %w", path, err)
	}
	decl, err := decodeDeclaration(data)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", path, err)
	}
	return &ConfigStore{path: path, decl: decl}, true, nil
}

func nowRFC3339() string { return time.Now().Format(time.RFC3339) }
