package workspace

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	coreworkspace "github.com/niq-run/niq/core/workers/workspace"
)

// Profile is the single remote workspace connection the worker connects to.
// Multi-remote is intentionally not supported yet; one profile lives at
// <workspace root>/profile.json (mode 0600 because it carries the credential).
type Profile struct {
	BusURL           string   `json:"bus_url"`
	WorkerID         string   `json:"worker_id"`
	Credential       string   `json:"credential"`
	Mounts           []string `json:"mounts,omitempty"`
	Approver         string   `json:"approver,omitempty"`
	ApproverExplicit bool     `json:"approver_explicit,omitempty"`
	InitialMode      string   `json:"initial_mode,omitempty"`
	StateDir         string   `json:"state_dir,omitempty"`
}

// DefaultProfilePath returns the one-remote profile path.
func DefaultProfilePath() string { return filepath.Join(workspaceRoot(), "profile.json") }

// profilePath is the path CLI/TUI use, with an environment override for tests
// and alternate installs.
func profilePath() string {
	if v := strings.TrimSpace(os.Getenv("NIQ_WORKSPACE_PROFILE")); v != "" {
		return expandHome(v)
	}
	return DefaultProfilePath()
}

// StateDirOrDefault returns the profile's state directory, or the default for
// its worker id.
func (p *Profile) StateDirOrDefault() string {
	if p == nil {
		return ""
	}
	if strings.TrimSpace(p.StateDir) != "" {
		return p.StateDir
	}
	if p.WorkerID == "" {
		return workspaceRoot()
	}
	return DefaultStateDir(p.WorkerID)
}

// Config lowers the saved profile into the worker Config. Mounts/approver are
// only initial declaration values: an existing declaration in the state dir
// still wins.
func (p *Profile) Config() Config {
	if p == nil {
		return Config{}
	}
	mode := coreworkspace.ModeFull
	if p.InitialMode == "readonly" {
		mode = coreworkspace.ModeReadOnly
	}
	return Config{
		BusURL:           strings.TrimSpace(p.BusURL),
		WorkerID:         strings.TrimSpace(p.WorkerID),
		Credential:       strings.TrimSpace(p.Credential),
		Mounts:           NormalizeMounts(p.Mounts),
		Approver:         strings.TrimSpace(p.Approver),
		ApproverExplicit: p.ApproverExplicit,
		Mode:             mode,
		StateDir:         p.StateDirOrDefault(),
	}
}

// ProfileFromConfig captures a CLI/env-resolved Config as a single-remote
// profile. Mounts are normalized to absolute paths so the daemon uses the same
// directories after a restart from another working directory.
func ProfileFromConfig(cfg Config) Profile {
	mode := "readwrite"
	if cfg.Mode == coreworkspace.ModeReadOnly {
		mode = "readonly"
	}
	approver := strings.TrimSpace(cfg.Approver)
	if approver == "" && !cfg.ApproverExplicit {
		approver = DefaultApprover
	}
	stateDir := strings.TrimSpace(cfg.StateDir)
	if stateDir != "" {
		if abs, err := absPath(stateDir); err == nil {
			stateDir = abs
		}
	}
	return Profile{
		BusURL:           strings.TrimSpace(cfg.BusURL),
		WorkerID:         strings.TrimSpace(cfg.WorkerID),
		Credential:       strings.TrimSpace(cfg.Credential),
		Mounts:           NormalizeMounts(cfg.Mounts),
		Approver:         approver,
		ApproverExplicit: true,
		InitialMode:      mode,
		StateDir:         stateDir,
	}
}

// Validate reports whether the profile has everything needed to connect and
// save state.
func (p *Profile) Validate() error {
	if p == nil {
		return fmt.Errorf("no workspace profile")
	}
	if strings.TrimSpace(p.BusURL) == "" {
		return fmt.Errorf("bus URL is required")
	}
	if strings.TrimSpace(p.WorkerID) == "" {
		return fmt.Errorf("worker id is required")
	}
	if strings.TrimSpace(p.Credential) == "" {
		return fmt.Errorf("credential is required")
	}
	return nil
}

// LoadProfile reads the saved profile. ok is false when the file does not exist.
func LoadProfile(path string) (*Profile, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read profile %s: %w", path, err)
	}
	var p Profile
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, false, fmt.Errorf("parse profile %s: %w", path, err)
	}
	p.BusURL = strings.TrimSpace(p.BusURL)
	p.WorkerID = strings.TrimSpace(p.WorkerID)
	p.Credential = strings.TrimSpace(p.Credential)
	p.Mounts = NormalizeMounts(p.Mounts)
	return &p, true, nil
}

// SaveProfile atomically writes the profile with owner-only permissions (it
// contains the bus credential).
func SaveProfile(path string, p Profile) error {
	if err := p.Validate(); err != nil {
		return err
	}
	p.BusURL = strings.TrimSpace(p.BusURL)
	p.WorkerID = strings.TrimSpace(p.WorkerID)
	p.Credential = strings.TrimSpace(p.Credential)
	p.Mounts = NormalizeMounts(p.Mounts)
	if p.StateDir != "" {
		if abs, err := absPath(p.StateDir); err == nil {
			p.StateDir = abs
		}
	}
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return fmt.Errorf("encode profile: %w", err)
	}
	if err := writeFileAtomic(path, append(data, '\n'), 0o600); err != nil {
		return err
	}
	return nil
}

// workspaceRoot is the per-user root for the single remote worker's profile,
// runtime status and per-worker state directories.
func workspaceRoot() string {
	root := ""
	if v := strings.TrimSpace(os.Getenv(EnvHome)); v != "" {
		root = expandHome(v)
	} else if home, err := os.UserHomeDir(); err == nil {
		root = filepath.Join(home, ".niq")
	} else {
		root = ".niq"
	}
	return filepath.Join(root, "state", "workspace-worker")
}
