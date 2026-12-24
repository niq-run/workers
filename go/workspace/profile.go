package workspace

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Profile is the bus connection binding a standalone worker instance dials
// with. It is stored in <instance-dir>/worker.json (0600 because it carries
// the credential) and deliberately contains no workspace settings or state:
// mounts/approver/mode live in config.json, runtime status in runtime.json,
// and the durable snapshot in state.json.
type Profile struct {
	Version    int    `json:"version,omitempty"`
	Type       string `json:"type,omitempty"`
	BusURL     string `json:"bus_url"`
	WorkerID   string `json:"worker_id"`
	Credential string `json:"credential"`
}

// WorkerType is the type label written into worker.json. It is informational:
// the bus derives the worker identity and type from its own registry record,
// never from this local file.
const WorkerType = "workspace"

const profileVersion = 1

// Instances are the named local aliases under
// $NIQ_HOME/workers/workspace-worker/instances/<instance>/.
//
// worker.json  0600  bus connection binding (this file's Profile)
// config.json        durable declaration: mounts, approver, initial_mode
// state.json         durable worker snapshot
// runtime.json       live daemon status (pid, connection state, last error)
// worker.log         daemon log
func workspaceRoot() string {
	root := ""
	if v := strings.TrimSpace(os.Getenv(EnvHome)); v != "" {
		root = expandHome(v)
	} else if home, err := os.UserHomeDir(); err == nil {
		root = filepath.Join(home, ".niq")
	} else {
		root = ".niq"
	}
	return filepath.Join(root, "workers", "workspace-worker")
}

func instancesRoot() string { return filepath.Join(workspaceRoot(), "instances") }

// instanceDirFor returns the directory for a named local instance. The name is
// sanitized with the same safe-directory rule as worker state ids, so two
// different instance names never collide and path separators cannot escape the
// instances root.
func instanceDirFor(name string) string {
	return filepath.Join(instancesRoot(), dirName(name))
}

func workerFilePath(instanceDir string) string { return filepath.Join(instanceDir, "worker.json") }
func configFilePath(instanceDir string) string { return filepath.Join(instanceDir, "config.json") }

func instanceExists(dir string) bool {
	_, err := os.Stat(workerFilePath(dir))
	return err == nil
}

// instanceNames lists configured instance directory names (those containing a
// worker.json) in sorted order.
func instanceNames() ([]string, error) {
	entries, err := os.ReadDir(instancesRoot())
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read instances %s: %w", instancesRoot(), err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() || !instanceExists(filepath.Join(instancesRoot(), e.Name())) {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names, nil
}

// resolveInstance picks the worker instance a CLI/TUI command operates on.
//
// Precedence:
//  1. explicit --instance flag (or NIQ_WORKER_INSTANCE)
//  2. NIQ_STATE_DIR, which names an instance directory directly (used by the
//     host supervisor convention and custom installs)
//  3. the only configured instance, when there is exactly one
//
// Multiple instances without an explicit choice is an error that names them.
// ok=false means nothing is configured yet (first-run setup).
func resolveInstance(flagValue string, lookupEnv func(string) (string, bool)) (name, dir, workerFile string, ok bool, err error) {
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}
	name = strings.TrimSpace(flagValue)
	if name == "" {
		if v, found := lookupEnv(EnvInstance); found && strings.TrimSpace(v) != "" {
			name = strings.TrimSpace(v)
		}
	}
	if name != "" {
		dir = instanceDirFor(name)
		workerFile = workerFilePath(dir)
		return name, dir, workerFile, instanceExists(dir), nil
	}
	if v, found := lookupEnv(EnvStateDir); found && strings.TrimSpace(v) != "" {
		dir = expandHome(strings.TrimSpace(v))
		workerFile = workerFilePath(dir)
		if !instanceExists(dir) {
			return "", dir, workerFile, false, nil
		}
		return "", dir, workerFile, true, nil
	}
	names, err := instanceNames()
	if err != nil {
		return "", "", "", false, err
	}
	switch len(names) {
	case 0:
		return "", "", "", false, nil
	case 1:
		name = names[0]
		dir = filepath.Join(instancesRoot(), name)
		return name, dir, workerFilePath(dir), true, nil
	default:
		return "", "", "", false, fmt.Errorf(
			"multiple workspace worker instances exist (%s); select one with --instance <name> or %s",
			strings.Join(names, ", "), EnvInstance)
	}
}

// defaultInstanceDir derives the default instance directory for a bus worker
// id when no instance was explicitly named. The worker id is the local alias;
// instance dir sanitizes it with dirName.
func defaultInstanceDir(workerID string) string {
	return instanceDirFor(workerID)
}

// DefaultStateDir returns the default instance directory for a worker id:
// $NIQ_HOME/workers/workspace-worker/instances/<worker-id>.
func DefaultStateDir(workerID string) string {
	return defaultInstanceDir(workerID)
}

// StateDirFromWorkerFile returns the instance directory holding worker.json.
func StateDirFromWorkerFile(workerFile string) string {
	return filepath.Dir(workerFile)
}

// ProfileFromConfig captures the bus connection fields of a resolved Config.
func ProfileFromConfig(cfg Config) Profile {
	return Profile{
		Version:    profileVersion,
		Type:       WorkerType,
		BusURL:     strings.TrimSpace(cfg.BusURL),
		WorkerID:   strings.TrimSpace(cfg.WorkerID),
		Credential: strings.TrimSpace(cfg.Credential),
	}
}

// Validate reports whether the profile has everything needed to connect.
func (p *Profile) Validate() error {
	if p == nil {
		return fmt.Errorf("no workspace worker profile")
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

// LoadProfile reads worker.json. ok is false when the file does not exist.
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
	p.Type = strings.TrimSpace(p.Type)
	if p.Version == 0 {
		p.Version = profileVersion
	}
	return &p, true, nil
}

// SaveProfile atomically writes worker.json with owner-only permissions (it
// contains the bus credential).
func SaveProfile(path string, p Profile) error {
	if err := p.Validate(); err != nil {
		return err
	}
	p.BusURL = strings.TrimSpace(p.BusURL)
	p.WorkerID = strings.TrimSpace(p.WorkerID)
	p.Credential = strings.TrimSpace(p.Credential)
	p.Type = strings.TrimSpace(p.Type)
	if p.Type == "" {
		p.Type = WorkerType
	}
	if p.Version == 0 {
		p.Version = profileVersion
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
