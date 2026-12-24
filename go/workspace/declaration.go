package workspace

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Declaration is the standalone worker's durable declaration: the mount set,
// the approval role, the initial mode used before a snapshot exists, and any
// unknown fields preserved verbatim for forward compatibility.
//
// It plays the same role as the built-in workspace worker's declaration
// (params.mounts / params.approver): it is the single durable home for
// configuration, written through the worker's PatchConfig hook. The worker
// itself treats PatchConfig as an abstract merge patch; this store owns the
// local file.
type Declaration struct {
	Mounts      []string
	Approver    *string
	InitialMode string
	extra       map[string]json.RawMessage
}

// DefaultApprover is the workspace's default approver, matching the built-in
// builder's default: the project's human user worker.
const DefaultApprover = "user"

func decodeDeclaration(data []byte) (*Declaration, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse declaration: %w", err)
	}
	if raw == nil {
		return nil, errors.New("parse declaration: top-level value must be a JSON object")
	}
	d := &Declaration{extra: map[string]json.RawMessage{}}
	for k, v := range raw {
		switch k {
		case "mounts":
			mounts, err := parseMountsJSON(v)
			if err != nil {
				return nil, fmt.Errorf("declaration.mounts: %w", err)
			}
			d.Mounts = mounts
		case "approver":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return nil, fmt.Errorf("declaration.approver: %w", err)
			}
			d.Approver = &s
		case "initial_mode":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return nil, fmt.Errorf("declaration.initial_mode: %w", err)
			}
			s = strings.TrimSpace(s)
			if s != "" && s != "readwrite" && s != "readonly" {
				return nil, fmt.Errorf("declaration.initial_mode: %q must be readwrite or readonly", s)
			}
			d.InitialMode = s
		default:
			d.extra[k] = v
		}
	}
	return d, nil
}

func parseMountsJSON(raw json.RawMessage) ([]string, error) {
	var out []string
	if err := json.Unmarshal(raw, &out); err == nil {
		return out, nil
	}
	var anyList []any
	if err := json.Unmarshal(raw, &anyList); err != nil {
		return nil, errors.New("must be an array of strings")
	}
	out = make([]string, 0, len(anyList))
	for i, item := range anyList {
		s, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("entry %d is not a string", i)
		}
		out = append(out, s)
	}
	return out, nil
}

func (d *Declaration) encode() ([]byte, error) {
	raw := make(map[string]json.RawMessage, len(d.extra)+2)
	for k, v := range d.extra {
		raw[k] = v
	}
	mounts, err := json.Marshal(d.Mounts)
	if err != nil {
		return nil, err
	}
	raw["mounts"] = mounts
	if d.Approver != nil {
		approver, err := json.Marshal(*d.Approver)
		if err != nil {
			return nil, err
		}
		raw["approver"] = approver
	}
	if d.InitialMode != "" {
		mode, err := json.Marshal(d.InitialMode)
		if err != nil {
			return nil, err
		}
		raw["initial_mode"] = mode
	}
	return json.MarshalIndent(raw, "", "  ")
}

// ApproverValue resolves the effective approver: an explicit empty string is
// a decision (flow disabled), while an absent key uses the default.
func (d *Declaration) ApproverValue() string {
	if d.Approver != nil {
		return *d.Approver
	}
	return DefaultApprover
}

// ConfigStore owns the local declaration file and implements the merge-patch
// semantics the workspace worker expects from PatchConfig.
type ConfigStore struct {
	mu   sync.Mutex
	path string
	decl *Declaration
}

// OpenConfigStore loads path if it exists. Otherwise it creates the file from
// initialMounts / initialApprover / initialMode (the flags/env bootstrap
// values).
//
// The file, once created, is the single durable declaration: later starts load
// it and ignore bootstrap values, so a runtime mount.add / mount.remove /
// approver.set survives restarts even if the service command carries fixed
// flags.
func OpenConfigStore(path string, initialMounts []string, initialApprover, initialMode string) (*ConfigStore, bool, error) {
	path = filepath.Clean(path)
	initialMode = strings.TrimSpace(initialMode)
	if initialMode == "" {
		initialMode = "readwrite"
	}
	data, err := os.ReadFile(path)
	if err == nil {
		d, derr := decodeDeclaration(data)
		if derr != nil {
			return nil, false, fmt.Errorf("%s: %w", path, derr)
		}
		if len(d.Mounts) == 0 {
			return nil, false, fmt.Errorf("%s: declaration has no mounts", path)
		}
		if d.Approver == nil {
			approver := initialApprover
			if approver == "" {
				approver = DefaultApprover
			}
			d.Approver = &approver
		}
		if d.InitialMode == "" {
			d.InitialMode = initialMode
		}
		return &ConfigStore{path: path, decl: d}, true, nil
	}
	if !os.IsNotExist(err) {
		return nil, false, fmt.Errorf("read %s: %w", path, err)
	}
	if len(initialMounts) == 0 {
		return nil, false, errors.New("workspaceworker: at least one mount is required")
	}
	approver := initialApprover
	d := &Declaration{
		Mounts:      append([]string(nil), initialMounts...),
		Approver:    &approver,
		InitialMode: initialMode,
		extra:       map[string]json.RawMessage{},
	}
	if err := writeDeclaration(path, d); err != nil {
		return nil, false, err
	}
	return &ConfigStore{path: path, decl: d}, false, nil
}

// Path returns the declaration file path.
func (s *ConfigStore) Path() string { return s.path }

// Mounts returns a copy of the current mount set.
func (s *ConfigStore) Mounts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.decl.Mounts...)
}

// InitialMode returns the declared initial mode ("readwrite" or "readonly").
func (s *ConfigStore) InitialMode() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.decl.InitialMode == "" {
		return "readwrite"
	}
	return s.decl.InitialMode
}

// Approver returns the effective approver (empty means the flow is disabled).
func (s *ConfigStore) Approver() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decl.ApproverValue()
}

// Patch applies a merge patch to the declaration and persists it atomically.
// On a write error the in-memory declaration is left unchanged, so the worker
// and its declaration never disagree.
//
// Supported keys mirror the workspace worker's configuration:
//   - "mounts": array of directory paths (replaces the whole set)
//   - "approver": string (empty string explicitly disables approval)
//
// A nil value removes a key (matching the declaration merge semantics).
// Unknown keys are preserved as JSON so later versions can use them.
func (s *ConfigStore) Patch(patch map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	next := &Declaration{
		Mounts:      append([]string(nil), s.decl.Mounts...),
		Approver:    cloneStringPtr(s.decl.Approver),
		InitialMode: s.decl.InitialMode,
		extra:       make(map[string]json.RawMessage, len(s.decl.extra)),
	}
	for k, v := range s.decl.extra {
		next.extra[k] = v
	}

	for k, v := range patch {
		if v == nil {
			switch k {
			case "mounts", "initial_mode":
				return fmt.Errorf("declaration: %s cannot be removed", k)
			case "approver":
				next.Approver = nil
			default:
				delete(next.extra, k)
			}
			continue
		}
		switch k {
		case "mounts":
			mounts, err := patchMountsValue(v)
			if err != nil {
				return fmt.Errorf("declaration.mounts: %w", err)
			}
			if len(mounts) == 0 {
				return errors.New("declaration.mounts: at least one mount is required")
			}
			next.Mounts = mounts
		case "approver":
			approver, ok := v.(string)
			if !ok {
				return errors.New("declaration.approver: must be a string")
			}
			next.Approver = &approver
		case "initial_mode":
			mode, ok := v.(string)
			if !ok {
				return errors.New("declaration.initial_mode: must be a string")
			}
			mode = strings.TrimSpace(mode)
			if mode != "readwrite" && mode != "readonly" {
				return fmt.Errorf("declaration.initial_mode: %q must be readwrite or readonly", mode)
			}
			next.InitialMode = mode
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return fmt.Errorf("declaration.%s: %w", k, err)
			}
			next.extra[k] = b
		}
	}

	if err := writeDeclaration(s.path, next); err != nil {
		return err
	}
	s.decl = next
	return nil
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	s := *p
	return &s
}

func patchMountsValue(v any) ([]string, error) {
	switch list := v.(type) {
	case []string:
		return append([]string(nil), list...), nil
	case []any:
		out := make([]string, 0, len(list))
		for i, item := range list {
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("entry %d is not a string", i)
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, errors.New("must be an array of strings")
	}
}

func writeDeclaration(path string, d *Declaration) error {
	data, err := d.encode()
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(data, '\n'), 0o644)
}

// writeFileAtomic writes data to a temporary sibling and renames it into
// place, so a crash mid-write never leaves a truncated file.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	f, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp file for %s: %w", path, err)
	}
	tmp := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", tmp, err)
	}
	if err := os.Chmod(tmp, perm); err != nil {
		return fmt.Errorf("chmod %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", tmp, path, err)
	}
	cleanup = false
	return nil
}

// NormalizeMounts expands ~ and returns clean absolute paths, mirroring the
// built-in workspace builder's parseMountsParam. Invalid/empty entries are
// skipped; the backend still performs its own validation when mounting.
func NormalizeMounts(raw []string) []string {
	out := make([]string, 0, len(raw))
	for _, r := range raw {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		expanded := expandHome(r)
		abs, err := filepath.Abs(expanded)
		if err != nil {
			continue
		}
		out = append(out, filepath.Clean(abs))
	}
	return out
}

func expandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		home, err := os.UserHomeDir()
		if err == nil {
			if p == "~" {
				return home
			}
			return filepath.Join(home, p[2:])
		}
	}
	return p
}
