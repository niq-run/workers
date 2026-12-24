package workspace

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// StateStore persists the workspace worker's opaque Snapshot blob to one
// atomically-replaced state file.
type StateStore struct {
	mu   sync.Mutex
	path string
}

// NewStateStore returns a store over path.
func NewStateStore(path string) *StateStore {
	return &StateStore{path: path}
}

// Path returns the state file path.
func (s *StateStore) Path() string { return s.path }

// Load reads the saved snapshot. ok is false when no snapshot was ever saved.
func (s *StateStore) Load() ([]byte, bool, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read state %s: %w", s.path, err)
	}
	return data, true, nil
}

// Save atomically replaces the saved snapshot.
func (s *StateStore) Save(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := writeFileAtomic(s.path, data, 0o644); err != nil {
		return err
	}
	return nil
}

// Checkpointer serializes snapshot-and-save operations so an older in-flight
// durable-change callback can never overwrite a newer shutdown snapshot.
type Checkpointer struct {
	mu       sync.Mutex
	store    *StateStore
	snapshot func() ([]byte, error)
}

// NewCheckpointer wires a snapshot function to a StateStore.
func NewCheckpointer(store *StateStore, snapshot func() ([]byte, error)) *Checkpointer {
	return &Checkpointer{store: store, snapshot: snapshot}
}

// Checkpoint takes a fresh snapshot and persists it.
func (c *Checkpointer) Checkpoint() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.store == nil || c.snapshot == nil {
		return errors.New("workspaceworker: checkpoint not configured")
	}
	data, err := c.snapshot()
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	return c.store.Save(data)
}

// ensureDir creates a state directory and returns its clean absolute path.
func ensureDir(path string) (string, error) {
	abs, err := filepath.Abs(expandHome(path))
	if err != nil {
		return "", fmt.Errorf("resolve state dir: %w", err)
	}
	if err := os.MkdirAll(abs, 0o700); err != nil {
		return "", fmt.Errorf("create state dir %s: %w", abs, err)
	}
	return abs, nil
}
