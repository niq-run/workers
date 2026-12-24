// Package workspace runs niq's built-in workspace worker as a
// first-party, standalone remote process.
//
// It deliberately does not re-implement any workspace capability. The process
// embeds core/workers/workspace and core/kit/wsbackend exactly as the in-process
// worker does, and only supplies the three pieces a standalone host owns:
//
//   - a remote HTTP/SSE bus connection (Conn) authenticated with the worker's
//     issued credential;
//   - a durable local declaration (mounts / approver), wired through the
//     worker's PatchConfig hook so mount.add, mount.remove and approver.set
//     survive restarts;
//   - a durable local state snapshot (mode / parked approvals), restored before
//     the worker starts and checkpointed on durable-change notifications.
//
// Because the worker implementation itself is imported unchanged, every tool,
// schema, readme, discovery answer, read-only rule and approval flow stays in
// lockstep with the built-in workspace worker.
package workspace

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync/atomic"

	"github.com/niq-run/niq/core/kit/wsbackend"
	coreworkspace "github.com/niq-run/niq/core/workers/workspace"
)

// Config assembles one standalone workspace worker.
type Config struct {
	// BusURL is the remote gateway bus URL, e.g.
	// http://<gateway>:9527/p/<project>/bus.
	BusURL string
	// WorkerID is the identity the gateway issued the credential for.
	WorkerID string
	// Credential is the bus token for WorkerID.
	Credential string

	// Mounts and Approver are the INITIAL declaration values. When the
	// declaration file at ConfigPath already exists, its stored values win
	// (configuration is durable; runtime mount.add / approver.set edit it).
	Mounts []string
	// MountsExplicit records whether Mounts came from an explicit --mount /
	// NIQ_WORKSPACE_MOUNTS (used only to log that a persisted declaration won).
	MountsExplicit bool
	// Approver is the initial approver worker id. An empty string means the
	// default ("user") unless ApproverExplicit is true, in which case empty
	// explicitly disables approval.
	Approver         string
	ApproverExplicit bool

	// Mode is the initial mode used when no config.json initial_mode and no
	// state snapshot exist. A restored snapshot's mode wins.
	Mode coreworkspace.Mode

	// StateDir is the worker instance directory: it holds worker.json,
	// config.json (unless ConfigPath overrides it), state.json, runtime.json
	// and worker.log.
	StateDir string
	// ConfigPath optionally overrides the declaration file path.
	ConfigPath string
}

// RunHooks are optional observers used by the daemon lifecycle. Foreground
// Run leaves them nil.
type RunHooks struct {
	OnConnStatus func(ConnStatus)
}

// Run dials the remote bus and serves the workspace worker until ctx is
// cancelled or startup fails. On shutdown it stops the worker, writes a final
// state snapshot, and closes the bus connection.
func Run(ctx context.Context, cfg Config) error {
	return runWithHooks(ctx, cfg, RunHooks{})
}

func runWithHooks(ctx context.Context, cfg Config, hooks RunHooks) error {
	if strings.TrimSpace(cfg.WorkerID) == "" {
		return errors.New("workspaceworker: worker id is required")
	}
	if strings.TrimSpace(cfg.BusURL) == "" {
		return errors.New("workspaceworker: bus url is required")
	}
	if strings.TrimSpace(cfg.Credential) == "" {
		return errors.New("workspaceworker: credential is required")
	}

	stateDir := strings.TrimSpace(cfg.StateDir)
	if stateDir == "" {
		stateDir = DefaultStateDir(cfg.WorkerID)
	}
	stateDir, err := ensureDir(stateDir)
	if err != nil {
		return err
	}

	declPath := strings.TrimSpace(cfg.ConfigPath)
	if declPath == "" {
		declPath = stateDir + "/config.json"
	}
	declPath, err = absPath(declPath)
	if err != nil {
		return err
	}

	approver := strings.TrimSpace(cfg.Approver)
	if approver == "" && !cfg.ApproverExplicit {
		approver = DefaultApprover
	}

	mounts := NormalizeMounts(cfg.Mounts)
	decl, existed, err := OpenConfigStore(declPath, mounts, approver, modeName(cfg.Mode))
	if err != nil {
		return err
	}
	mode := cfg.Mode
	if existed {
		mode = modeFromName(decl.InitialMode())
	}
	if existed {
		log.Printf("[workspaceworker] %s: using persisted declaration %s (mounts=%v approver=%q)",
			cfg.WorkerID, decl.Path(), decl.Mounts(), decl.Approver())
		if cfg.MountsExplicit || cfg.ApproverExplicit {
			log.Printf("[workspaceworker] %s: initial --mount/--approver ignored because a declaration already exists; edit %s to change it",
				cfg.WorkerID, decl.Path())
		}
	}

	backend := wsbackend.NewEmbeddedBackend(decl.Mounts())

	stateStore := NewStateStore(stateDir + "/state.json")
	var checkpointer *Checkpointer

	conn := NewConn(cfg.BusURL, cfg.WorkerID, cfg.Credential)
	if hooks.OnConnStatus != nil {
		conn.SetOnStatus(hooks.OnConnStatus)
	}

	w := coreworkspace.New(coreworkspace.Config{
		ID:       cfg.WorkerID,
		Bus:      conn,
		Backend:  backend,
		Mode:     mode,
		Approver: decl.Approver(),
		PatchConfig: func(patch map[string]any) error {
			return decl.Patch(patch)
		},
		OnDurableChange: func() {
			if err := checkpointer.Checkpoint(); err != nil {
				log.Printf("[workspaceworker] %s: checkpoint failed: %v", cfg.WorkerID, err)
			}
		},
	})
	checkpointer = NewCheckpointer(stateStore, w.Snapshot)

	if snap, ok, err := stateStore.Load(); err != nil {
		return err
	} else if ok && len(snap) > 0 {
		if err := w.Restore(snap); err != nil {
			return fmt.Errorf("workspaceworker: restore %s: %w", stateStore.Path(), err)
		}
		log.Printf("[workspaceworker] %s: restored state from %s", cfg.WorkerID, stateStore.Path())
	}

	var started atomic.Bool
	conn.SetOnReconnect(func() {
		if started.Load() {
			// Presence is transient; announce again so the roster and peers
			// learn the worker is back after a dropped stream.
			w.AnnounceReady()
		}
	})

	if err := conn.Start(ctx); err != nil {
		return fmt.Errorf("workspaceworker: connect %s: %w", cfg.BusURL, err)
	}
	if err := w.Start(ctx); err != nil {
		_ = conn.Close()
		return fmt.Errorf("workspaceworker: start: %w", err)
	}
	started.Store(true)

	log.Printf("[workspaceworker] %s: serving workspace on %s (mounts=%v approver=%q state=%s)",
		cfg.WorkerID, cfg.BusURL, backend.Mounts(), decl.Approver(), stateDir)

	<-ctx.Done()
	started.Store(false)

	// Stop the worker first (cancels its loop and durable goroutine), then
	// persist the final snapshot. Checkpointer's mutex ensures no older
	// in-flight callback can overwrite this final write.
	_ = w.Stop()
	if err := checkpointer.Checkpoint(); err != nil {
		log.Printf("[workspaceworker] %s: final checkpoint failed: %v", cfg.WorkerID, err)
	}
	_ = conn.Close()
	return nil
}

// modeName renders the core workspace mode for config.json's initial_mode.
func modeName(mode coreworkspace.Mode) string {
	if mode == coreworkspace.ModeReadOnly {
		return "readonly"
	}
	return "readwrite"
}

// modeFromName maps config.json's initial_mode back to the core workspace mode.
func modeFromName(name string) coreworkspace.Mode {
	if strings.TrimSpace(name) == "readonly" {
		return coreworkspace.ModeReadOnly
	}
	return coreworkspace.ModeFull
}
