# niq-workspace — the standalone remote workspace worker

This worker ships **`niq-workspace`**, a first-party remote worker that runs
niq's built-in `core/workers/workspace` worker in its own process and dials a
niq gateway bus with an issued credential.

It is not a reimplementation. The process embeds `core/workers/workspace` and
`core/kit/wsbackend` unchanged, so its tools, schemas, discovery contract,
`worker.readme`, read-only mode, skill discovery and boundary-approval flow stay
in lockstep with the in-process workspace worker.

```
gateway /p/<project>/bus  ◄──HTTP+SSE──  Conn (credential, reconnect)
                                                │ WorkerSideChannel
                                                ▼
                                     core/workers/workspace
                                                │
                                                ▼
                                     core/kit/wsbackend
                                       (mounts + shell + files)
```

## Create the remote identity

In the WebUI (or via `POST /p/<project>/api/workers/create`), create a worker
with placement **`unmanaged-process`** and type `workspace`. The gateway
registers the identity and returns a connect block:

```
NIQ_BUS_URL=http://<gateway>:9527/p/<project>/bus
NIQ_WORKER_ID=<worker id>
NIQ_WORKER_CREDENTIAL=<issued token>
```

A `workspace` remote identity gets the default publish/subscribe grants (`*`).
If the ACL is tightened, the worker needs at least publish `request.*`,
`worker.ready`, `approval.request` and subscribe `worker.health`,
`worker.discover` to behave like the built-in worker.

## Run

Install the npm package (a thin launcher plus the platform binary package):

```sh
npm install -g @niq.run/workspace-worker
```

Or build from source. From the `go/workspace` directory:

```sh
make build          # -> go/bin/niq-workspace
make check          # go vet + go test
make test
make race
make fmt
make clean
make install        # symlink into $PREFIX (default ~/.local/bin)
make run ARGS="--help"
```

### Interactive TUI + background daemon

Run `niq-workspace` with no arguments to open its TUI:

```sh
niq-workspace
```

- **First run** shows a setup form. Paste the gateway connect block (the
  three-line `NIQ_BUS_URL` / `NIQ_WORKER_ID` / `NIQ_WORKER_CREDENTIAL` block)
  into any field, set the mount directory, and press enter on Approver to
  connect. The instance is saved under
  `~/.niq/workers/workspace-worker/instances/<name>/` (default name = worker
  id): `worker.json` (mode `0600`, because it holds the credential) holds only
  the bus connection binding; `config.json` holds the workspace declaration.
- Submitting starts the worker as a **detached background process** and opens
  the dashboard showing connection state, PID/uptime, bus URL, worker id,
  mounts, mode, approver and the recent worker log.
- Keys: `q` detach (leaves the daemon running), `r` restart, `s` stop,
  `c` reconfigure. `Ctrl-C` also detaches. Closing the terminal does not stop
  the daemon.
- On later launches the TUI attaches to the saved profile and automatically
  starts the daemon if it is not already running.

Non-interactive lifecycle commands:

```sh
niq-workspace status [--json]  # daemon + connection + workspace summary
niq-workspace start [flags]    # save flags/env as profile and start in background
niq-workspace stop             # stop background daemon gracefully
niq-workspace restart          # stop + start using saved profile
niq-workspace run [flags]      # foreground server/supervisor mode (old behavior)
```

The daemon writes one instance directory per remote worker:

- `<instance-dir>/worker.json` — **only** the bus connection binding: `bus_url`,
  `worker_id`, `credential`, `type` (0600)
- `<instance-dir>/config.json` — durable declaration: mounts, approver,
  initial_mode
- `<instance-dir>/state.json` — durable mode/parked approvals snapshot
- `<instance-dir>/runtime.json` — PID, connection state, last error, reconnect
  count (no credential)
- `<instance-dir>/worker.log` — daemon log

The default instance directory is
`$NIQ_HOME/workers/workspace-worker/instances/<name>` (`NIQ_HOME` defaults to
`~/.niq`). Without `--instance` / `NIQ_WORKER_INSTANCE` / `--state-dir` /
`NIQ_STATE_DIR`, the sole configured instance is selected; multiple instances
require naming one. `--instance` is only a local alias — the identity on the
bus is `(bus_url, worker_id)` from `worker.json`.

`niq-workspace run` keeps the old foreground flag interface for systemd or a
supervisor: `--bus-url`, `--worker-id`, `--credential`, `--connect-file`,
`--mount`, `--approver`, `--mode`, `--instance`, `--state-dir`, `--config`.
Running with legacy root flags (for example `niq-workspace --bus-url ...`) is
treated as `run`.

Or build directly:

```sh
cd go
go build -o bin/niq-workspace ./workspace/cmd

NIQ_BUS_URL=http://192.168.1.10:9527/p/demo/bus \
NIQ_WORKER_ID=ws-laptop \
NIQ_WORKER_CREDENTIAL=niq1... \
./bin/niq-workspace run --mount /Users/me/work --approver user
```

Release archives for macOS, Linux and Windows (amd64/arm64) are attached to
each GitHub Release; see [`releases/README.md`](../../../releases/README.md).

Or save the connect block to a file and pass `--connect-file block.txt`
(env-style `KEY=VALUE` block or JSON). Precedence is flags > env >
connect file. `--state-dir` / `NIQ_STATE_DIR` chooses the instance directory;
the default is `$NIQ_HOME/workers/workspace-worker/instances/<worker-id>`.

```sh
./bin/niq-workspace --help
```

## Configuration: declaration vs state

The split is the same as the built-in worker:

| Kind | What | Where |
|---|---|---|
| **Connection** | `bus_url`, `worker_id`, `credential`, `type` | `<instance-dir>/worker.json` (0600) |
| **Declaration** | `mounts`, `approver`, `initial_mode` | `<instance-dir>/config.json` (or `--config`) |
| **State** | `mode`, parked approvals | `<instance-dir>/state.json` |

The declaration plays the role of the in-process worker's `params`: it is the
single durable home for mounts and the approver, written through the worker's
`PatchConfig` hook. `mount.add`, `mount.remove` and `approver.set` patch it
atomically; a failed write rolls the in-memory change back exactly as in the
built-in host. `--mount` / `--approver` seed the file only when it does not
exist yet; once it exists, editing the file (or deleting it to reseed) is how
configuration changes. This keeps runtime mount changes alive across restarts
even when the service command carries fixed flags.

State is the same opaque snapshot the built-in `WorkspaceWorker` already
produces (`Snapshot` / `Restore`). It is loaded before `Start`, restored on
`OnDurableChange` notifications, and written one final time on shutdown through
a serialized checkpointer. `mode.set` (readonly / readwrite) and pending
approvals therefore survive process restarts.

The declaration preserves unknown JSON fields verbatim, so a future workspace
feature that adds a config key through `PatchConfig` does not lose it on an
older binary's rewrite.

## Connection behavior

`Conn` implements `core/itfs/bus.WorkerSideChannel` over `httptrans.WorkerSide`:

- the first SSE connection is opened synchronously by `Start`, so a wrong URL
  or credential fails fast;
- after that, a dropped stream is retried with exponential backoff (1s → 30s)
  while the worker's stable events channel stays open;
- every reconnect re-presents the same credential, which the bus validates
  against the identity record; the worker re-announces `worker.ready` presence
  so the roster and peers discover it again.

The credential is a bus identity credential, not a gateway API token. Keep it
private; TLS/VPN belongs in front of the gateway just as for any remote client.

## Files

| File | Responsibility |
|---|---|
| `conn.go` | reconnecting `WorkerSideChannel` (SSE transport, backoff, presence hook, status snapshots) |
| `declaration.go` | atomic `config.json` declaration store + merge-patch semantics |
| `state.go` | atomic `state.json` snapshot store + serialized checkpointer |
| `profile.go` | instance path helpers, `worker.json` connection binding (0600), instance selection |
| `runtime.go` | daemon `runtime.json` status record, log tail, `StatusReport` |
| `daemon.go` | detached daemon start/stop/restart, hidden `_daemon` entry, `status`/`start`/`stop`/`restart` |
| `tui.go` | interactive alternate-screen TUI: first-run setup form and live dashboard |
| `proc_unix.go` / `proc_windows.go` | detach/terminate/liveness platform shims |
| `worker.go` | `Run`: assemble backend + workspace worker + stores, wire reconnect/restore/shutdown |
| `cli.go` | command dispatch, CLI/env/connect-file parsing, defaults, help |
| `cmd/main.go` | `niq-workspace` binary entry point (signals, exit code) |
| `*_test.go` | config/state/CLI/profile/status/TUI/daemon tests plus full HTTP+SSE integration tests |

## Parity notes

- Tools, schemas and behavior come from `core/workers/workspace`; there is no
  duplicated tool list here. `workspace.SchemaDump()` / discover are identical.
- The default approver is `user` (the project's human user worker), matching
  the built-in workspace builder. `--approver ""` explicitly disables the flow.
- Because the host's `unmanaged-process` declaration cannot carry params (the
  host has no channel to pass them to a self-started worker), this worker's
  declaration lives on the machine where it runs. Runtime `mount.add` /
  `mount.remove` / `approver.set` work through the bus exactly as they do for
  an in-process workspace; the WebUI mount and skills endpoints ask the worker
  over the bus and work unchanged.
