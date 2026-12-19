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

Or build directly:

```sh
cd go
go build -o bin/niq-workspace ./workspace/cmd

NIQ_BUS_URL=http://192.168.1.10:9527/p/demo/bus \
NIQ_WORKER_ID=ws-laptop \
NIQ_WORKER_CREDENTIAL=niq1... \
./bin/niq-workspace --mount /Users/me/work --approver user
```

Release archives for macOS, Linux and Windows (amd64/arm64) are attached to
each GitHub Release; see [`releases/README.md`](../../../releases/README.md).

Or save the connect block to a file and pass `--connect-file block.txt`
(env-style `KEY=VALUE` block or JSON). Precedence is flags > env >
connect file. `--state-dir` / `NIQ_STATE_DIR` chooses where local state lives;
the default is `$NIQ_HOME/state/workspace-worker/<worker-id>`.

```sh
./bin/niq-workspace --help
```

## Configuration: declaration vs state

The split is the same as the built-in worker:

| Kind | What | Where |
|---|---|---|
| **Declaration** | `mounts`, `approver` | `<state-dir>/config.json` (or `--config`) |
| **State** | `mode`, parked approvals | `<state-dir>/state.json` |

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
| `conn.go` | reconnecting `WorkerSideChannel` (SSE transport, backoff, presence hook) |
| `declaration.go` | atomic `config.json` declaration store + merge-patch semantics |
| `state.go` | atomic `state.json` snapshot store + serialized checkpointer |
| `worker.go` | `Run`: assemble backend + workspace worker + stores, wire reconnect/restore/shutdown |
| `cli.go` | CLI/env/connect-file parsing, defaults, help |
| `cmd/main.go` | `niq-workspace` binary entry point (signals, exit code) |
| `*_test.go` | config/state/CLI unit tests plus full HTTP+SSE integration tests (tools, mounts, mode, approval, restart persistence, bad credential) |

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
