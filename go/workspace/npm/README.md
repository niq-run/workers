# @niq.run/workspace-worker

First-party remote **workspace worker** for [niq](https://github.com/niq-run/niq).

This package is a thin Node.js launcher. The actual Go binary (`niq-workspace`)
ships in per-platform packages installed automatically as npm optional
dependencies:

| Package | Contents |
|---|---|
| `@niq.run/workspace-worker` | launcher shim (this package) |
| `@niq.run/workspace-worker-darwin-arm64` | macOS Apple Silicon binary |
| `@niq.run/workspace-worker-darwin-x64` | macOS Intel binary |
| `@niq.run/workspace-worker-linux-arm64` | Linux ARM64 binary |
| `@niq.run/workspace-worker-linux-x64` | Linux x64 binary |
| `@niq.run/workspace-worker-win32-arm64` | Windows ARM64 binary |
| `@niq.run/workspace-worker-win32-x64` | Windows x64 binary |

## Install

```sh
npm install -g @niq.run/workspace-worker
```

## Run

Create a `workspace` worker with `unmanaged-process` placement in a niq
project. Then simply run:

```sh
niq-workspace
```

On first run the TUI asks for the connect block (`NIQ_BUS_URL`,
`NIQ_WORKER_ID`, `NIQ_WORKER_CREDENTIAL`) and mount directory, saves an
instance under `~/.niq/workers/workspace-worker/instances/<name>/`, and starts
the worker as a detached background daemon. `q` detaches from the TUI while
the daemon keeps running; `niq-workspace status`, `stop`, `restart` manage it
later. Multiple instances can be selected with `--instance <name>` or
`NIQ_WORKER_INSTANCE`.

For foreground/service mode:

```sh
NIQ_BUS_URL=http://<gateway>:9527/p/<project>/bus \
NIQ_WORKER_ID=<worker-id> \
NIQ_WORKER_CREDENTIAL=<issued-token> \
niq-workspace run --mount /path/to/workspace --approver user
```

See [`go/workspace/README.md`](https://github.com/niq-run/workers/blob/main/go/workspace/README.md)
for configuration, local state, reconnect behavior and parity with niq's
built-in workspace worker.

## Links

- Repository: <https://github.com/niq-run/workers>
- Issues: <https://github.com/niq-run/workers/issues>

## License

MIT
