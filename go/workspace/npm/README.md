# @nick-run/workspace-go

First-party remote **workspace worker** for [niq](https://github.com/niq-run/niq).

This package is a thin Node.js launcher. The actual Go binary (`niq-workspace`)
ships in per-platform packages installed automatically as npm optional
dependencies:

| Package | Contents |
|---|---|
| `@nick-run/workspace-go` | launcher shim (this package) |
| `@nick-run/workspace-go-darwin-arm64` | macOS Apple Silicon binary |
| `@nick-run/workspace-go-darwin-x64` | macOS Intel binary |
| `@nick-run/workspace-go-linux-arm64` | Linux ARM64 binary |
| `@nick-run/workspace-go-linux-x64` | Linux x64 binary |
| `@nick-run/workspace-go-win32-arm64` | Windows ARM64 binary |
| `@nick-run/workspace-go-win32-x64` | Windows x64 binary |

## Install

```sh
npm install -g @nick-run/workspace-go
```

## Run

Create a `workspace` worker with `unmanaged-process` placement in a niq
project, then pass the connect block to `niq-workspace`:

```sh
NIQ_BUS_URL=http://<gateway>:9527/p/<project>/bus \
NIQ_WORKER_ID=<worker-id> \
NIQ_WORKER_CREDENTIAL=<issued-token> \
niq-workspace --mount /path/to/workspace --approver user
```

See [`go/workspace/README.md`](https://github.com/niq-run/workers/blob/main/go/workspace/README.md)
for configuration, local state, reconnect behavior and parity with niq's
built-in workspace worker.

## Links

- Repository: <https://github.com/niq-run/workers>
- Issues: <https://github.com/niq-run/workers/issues>

## License

MIT
