# Go workers

This directory hosts niq workers implemented in Go as one Go module
(`github.com/niq-run/workers/go`). Each worker lives in its own subdirectory,
the same one-directory-per-worker shape as the TypeScript packages at the repo
root.

Workers in this module depend on the niq core module
(`github.com/niq-run/niq`). They import the built-in worker implementation
directly instead of reimplementing it — for example `workspace/` embeds
`core/workers/workspace` and `core/kit/wsbackend` — so a capability change in
niq reaches the standalone worker on the next dependency bump.

## Contents

| Directory | Launcher | Description |
|---|---|---|
| [`workspace/`](workspace/README.md) | `niq-workspace` | First-party standalone remote workspace worker: the built-in workspace worker in its own process, dialing a niq gateway bus with an issued credential |

## Development

From this directory:

```sh
go test ./...
go vet ./...
go build -o bin/niq-workspace ./workspace/cmd
```

Or build just the workspace worker with its Makefile:

```sh
make -C workspace build    # -> go/bin/niq-workspace
make -C workspace check
```

The module requires a released `github.com/niq-run/niq`. To test against a
local niq checkout before a release, use a temporary `replace` (or a `go.work`
file):

```sh
go mod edit -replace github.com/niq-run/niq=../../niq
# ... iterate, then drop the replace before committing
```
