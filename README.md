# workers

This repository hosts **niq extension workers** — interesting and useful workers
that don't belong in the core niq runtime but are fine to ship on their own.
Each worker is an **independent project** (own package, own launcher).

> **Status: early, moving fast.** Like niq itself, this is early-stage and APIs
> may change without notice.

## What is a Worker

In niq, a **Worker** is the single extension concept: an actor-like unit that
holds its own state and communicates only by sending and reacting to messages
over an event bus. Every worker in this repo is such a unit: TypeScript workers use the TypeScript
SDK and live under `ts/`; Go workers live under `go/` and import the niq core
module directly. Both connect to the bus over the same HTTP + SSE protocol.

## Repository layout

TypeScript workers share the npm workspace under `ts/`; Go workers share the Go
module under `go/`:

```
workers/
├── ts/                # TypeScript workers (npm workspaces)
│   ├── package.json   #   npm workspace root — an entry exists for each worker below
│   ├── package-lock.json
│   ├── tsconfig.base.json
│   ├── hello/         #   @niq.run/hello-worker     — reference example (bin: niq-hello)
│   ├── interface/     #   @niq.run/interface-worker — generic interface worker, CLI + MCP (bin: niq-interface)
│   ├── lark/          #   @niq.run/lark-worker      — Feishu WebSocket bridge (bin: niq-lark)
│   ├── codex/         #   @niq.run/codex-worker     — Codex coding-agent bridge (bin: niq-codex)
│   └── pi/            #   @niq.run/pi-worker        — Pi coding-agent bridge (bin: niq-pi)
└── go/                # Go workers module (github.com/niq-run/workers/go)
    └── workspace/     #   first-party remote workspace worker (bin: niq-workspace)
```

- Each TypeScript worker is an independent npm package with its own `bin`, e.g.
  `niq-hello`, `niq-lark`. The `bin` targets a compiled app entry
  (`dist/start.js`, built from `src/start.ts`), so each worker runs as a
  standalone app with one command — the MCP-server style.
- TypeScript workers depend on the **`@niq.run/worker-sdk` npm package**
  (published from the [niq core repo](https://github.com/niq-run/niq), under
  `niq/sdk/ts`). The `start.ts` entrypoints reuse the SDK's CLI helpers
  (`parseCliArgs`, `busConnFromArgs`, `runWorkerApp`) so connection bootstrap
  and arg parsing aren't re-implemented per worker.
- The Go module (`go/`) depends on `github.com/niq-run/niq` and reuses the
  built-in worker implementations from core, so its binaries stay in lockstep
  with the in-process workers. Build with Go 1.26+.

## Install

```sh
npm install -g @niq.run/hello-worker
npm install -g @niq.run/lark-worker
```

Install the Go workspace worker from npm (platform binary included):

```sh
npm install -g @niq.run/workspace-worker
```

Install the interface worker from npm:

```sh
npm install -g @niq.run/interface-worker
```

> Renamed from `@niq.run/agent-interface-worker`, which is deprecated on npm and
> points here. Installing the old name still works for one release (bin
> `niq-agent`).

Or build any worker from this checkout:

```sh
cd ts
npm ci -w interface
npm install -g ./interface --install-links
```

Then run each worker's own launcher, or import it in code:

```ts
import { LarkWorker, larkConfigFromEnv } from "@niq.run/lark-worker";
```

## Current workers

| Package | Launcher | Description |
|---|---|---|
| `@niq.run/hello-worker` | `niq-hello` | **Reference example — start here to build a worker.** A complete, small worker that demonstrates every part of the contract: state, two tool-shaped extensions (text reply + object reply), a declared broadcast, `worker.readme` / `worker.help`, flag > env > default config, graceful shutdown, and fake-bus tests |
| `@niq.run/interface-worker` | `niq-interface` | Generic out-of-process interface worker: CLI and stdio MCP (one-shot, or persistent with an in-memory inbox for send-then-poll). Dials a niq bus from a multi-source credential file matching the WebUI's remote-worker connect block, sends directed events, requests a reply, streams events. The remote counterpart of the built-in interface worker; ships a companion agent skill (`niq-interface skill install`) |
| `@niq.run/lark-worker` | `niq-lark` | Feishu long-connection bridge: connects to Lark over WebSocket and forwards inbound messages to a reason worker, selected per-chat via a persistent routing map (per-chat → default → fallback), pushing the reason reply (its `send_message` → `worker.input`) back to the Feishu chat |
| `@niq.run/codex-worker` | `niq-codex` | Codex coding-agent bridge: drives OpenAI Codex threads through `@openai/codex-sdk` — `codex.session.new` / `codex.session.resume` / `codex.prompt` / `codex.status` / `codex.abort`, streaming summarized turn events as `codex.event` |
| `@niq.run/pi-worker` | `niq-pi` | Pi coding-agent bridge: embeds `@earendil-works/pi-coding-agent` in-process — `pi.session.new` / `pi.session.resume` / `pi.prompt` / `pi.steer` / `pi.follow-up` / `pi.abort` / `pi.status`, streaming summarized session events as `pi.event` |
| `go/workspace` (Go) | `niq-workspace` | First-party standalone remote workspace worker: imports niq's built-in `core/workers/workspace` and `core/kit/wsbackend` unchanged, runs as an independent Go process with an interactive TUI and detached background daemon (`q` detaches, `status`/`start`/`stop`/`restart` manage it), and dials a niq gateway bus with an issued credential. Same tools, schemas, `skills`, mount/mode/approver controls and boundary-approval flow as the in-process workspace worker; durable declaration and state live under its state directory. See [`go/workspace/README.md`](go/workspace/README.md) |

## Agent bootstrap: interface worker from a repo URL

Given only this repository's URL, an agent can install the interface worker CLI
and its skill, then dial a niq bus:

```sh
git clone https://github.com/niq-run/workers.git
cd workers/ts
npm ci -w interface
npm install -g ./interface --install-links
niq-interface skill install

# with the connect block copied from the niq WebUI for a remote worker:
niq-interface config import 11 --from-file ./block.txt
niq-interface ping --source 11
niq-interface say "hello" --target reason.0 --source 11
```

The skill is also readable without installing:
[`ts/interface/skills/niq-interface/SKILL.md`](ts/interface/skills/niq-interface/SKILL.md).
Full details: [`ts/interface/README.md`](ts/interface/README.md).

Sends are directed only and there is no implicit target: if the id is unknown,
the agent must ask the user. In many projects the main reason worker is named
`niq` — a common candidate, not a default.

## Add a worker

`ts/hello/` is the canonical example: copy it, rename the package, and replace
the capabilities. Its guide — [`ts/hello/README.md`](ts/hello/README.md) — walks through the
file layout, the lifecycle contract, the extension registry, replies, presence,
config layering, tests and packaging, and ends with a copy-and-rename checklist.

In short, a worker is a small package:

1. `src/worker.ts` — the worker class: connection options, state, extensions
   (`register` with a schema), handlers, `run()` / `close()`. Importable in
   process and by tests.
2. `src/start.ts` — the `#!/usr/bin/env node` entrypoint compiled to
   `dist/start.js`; the package `bin` points here, so the worker runs as a
   standalone app with one command. It reuses the SDK's `parseCliArgs`,
   `busConnFromArgs` and `runWorkerApp` instead of re-implementing bootstrap.
3. `src/worker.test.ts` — protocol-level tests against a fake bus (no live bus).
4. `package.json` with `bin`, plus a `tsconfig.json` extending
   `../tsconfig.base.json`.

Then register the package in `ts/package.json`'s `workspaces` array and run
`npm test`, `npm run typecheck` and `npm run build` from `ts/`.

Every worker is the same thing: a `BaseWorker` — identity, tools, replies,
presence, and the bus loop with `request` / `onEvent`. A worker whose job is a
**seam to an outside world** (a chat platform, a protocol, a local harness) keeps
the outward half in its own class (`lark`, `codex`, `pi` under
`src/backend.ts`) and holds it from the assembly; the worker itself is still a
plain `BaseWorker`. `hello` is the smallest example; `lark` shows the seam.

## Development

TypeScript workspaces (from `ts/`):

```sh
cd ts
npm install        # one npm workspace per worker
npm run typecheck
npm test           # vitest (each workspace)
npm run build      # tsc -> dist/
```

Go workers (from `go/`):

```sh
cd go
go test ./...
go vet ./...
go build -o bin/niq-workspace ./workspace/cmd
```

Go workers depend on the released `github.com/niq-run/niq` module (bump it to
pick up built-in worker changes). To verify against a local niq checkout before
a release, use `go mod edit -replace github.com/niq-run/niq=../../niq` or a
`go.work` file.

Workers resolve `@niq.run/worker-sdk` from npm. When `start.ts` relies on a
**new** SDK feature, publish the SDK first (from `niq/sdk/ts`, `npm run
release`) so the published version carries it; until then the local
`typecheck` will report the un-exported helpers. To verify against an
unpublished SDK locally, point `@niq.run/worker-sdk` in the worker's
`ts/<worker>/package.json` at `file:../../../niq/sdk/ts`.

## SDK CLI helpers used by `start.ts`

Out-of-process workers share launch plumbing via `@niq.run/worker-sdk`:

- `parseCliArgs(argv)` — parse `--key value` / `--key`, flag `--help`/`-h`.
- `busConnFromArgs(opts)` — layer `--bus-url` / `--worker-id` / `--credential`
  over the supervisor-injected env (`NIQ_BUS_URL` / `NIQ_WORKER_ID` /
  `NIQ_WORKER_CREDENTIAL`) into bus connection params.
- `runWorkerApp(main)` — run the app body, log + set `exitCode = 1` on failure.

## Release

One path-qualified tag publishes exactly one package via
`.github/workflows/release.yml`:

- **TypeScript worker** — tag `ts/<worker>/vX.Y.Z` (e.g. `ts/hello/v0.3.2`,
  `ts/codex/v0.1.3`): checks that `ts/<worker>/package.json` matches the tag,
  tests/builds that workspace, and publishes only that npm package.
- **Go worker** — tag `go/<worker>/vX.Y.Z` (e.g. `go/workspace/v0.1.0`): builds
  the `niq-<worker>` binaries, creates the GitHub Release at the tag (macOS,
  Linux, Windows on amd64/arm64 plus `checksums.txt`), and publishes the Go
  worker's npm packages (main + per-platform optional packages).

The tag's path names the package explicitly, so same-version packages never
collide. See [`releases/README.md`](releases/README.md) for cutting a release
and the optional release-notes files.

## Related

- **niq core** — <https://github.com/niq-run/niq>: the event-driven,
  decentralized agent runtime (the event bus, the worker swarm, and the
  in-process workers). The TypeScript worker SDK (`@niq.run/worker-sdk`) lives
  here under `niq/sdk/ts`.
- **This repo** (`niq-run/workers`): standalone (out-of-process) workers built
  on that SDK.

## License

MIT