# @niq.run/codex-worker

A niq worker that drives a local [OpenAI Codex](https://github.com/openai/codex)
coding agent. It embeds the official TypeScript SDK
([`@openai/codex-sdk`](https://www.npmjs.com/package/@openai/codex-sdk)) and exposes
Codex threads to the niq bus as ordinary capabilities: start a session, resume one,
prompt, inspect, abort.

```sh
npm install -g @niq.run/codex-worker   # provides `niq-codex`
niq-codex                              # dials the bus with NIQ_BUS_URL / NIQ_WORKER_ID / NIQ_WORKER_CREDENTIAL
```

Built on [`@niq.run/worker-sdk`](https://www.npmjs.com/package/@niq.run/worker-sdk)
and `@openai/codex-sdk`; those are its only runtime dependencies.

---

## 1. What it is

A worker is a `BaseWorker`: one side faces the niq bus (identity, tools,
presence, the loop), the other faces an outside world. Here the outside world is
Codex, and the Codex half lives in its own backend class.

```
niq caller ── codex.prompt ──▶ codex worker ──▶ Codex thread (codex SDK)
                                   │
Codex turn events ─────────────────┴──▶ codex.event (broadcast)
```

One worker instance owns **one active thread**. A niq worker identity is a
session; for concurrent tasks, run concurrent workers (each with its own bus
identity). The Codex thread id is returned on every reply, so a conversation can
be resumed later from any worker with `codex.session.resume`.

Codex persists threads itself under `~/.codex/sessions`; this worker keeps no
transcript of its own.

## 2. Capabilities

| Event | Payload | Reply |
|---|---|---|
| `codex.session.new` | `{ cwd?, model?, sandbox_mode?, approval_policy?, skip_git_check?, additional_directories? }` | `{ thread_id, has_session, working_directory, model }` |
| `codex.session.resume` | same + `thread_id` (required) | same |
| `codex.prompt` | `{ text, target?, forward_events? }` | `{ accepted, thread_id, result_event }` |
| `codex.status` | `{}` | `{ has_session, thread_id, turns, busy, queued, working_directory, model }` |
| `codex.abort` | `{}` | `{ aborted }` |
| `worker.readme` | `{}` | text: live usage guide |

Notes:

- `codex.prompt` creates a thread on first use. It **always answers
  immediately** once the prompt is accepted; the turn's outcome arrives later as
  a `codex.result` event (`{ok, request_id, trace_id, thread_id, final_response,
  items, usage?, error?}`), directed to the target worker (the caller by default). Turns on
  one thread are **serialized**: a prompt sent while another turn runs waits its
  turn.
- `codex.abort` aborts the oldest unfinished turn (the running one, or the next
  queued one).
- `target` overrides the configured result target for one prompt;
  `forward_events` forwards every streamed event, not just the final result.
- A thread id is assigned by Codex on the first turn, so a brand-new session
  reports `thread_id: ""` until `codex.prompt` runs.

## 3. Published events

`codex.event` (broadcast), one summarized record per SDK event:

| `type` | Extra fields |
|---|---|
| `thread.started` | `thread_id` |
| `turn.started` | — |
| `item.started` / `item.updated` / `item.completed` | `item`: `{id, type}` plus type-specific fields (agent text, command + exit code + truncated output, file changes, MCP tool with bounded arguments/result, tool name, todo list, …) |
| `turn.completed` | `usage` |
| `turn.failed` | `error` |
| `error` | `message` |

Payloads are bounded: long agent text and command output are truncated.

`codex.result` is the final turn outcome
(`{ok, request_id, trace_id, thread_id, final_response, items, usage?, error?}`).
It is **always sent directed**, never broadcast. The recipient is, in order:
the `target` argument of the prompt, the worker's configured `--result-target`,
or the caller that sent the prompt. A typical wiring is a reason worker that
reacts to the coding result:

```sh
niq-codex --result-target reason.0
# then any codex.prompt turn delivers codex.result to reason.0
```

## 4. Configuration

Flags beat environment variables; everything is optional.

| Purpose | Flag | Env | Default |
|---|---|---|---|
| Bus URL | `--bus-url` | `NIQ_BUS_URL` | — |
| Bus identity | `--worker-id` | `NIQ_WORKER_ID` | — |
| Bus credential | `--credential` | `NIQ_WORKER_CREDENTIAL` | — |
| Working directory | `--cwd` | `CODEX_WORKING_DIR` | process cwd |
| Model | `--model` | `CODEX_MODEL` | Codex CLI default |
| Sandbox | `--sandbox` | `CODEX_SANDBOX_MODE` | CLI default |
| Approval policy | `--approval` | `CODEX_APPROVAL_POLICY` | CLI default |
| Skip git check | `--skip-git-check` | `CODEX_SKIP_GIT_CHECK` | off |
| Extra directories | `--additional-dirs` | `CODEX_ADDITIONAL_DIRS` | — |
| Reasoning effort | `--reasoning-effort` | `CODEX_REASONING_EFFORT` | CLI default |
| `codex` executable | `--codex-path` | `CODEX_PATH` | SDK-managed |
| API key | `--api-key` | `CODEX_API_KEY` | Codex CLI login |
| OpenAI-compatible URL | `--codex-base-url` | `CODEX_BASE_URL` | Codex CLI default |
| Result target worker | `--result-target` | `CODEX_RESULT_TARGET` | none (results go to the caller) |
| Forward every event | `--forward-events` | `CODEX_FORWARD_EVENTS` | off |

Auth: if you have run `codex login`, no key is needed. Otherwise pass
`CODEX_API_KEY` (or an OpenAI-compatible endpoint + key).

## 5. Driving it from niq

With a remote-worker connect block from the niq WebUI:

```sh
niq-interface config import codex --from-file ./block.txt
niq-interface request codex.prompt --target codex@bus -d '{"text":"list the files and fix the failing test"}'
niq-interface request codex.session.resume --target codex@bus -d '{"thread_id":"<id>"}'
niq-interface request codex.status --target codex@bus
niq-interface request codex.abort --target codex@bus
```

## 6. Development

```sh
npm install
npm run typecheck
npm test        # vitest: fake bus + fake Codex client, no model needed
npm run build   # tsc -> dist/
node dist/start.js --help
```

Source layout:

| File | Role |
|---|---|
| `src/backend.ts` | the Codex side: client, thread, turn queue, abort handles, event summaries |
| `src/worker.ts` | the assembly: `BaseWorker` + backend, re-exports |
| `src/start.ts` | the `niq-codex` binary: flags/env -> worker -> run |
| `src/worker.test.ts` | protocol tests against a fake bus and a fake Codex client |

## License

MIT
