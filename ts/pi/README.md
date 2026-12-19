# @niq.run/pi-worker

A niq worker that drives a local [Pi](https://pi.dev) coding agent.
It embeds the in-process Pi SDK
([`@earendil-works/pi-coding-agent`](https://www.npmjs.com/package/@earendil-works/pi-coding-agent))
and exposes a Pi session to the niq bus as ordinary capabilities: start a session,
resume one, prompt, steer, follow up, abort, inspect.

```sh
npm install -g @niq.run/pi-worker   # provides `niq-pi`
niq-pi                             # dials the bus with NIQ_BUS_URL / NIQ_WORKER_ID / NIQ_WORKER_CREDENTIAL
```

Requires Node **22.19+** (Pi's own engine floor). Built on
[`@niq.run/worker-sdk`](https://www.npmjs.com/package/@niq.run/worker-sdk) and
`@earendil-works/pi-coding-agent`.

---

## 1. What it is

A worker is a `BaseWorker`: one side faces the niq bus (identity, tools,
presence, the loop), the other faces an outside world. Here the outside world is
Pi, and the Pi half lives in its own backend class.

```
niq caller ── pi.prompt ──▶ pi worker ──▶ Pi AgentSession (in-process SDK)
                              │
Pi session events ────────────┴──▶ pi.event (broadcast)
```

One worker instance owns **one active session**. A niq worker identity is a
session; for concurrent tasks, run concurrent workers (each with its own bus
identity). The Pi session id and session file are returned on every reply, so a
conversation can be resumed later with `pi.session.resume`.

Pi persists transcripts as JSONL session files (unless `persist` is false); this
worker keeps no transcript of its own.

## 2. Capabilities

| Event | Payload | Reply |
|---|---|---|
| `pi.session.new` | `{ cwd?, provider?, model?, thinking_level?, tools?, persist? }` | `{ session_id, session_file, model, thinking_level, messages, model_fallback? }` |
| `pi.session.resume` | `{ path?, cwd?, continue_recent? }` | same |
| `pi.prompt` | `{ text, target?, forward_events? }` | `{ accepted, session_id, session_file, result_event }` |
| `pi.steer` | `{ text }` | `{ disposition: "queued" \| "handled" }` |
| `pi.follow-up` | `{ text }` | same |
| `pi.abort` | `{}` | `{ aborted }` |
| `pi.model.list` | `{ provider? }` | `{ current, models: [{provider, id, name?, reasoning?, context_window?}] }` |
| `pi.model.set` | `{ provider, model }` | `{ provider, model, applied }` |
| `pi.status` | `{}` | `{ has_session, session_id, session_file, busy, queued, streaming, model, thinking_level, messages }` |
| `worker.readme` | `{}` | text: live usage guide |

Notes:

- `pi.prompt` creates a session on first use. It **always answers immediately**
  once the prompt is accepted; the turn's outcome arrives later as a `pi.result`
  event (`{ok, request_id, trace_id, session_id, session_file, response?, error?}`),
  directed to the target worker (the caller by default). Prompts are **serialized**: a
  prompt sent while another turn runs waits its turn.
- `pi.steer` / `pi.follow-up` reach *into* the running turn (steer) or queue
  after it (follow-up) without waiting in the prompt queue.
- `pi.abort` aborts the oldest unfinished turn (the running one, or the next
  queued one).
- `pi.model.list` asks Pi's own `ModelRuntime` for models with usable
  credentials (optionally narrowed to one provider). `pi.model.set` resolves the
  id there and calls the session's `setModel`; without a session it saves the
  choice for the next one (`applied: "next-session"`). The choice also becomes
  the default for later sessions in this worker.
- `pi.session.resume` needs `path` (a session file) or `continue_recent: true`.
- `target` overrides the configured result target for one prompt;
  `forward_events` forwards every session event, not just the final result.

## 3. Published events

`pi.event` (broadcast), one summarized record per Pi event:

| `type` | Extra fields |
|---|---|
| `agent_start` / `turn_start` / `turn_end` | — |
| `agent_end` | `will_retry` |
| `agent_settled` | `aborted` |
| `message_start` / `message_end` | `role`; assistant text on `message_end` |
| `message_update` | `delta` (only with `--stream-text`) |
| `tool_execution_start` / `_update` / `_end` | `tool`, `tool_call_id`; bounded `args` on start, `partial` on update, `result` + `is_error` + `duration_ms` on end |
| `compaction_start` / `compaction_end` | `reason`; `aborted`, `will_retry` on end |
| `auto_retry_start` / `auto_retry_end` | attempt, error, success |
| `queue_update` | `steering`, `follow_up` |

Token deltas are **not** broadcast by default (they are noisy on a bus); pass
`--stream-text` when you really want them. Long text is truncated.

`pi.result` is the final turn outcome
(`{ok, request_id, trace_id, session_id, session_file, response?, error?}`). It is
**always sent directed**, never broadcast. The recipient is, in order: the
`target` argument of the prompt, the worker's configured `--result-target`, or
the caller that sent the prompt. A typical wiring is a reason worker that reacts
to the coding result:

```sh
niq-pi --result-target reason.0
# then any pi.prompt turn delivers pi.result to reason.0
```

## 4. Configuration

Flags beat environment variables; everything is optional.

| Purpose | Flag | Env | Default |
|---|---|---|---|
| Bus URL | `--bus-url` | `NIQ_BUS_URL` | — |
| Bus identity | `--worker-id` | `NIQ_WORKER_ID` | — |
| Bus credential | `--credential` | `NIQ_WORKER_CREDENTIAL` | — |
| Working directory | `--cwd` | `PI_WORKING_DIR` | process cwd |
| Pi config directory | `--agent-dir` | `PI_AGENT_DIR` | `~/.pi/agent` |
| Provider | `--provider` | `PI_PROVIDER` | Pi default |
| Model | `--model` | `PI_MODEL` | Pi default |
| Thinking level | `--thinking` | `PI_THINKING_LEVEL` | Pi default |
| Tool allowlist | `--tools` | `PI_TOOLS` | Pi defaults |
| Persistence | `--no-persist` | `PI_PERSIST=false` | persist |
| Session directory | `--session-dir` | `PI_SESSION_DIR` | Pi default |
| Stream token deltas | `--stream-text` | `PI_STREAM_TEXT=1` | off |
| Result target worker | `--result-target` | `PI_RESULT_TARGET` | none (results go to the caller) |
| Forward every event | `--forward-events` | `PI_FORWARD_EVENTS` | off |

Credentials and model catalogs are Pi's own (`~/.pi/agent`), so `pi` configured
on the machine is enough.

## 5. Driving it from niq

With a remote-worker connect block from the niq WebUI:

```sh
niq-interface config import pi --from-file ./block.txt
niq-interface request pi.prompt --target pi@bus -d '{"text":"explain this repo"}'
niq-interface request pi.session.resume --target pi@bus -d '{"continue_recent":true}'
niq-interface request pi.status --target pi@bus
niq-interface request pi.abort --target pi@bus
```

## 6. Development

```sh
npm install
npm run typecheck
npm test        # vitest: fake bus + fake Pi session, no model needed
npm run build   # tsc -> dist/
node dist/start.js --help
```

Source layout:

| File | Role |
|---|---|
| `src/backend.ts` | the Pi side: embedded session, turn queue, abort handles, event summaries |
| `src/worker.ts` | the assembly: `BaseWorker` + backend, re-exports |
| `src/start.ts` | the `niq-pi` binary: flags/env -> worker -> run |
| `src/worker.test.ts` | protocol tests against a fake bus and a fake Pi session |

## License

MIT
