/**
 * The codex worker, assembled.
 *
 * Two halves, deliberately different owners:
 *
 *   `InterfaceWorker` (from @niq.run/worker-sdk) — the niq side: identity,
 *   presence, discover, tool dispatch, replies, request correlation.
 *
 *   `CodexBackend` (./backend.js) — the Codex side: the SDK client, the thread,
 *   the turn queue and the event fan-out.
 *
 * This module is only the wiring between them, plus the factory a CLI uses.
 *
 * Flow:
 *   niq caller ── codex.prompt ──▶ this worker ──▶ Codex thread (SDK)
 *   Codex turn events ──▶ this worker ──▶ codex.event (broadcast)
 */
import { InterfaceWorker, type WorkerSideChannel } from "@niq.run/worker-sdk";
import { CodexBackend, CODEX_EVENT, CODEX_RESULT, type CodexBackendOptions } from "./backend.js";

export { CodexBackend } from "./backend.js";
export type {
  CodexApprovalMode,
  CodexBackendOptions,
  CodexClientLike,
  CodexEventLike,
  CodexLogger,
  CodexSandboxMode,
  CodexStreamLike,
  CodexThreadLike,
  CodexThreadOptionsLike,
} from "./backend.js";
export {
  CODEX_ABORT,
  CODEX_EVENT,
  CODEX_PROMPT,
  CODEX_RESULT,
  CODEX_SESSION_NEW,
  CODEX_SESSION_RESUME,
  CODEX_STATUS,
  DEFAULT_CODEX_LOGGER,
  NS as CODEX_NS,
} from "./backend.js";

/** The worker type announced to peers (`worker.ready` "type"). */
export const CODEX_WORKER_TYPE = "codex";

/** The events this worker declares it emits, shown to peers via the roster. */
export const CODEX_PUBLISHES = [
  {
    type: CODEX_EVENT,
    description: "Summarized Codex turn events (items, usage, errors) as they stream",
  },
  {
    type: CODEX_RESULT,
    description: "Final turn result, sent to the configured target worker (or broadcast)",
  },
];

/** Everything the assembled worker needs: backend options plus the bus channel. */
export interface CodexWorkerOptions extends CodexBackendOptions {
  /** Worker-side bus channel. Built from env/args by the CLI. */
  bus: WorkerSideChannel;
}

/** The assembled codex worker: an interface worker over the Codex backend. */
export class CodexWorker {
  readonly backend: CodexBackend;
  readonly worker: InterfaceWorker;

  constructor(opts: CodexWorkerOptions) {
    const { bus, ...backendOpts } = opts;
    this.backend = new CodexBackend(backendOpts);
    this.worker = new InterfaceWorker({
      id: bus.id,
      channel: bus,
      type: CODEX_WORKER_TYPE,
      publishes: CODEX_PUBLISHES,
      backends: [this.backend],
    });
    // The assembly is the one place that knows both halves, so it is where the
    // backend's tools get attached to the worker that serves them.
    this.backend.registerTools(this.worker);
  }

  /** Join the bus: connect, inject the handler, announce presence, serve. */
  async connect(): Promise<void> {
    await this.worker.start();
  }

  /** Connect, then serve until the bus stream ends or {@link close}. */
  async run(): Promise<void> {
    await this.connect();
    await this.worker.done();
  }

  /** Leave the bus and drop the Codex session. */
  async close(): Promise<void> {
    await this.worker.stop();
  }
}
