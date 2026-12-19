/**
 * The codex worker, assembled.
 *
 * Two halves, deliberately different owners:
 *
 *   `BaseWorker` (from @niq.run/worker-sdk) — the niq side: identity,
 *   presence, discover, tool dispatch, replies, request correlation, the loop.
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
import { BaseWorker, type WorkerSideChannel } from "@niq.run/worker-sdk";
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
    description: "Final turn result, sent directed to the target worker (the caller by default)",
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
  readonly worker: BaseWorker;

  constructor(opts: CodexWorkerOptions) {
    const { bus, ...backendOpts } = opts;
    this.worker = new BaseWorker({ id: bus.id, channel: bus });
    this.worker.setPresence({
      type: CODEX_WORKER_TYPE,
      description: "Codex coding-agent worker: starts and resumes Codex threads and runs prompt turns.",
      publishes: CODEX_PUBLISHES,
    });
    this.backend = new CodexBackend(backendOpts);
    // The worker IS the bus handle: the backend sends, requests and listens
    // through it, and serves its tools on it directly.
    this.backend.setHandler(this.worker);
    this.backend.registerTools(this.worker);
  }

  /**
   * Join both sides: connect the bus, start the Codex side, announce presence
   * and serve. Order matters — the backend is bound before anything can arrive.
   */
  async connect(): Promise<void> {
    await this.worker.connectBus();
    await this.backend.start();
    await this.worker.startServing();
  }

  /** Connect, then serve until the bus stream ends or {@link close}. */
  async run(): Promise<void> {
    await this.connect();
    await this.worker.done();
  }

  /** Stop the Codex side, then leave the bus. */
  async close(): Promise<void> {
    try {
      await this.backend.stop();
    } finally {
      await this.worker.stop();
    }
  }
}
