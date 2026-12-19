/**
 * The pi worker, assembled.
 *
 * Two halves, deliberately different owners:
 *
 *   `BaseWorker` (from @niq.run/worker-sdk) — the niq side: identity,
 *   presence, discover, tool dispatch, replies, request correlation, the loop.
 *
 *   `PiBackend` (./backend.js) — the Pi side: the embedded agent session, the
 *   turn queue and the event fan-out.
 *
 * This module is only the wiring between them, plus the factory a CLI uses.
 *
 * Flow:
 *   niq caller ── pi.prompt ──▶ this worker ──▶ Pi AgentSession (SDK)
 *   Pi session events ──▶ this worker ──▶ pi.event (broadcast)
 */
import { BaseWorker, type WorkerSideChannel } from "@niq.run/worker-sdk";
import { PiBackend, PI_EVENT, PI_RESULT, type PiBackendOptions } from "./backend.js";

export { PiBackend } from "./backend.js";
export type {
  PiBackendOptions,
  PiCreateResultLike,
  PiEventLike,
  PiLogger,
  PiModelCatalog,
  PiModelInfo,
  PiSessionFactory,
  PiSessionLike,
  PiSessionSpec,
  PiThinkingLevel,
} from "./backend.js";
export {
  DEFAULT_PI_LOGGER,
  NS as PI_NS,
  PI_ABORT,
  PI_EVENT,
  PI_FOLLOW_UP,
  PI_MODEL_LIST,
  PI_MODEL_SET,
  PI_PROMPT,
  PI_RESULT,
  PI_SESSION_NEW,
  PI_SESSION_RESUME,
  PI_STATUS,
  PI_STEER,
} from "./backend.js";

/** The worker type announced to peers (`worker.ready` "type"). */
export const PI_WORKER_TYPE = "pi";

/** The events this worker declares it emits, shown to peers via the roster. */
export const PI_PUBLISHES = [
  {
    type: PI_EVENT,
    description: "Summarized Pi session events (lifecycle, tools, compaction, retries)",
  },
  {
    type: PI_RESULT,
    description: "Final turn result, sent directed to the target worker (the caller by default)",
  },
];

/** Everything the assembled worker needs: backend options plus the bus channel. */
export interface PiWorkerOptions extends PiBackendOptions {
  /** Worker-side bus channel. Built from env/args by the CLI. */
  bus: WorkerSideChannel;
}

/** The assembled pi worker: an interface worker over the Pi backend. */
export class PiWorker {
  readonly backend: PiBackend;
  readonly worker: BaseWorker;

  constructor(opts: PiWorkerOptions) {
    const { bus, ...backendOpts } = opts;
    this.worker = new BaseWorker({ id: bus.id, channel: bus });
    this.worker.setPresence({
      type: PI_WORKER_TYPE,
      description: "Pi coding-agent worker: starts and resumes Pi sessions and runs prompt turns.",
      publishes: PI_PUBLISHES,
    });
    this.backend = new PiBackend(backendOpts);
    // The worker IS the bus handle: the backend sends, requests and listens
    // through it, and serves its tools on it directly.
    this.backend.setHandler(this.worker);
    this.backend.registerTools(this.worker);
  }

  /**
   * Join both sides: connect the bus, start the Pi side, announce presence and
   * serve. Order matters — the backend is bound before anything can arrive.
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

  /** Dispose the Pi session, then leave the bus. */
  async close(): Promise<void> {
    try {
      await this.backend.stop();
    } finally {
      await this.worker.stop();
    }
  }
}
