/**
 * The pi worker, assembled.
 *
 * Two halves, deliberately different owners:
 *
 *   `InterfaceWorker` (from @niq.run/worker-sdk) — the niq side: identity,
 *   presence, discover, tool dispatch, replies, request correlation.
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
import { InterfaceWorker, type WorkerSideChannel } from "@niq.run/worker-sdk";
import { PiBackend, PI_EVENT, PI_RESULT, type PiBackendOptions } from "./backend.js";

export { PiBackend } from "./backend.js";
export type {
  PiBackendOptions,
  PiCreateResultLike,
  PiEventLike,
  PiLogger,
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
    description: "Final turn result, sent to the configured target worker (or broadcast)",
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
  readonly worker: InterfaceWorker;

  constructor(opts: PiWorkerOptions) {
    const { bus, ...backendOpts } = opts;
    this.backend = new PiBackend(backendOpts);
    this.worker = new InterfaceWorker({
      id: bus.id,
      channel: bus,
      type: PI_WORKER_TYPE,
      publishes: PI_PUBLISHES,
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

  /** Leave the bus and dispose the Pi session. */
  async close(): Promise<void> {
    await this.worker.stop();
  }
}
