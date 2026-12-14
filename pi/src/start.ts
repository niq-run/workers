#!/usr/bin/env node
/**
 * Shipped as the binary `niq-pi` (@niq.run/pi-worker).
 *
 *   node dist/start.js [--key value ...]
 *
 * Bus connection comes from `busConnFromArgs` (--bus-url / --worker-id /
 * --credential layered over NIQ_BUS_URL / NIQ_WORKER_ID / NIQ_WORKER_CREDENTIAL).
 *
 * Pi configuration, flags > env > default:
 *   --cwd <dir>          PI_WORKING_DIR        (default: process cwd)
 *   --agent-dir <dir>    PI_AGENT_DIR          Pi global config dir (default ~/.pi/agent)
 *   --provider <id>      PI_PROVIDER
 *   --model <id>         PI_MODEL
 *   --thinking <level>   PI_THINKING_LEVEL     off|minimal|low|medium|high|xhigh|max
 *   --tools <list>       PI_TOOLS              comma-separated tool allowlist
 *   --no-persist         PI_PERSIST=false      keep the transcript in memory
 *   --session-dir <dir>  PI_SESSION_DIR
 *   --stream-text        PI_STREAM_TEXT=1      broadcast token deltas too
 *   --result-target <id> PI_RESULT_TARGET      worker that receives turn results
 *   --forward-events     PI_FORWARD_EVENTS     forward every event, not just results
 */
import {
  HTTPWorkerClient,
  busConnFromArgs,
  parseCliArgs,
  runWorkerApp,
} from "@niq.run/worker-sdk";
import { PiWorker, type PiBackendOptions, type PiThinkingLevel } from "./worker.js";

const THINKING_LEVELS: readonly PiThinkingLevel[] = [
  "off",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
];

function usage(): void {
  console.error(
    "usage: niq-pi [--key value ...]\n" +
      "  --bus-url <url>      bus base URL (else NIQ_BUS_URL)\n" +
      "  --worker-id <id>     bus identity (else NIQ_WORKER_ID)\n" +
      "  --credential <cred>  bus credential (else NIQ_WORKER_CREDENTIAL)\n" +
      "  --cwd <dir>          working directory for the agent (else PI_WORKING_DIR; default: process cwd)\n" +
      "  --agent-dir <dir>    Pi global config dir (else PI_AGENT_DIR; default ~/.pi/agent)\n" +
      "  --provider <id>      model provider (else PI_PROVIDER)\n" +
      "  --model <id>         model id (else PI_MODEL)\n" +
      "  --thinking <level>   off|minimal|low|medium|high|xhigh|max (else PI_THINKING_LEVEL)\n" +
      "  --tools <list>       tool allowlist, comma-separated (else PI_TOOLS)\n" +
      "  --no-persist         keep the transcript in memory (else PI_PERSIST=false)\n" +
      "  --session-dir <dir>  session file directory (else PI_SESSION_DIR)\n" +
      "  --stream-text        broadcast token deltas too (else PI_STREAM_TEXT=1)\n" +
      "  --result-target <id> worker id that receives turn results (else PI_RESULT_TARGET)\n" +
      "  --forward-events     forward every session event to the target (else PI_FORWARD_EVENTS)\n" +
      "  --help               print this help",
  );
}

const { help, opts } = parseCliArgs(process.argv);
if (help) {
  usage();
  process.exit(0);
}

await runWorkerApp(async () => {
  const bus = new HTTPWorkerClient(busConnFromArgs(opts));
  const env = process.env;

  const thinking = String(opts["thinking"] ?? env.PI_THINKING_LEVEL ?? "").trim();
  if (thinking && !THINKING_LEVELS.includes(thinking as PiThinkingLevel)) {
    throw new Error(`invalid thinking level "${thinking}"; expected ${THINKING_LEVELS.join(" | ")}`);
  }

  const persistRaw = String(opts["no-persist"] ? "false" : (env.PI_PERSIST ?? "")).toLowerCase();
  const persist = persistRaw === "" ? undefined : !(persistRaw === "false" || persistRaw === "0");
  const streamTextRaw = String(opts["stream-text"] ? "1" : (env.PI_STREAM_TEXT ?? "")).toLowerCase();
  const streamText = streamTextRaw === "1" || streamTextRaw === "true";
  const forwardRaw = String(
    opts["forward-events"] ? "1" : (env.PI_FORWARD_EVENTS ?? ""),
  ).toLowerCase();
  const forwardEvents = forwardRaw === "1" || forwardRaw === "true";
  const resultTarget = String(opts["result-target"] ?? env.PI_RESULT_TARGET ?? "").trim();

  const tools = String(opts["tools"] ?? env.PI_TOOLS ?? "")
    .split(",")
    .map((t) => t.trim())
    .filter(Boolean);

  const backend: PiBackendOptions = {
    ...(opts["cwd"] !== undefined || env.PI_WORKING_DIR
      ? { cwd: String(opts["cwd"] ?? env.PI_WORKING_DIR) }
      : {}),
    ...(opts["agent-dir"] !== undefined || env.PI_AGENT_DIR
      ? { agentDir: String(opts["agent-dir"] ?? env.PI_AGENT_DIR) }
      : {}),
    ...(opts["provider"] !== undefined || env.PI_PROVIDER
      ? { provider: String(opts["provider"] ?? env.PI_PROVIDER) }
      : {}),
    ...(opts["model"] !== undefined || env.PI_MODEL
      ? { model: String(opts["model"] ?? env.PI_MODEL) }
      : {}),
    ...(thinking ? { thinkingLevel: thinking as PiThinkingLevel } : {}),
    ...(tools.length > 0 ? { tools } : {}),
    ...(persist !== undefined ? { persist } : {}),
    ...(opts["session-dir"] !== undefined || env.PI_SESSION_DIR
      ? { sessionDir: String(opts["session-dir"] ?? env.PI_SESSION_DIR) }
      : {}),
    ...(streamText ? { streamText: true } : {}),
    ...(resultTarget ? { resultTarget } : {}),
    ...(forwardEvents ? { forwardEvents: true } : {}),
  };

  const worker = new PiWorker({ ...backend, bus });

  console.error(
    `[pi] ${bus.id} connecting to ${busConnFromArgs(opts).baseURL} ` +
      `(serves pi.session.new, pi.session.resume, pi.prompt, pi.steer, pi.follow-up, pi.abort, pi.status; ` +
      `publishes pi.event)`,
  );

  let closing = false;
  const shutdown = async (): Promise<void> => {
    if (closing) return;
    closing = true;
    try {
      await worker.close();
    } finally {
      process.exit(0);
    }
  };
  process.once("SIGINT", () => void shutdown());
  process.once("SIGTERM", () => void shutdown());

  await worker.run();
  await worker.close().catch(() => {});
});
