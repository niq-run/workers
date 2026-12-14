#!/usr/bin/env node
/**
 * Shipped as the binary `niq-codex` (@niq.run/codex-worker).
 *
 *   node dist/start.js [--key value ...]
 *
 * Bus connection comes from `busConnFromArgs` (--bus-url / --worker-id /
 * --credential layered over NIQ_BUS_URL / NIQ_WORKER_ID / NIQ_WORKER_CREDENTIAL).
 *
 * Codex configuration, flags > env > default:
 *   --cwd <dir>                CODEX_WORKING_DIR       (default: process cwd)
 *   --model <id>               CODEX_MODEL             (default: Codex CLI default)
 *   --sandbox <mode>           CODEX_SANDBOX_MODE      read-only | workspace-write | danger-full-access
 *   --approval <mode>          CODEX_APPROVAL_POLICY   never | on-request | on-failure | untrusted
 *   --skip-git-check           CODEX_SKIP_GIT_CHECK    run outside a git repository
 *   --additional-dirs <dirs>   CODEX_ADDITIONAL_DIRS   comma-separated extra directories
 *   --reasoning-effort <e>     CODEX_REASONING_EFFORT
 *   --codex-path <path>        CODEX_PATH              codex executable override
 *   --api-key <key>            CODEX_API_KEY
 *   --codex-base-url <url>     CODEX_BASE_URL
 *   --result-target <id>       CODEX_RESULT_TARGET     worker that receives turn results
 *   --forward-events           CODEX_FORWARD_EVENTS    forward every event, not just results
 */
import {
  HTTPWorkerClient,
  busConnFromArgs,
  parseCliArgs,
  runWorkerApp,
} from "@niq.run/worker-sdk";
import {
  CodexWorker,
  type CodexApprovalMode,
  type CodexBackendOptions,
  type CodexSandboxMode,
} from "./worker.js";

function usage(): void {
  console.error(
    "usage: niq-codex [--key value ...]\n" +
      "  --bus-url <url>          bus base URL (else NIQ_BUS_URL)\n" +
      "  --worker-id <id>         bus identity (else NIQ_WORKER_ID)\n" +
      "  --credential <cred>      bus credential (else NIQ_WORKER_CREDENTIAL)\n" +
      "  --cwd <dir>              Codex working directory (else CODEX_WORKING_DIR; default: process cwd)\n" +
      "  --model <id>             Codex model (else CODEX_MODEL; default: CLI default)\n" +
      "  --sandbox <mode>         read-only | workspace-write | danger-full-access (else CODEX_SANDBOX_MODE)\n" +
      "  --approval <mode>        never | on-request | on-failure | untrusted (else CODEX_APPROVAL_POLICY)\n" +
      "  --skip-git-check         allow running outside a git repository (else CODEX_SKIP_GIT_CHECK)\n" +
      "  --additional-dirs <dirs> extra directories, comma-separated (else CODEX_ADDITIONAL_DIRS)\n" +
      "  --reasoning-effort <e>   reasoning effort (else CODEX_REASONING_EFFORT)\n" +
      "  --codex-path <path>      codex executable (else CODEX_PATH)\n" +
      "  --api-key <key>          API key for Codex (else CODEX_API_KEY)\n" +
      "  --codex-base-url <url>   OpenAI-compatible base URL (else CODEX_BASE_URL)\n" +
      "  --result-target <id>     worker id that receives turn results (else CODEX_RESULT_TARGET)\n" +
      "  --forward-events         forward every streamed event to the target (else CODEX_FORWARD_EVENTS)\n" +
      "  --help                   print this help",
  );
}

const { help, opts } = parseCliArgs(process.argv);
if (help) {
  usage();
  process.exit(0);
}

const SANDBOX_MODES: readonly CodexSandboxMode[] = [
  "read-only",
  "workspace-write",
  "danger-full-access",
];
const APPROVAL_MODES: readonly CodexApprovalMode[] = [
  "never",
  "on-request",
  "on-failure",
  "untrusted",
];

await runWorkerApp(async () => {
  const bus = new HTTPWorkerClient(busConnFromArgs(opts));
  const env = process.env;

  const sandbox = String(opts["sandbox"] ?? env.CODEX_SANDBOX_MODE ?? "").trim();
  if (sandbox && !SANDBOX_MODES.includes(sandbox as CodexSandboxMode)) {
    throw new Error(`invalid sandbox mode "${sandbox}"; expected ${SANDBOX_MODES.join(" | ")}`);
  }
  const approval = String(opts["approval"] ?? env.CODEX_APPROVAL_POLICY ?? "").trim();
  if (approval && !APPROVAL_MODES.includes(approval as CodexApprovalMode)) {
    throw new Error(`invalid approval policy "${approval}"; expected ${APPROVAL_MODES.join(" | ")}`);
  }

  const skipRaw = String(opts["skip-git-check"] ?? env.CODEX_SKIP_GIT_CHECK ?? "").trim();
  const skipGitCheck = skipRaw === "1" || skipRaw.toLowerCase() === "true";
  const forwardRaw = String(
    opts["forward-events"] ? "1" : (env.CODEX_FORWARD_EVENTS ?? ""),
  ).toLowerCase();
  const forwardEvents = forwardRaw === "1" || forwardRaw === "true";
  const resultTarget = String(
    opts["result-target"] ?? env.CODEX_RESULT_TARGET ?? "",
  ).trim();
  const additionalDirs = String(opts["additional-dirs"] ?? env.CODEX_ADDITIONAL_DIRS ?? "")
    .split(",")
    .map((d) => d.trim())
    .filter(Boolean);

  const backend: CodexBackendOptions = {
    ...(opts["cwd"] !== undefined || env.CODEX_WORKING_DIR
      ? { workingDirectory: String(opts["cwd"] ?? env.CODEX_WORKING_DIR) }
      : {}),
    ...(opts["model"] !== undefined || env.CODEX_MODEL
      ? { model: String(opts["model"] ?? env.CODEX_MODEL) }
      : {}),
    ...(sandbox ? { sandboxMode: sandbox as CodexSandboxMode } : {}),
    ...(approval ? { approvalPolicy: approval as CodexApprovalMode } : {}),
    ...(skipGitCheck ? { skipGitRepoCheck: true } : {}),
    ...(additionalDirs.length > 0 ? { additionalDirectories: additionalDirs } : {}),
    ...(opts["reasoning-effort"] !== undefined || env.CODEX_REASONING_EFFORT
      ? { modelReasoningEffort: String(opts["reasoning-effort"] ?? env.CODEX_REASONING_EFFORT) }
      : {}),
    ...(opts["codex-path"] !== undefined || env.CODEX_PATH
      ? { codexPathOverride: String(opts["codex-path"] ?? env.CODEX_PATH) }
      : {}),
    ...(opts["api-key"] !== undefined || env.CODEX_API_KEY
      ? { apiKey: String(opts["api-key"] ?? env.CODEX_API_KEY) }
      : {}),
    ...(opts["codex-base-url"] !== undefined || env.CODEX_BASE_URL
      ? { baseUrl: String(opts["codex-base-url"] ?? env.CODEX_BASE_URL) }
      : {}),
    ...(resultTarget ? { resultTarget } : {}),
    ...(forwardEvents ? { forwardEvents: true } : {}),
  };

  const worker = new CodexWorker({ ...backend, bus });

  console.error(
    `[codex] ${bus.id} connecting to ${busConnFromArgs(opts).baseURL} ` +
      `(serves codex.session.new, codex.session.resume, codex.prompt, codex.status, codex.abort; ` +
      `publishes codex.event)`,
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
