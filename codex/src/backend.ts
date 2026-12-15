/**
 * The Codex backend — the capability half of the codex worker.
 *
 * A `BaseWorker` (`@niq.run/worker-sdk`) faces the bus; this backend is the
 * Codex side it holds. Here the capability is "drive a local Codex coding
 * agent", so this file holds everything about Codex and nothing about niq: the
 * thread, the turn queue, the abort controller, and the event fan-out.
 *
 * It is built on `@openai/codex-sdk` (the TypeScript SDK that wraps the Codex
 * CLI). The SDK's model is small:
 *
 *   new Codex(options)                 the client
 *   codex.startThread(threadOptions)   a new conversation
 *   codex.resumeThread(id, options)    an existing one (persisted by Codex)
 *   thread.runStreamed(input, opts)    one turn, as an async event stream
 *
 * The backend keeps ONE active thread per worker instance. That is deliberate:
 * a niq worker identity is a session, and concurrent tasks are better served by
 * concurrent workers than by a multiplexer with its own bookkeeping. The Codex
 * thread id is returned on every reply, so a caller can resume the same thread
 * from another worker later.
 */
import { Codex } from "@openai/codex-sdk";
import {
  createEvent,
  parseToolCall,
  s,
  type BusHandle,
  type Event,
  type ToolCall,
  type ToolHost,
} from "@niq.run/worker-sdk";

/** Namespace for this worker's event types. */
export const NS = "codex";

/** Create a new Codex thread. */
export const CODEX_SESSION_NEW = "codex.session.new";
/** Resume an existing Codex thread by id. */
export const CODEX_SESSION_RESUME = "codex.session.resume";
/** Run one prompt turn on the active thread. */
export const CODEX_PROMPT = "codex.prompt";
/** Read the backend's current session state. */
export const CODEX_STATUS = "codex.status";
/** Abort the turn currently running. */
export const CODEX_ABORT = "codex.abort";
/** Broadcast: a summarized Codex turn event. */
export const CODEX_EVENT = "codex.event";
/** Directed result of a turn: to the target worker, the caller by default. */
export const CODEX_RESULT = "codex.result";

/** Sandbox policy accepted by the Codex CLI. */
export type CodexSandboxMode = "read-only" | "workspace-write" | "danger-full-access";
/** When Codex may ask a human for approval. */
export type CodexApprovalMode = "never" | "on-request" | "on-failure" | "untrusted";

/** Thread options this worker forwards (a structural subset of the SDK's). */
export interface CodexThreadOptionsLike {
  model?: string;
  sandboxMode?: CodexSandboxMode;
  workingDirectory?: string;
  skipGitRepoCheck?: boolean;
  modelReasoningEffort?: string;
  approvalPolicy?: CodexApprovalMode;
  additionalDirectories?: string[];
}

/** A Codex stream event, kept loose: the SDK's union grows over time. */
export interface CodexEventLike {
  type: string;
  [key: string]: unknown;
}

/** The events one turn produced, as an async iterable. */
export interface CodexStreamLike {
  events: AsyncIterable<CodexEventLike>;
}

/** The slice of the SDK's `Thread` this backend uses. */
export interface CodexThreadLike {
  readonly id: string | null;
  runStreamed(input: string, turnOptions?: { signal?: AbortSignal }): Promise<CodexStreamLike>;
}

/** The slice of the SDK's `Codex` client this backend uses. */
export interface CodexClientLike {
  startThread(options?: CodexThreadOptionsLike): CodexThreadLike;
  resumeThread(id: string, options?: CodexThreadOptionsLike): CodexThreadLike;
}

/** Where diagnostics go. */
export interface CodexLogger {
  info(message: string, ...args: unknown[]): void;
  warn(message: string, ...args: unknown[]): void;
  error(message: string, ...args: unknown[]): void;
}

/** Default logger: everything to stderr, because stdout is the data channel. */
export const DEFAULT_CODEX_LOGGER: CodexLogger = {
  info: (message, ...args) => console.error(message, ...args),
  warn: (message, ...args) => console.error(message, ...args),
  error: (message, ...args) => console.error(message, ...args),
};

/** Constructor options: Codex side plus injectable client for tests. */
export interface CodexBackendOptions {
  /** Working directory for Codex turns. Defaults to the process cwd. */
  workingDirectory?: string;
  /** Model id, e.g. `gpt-5-codex`. Empty means the CLI's default. */
  model?: string;
  /** Sandbox policy for turns. */
  sandboxMode?: CodexSandboxMode;
  /** Approval policy for turns. */
  approvalPolicy?: CodexApprovalMode;
  /** Allow running outside a git repository. */
  skipGitRepoCheck?: boolean;
  /** Extra directories Codex may read/write. */
  additionalDirectories?: string[];
  /** Reasoning effort forwarded to the CLI. */
  modelReasoningEffort?: string;
  /** Path to the `codex` executable, when not the one the SDK ships with. */
  codexPathOverride?: string;
  /** API key forwarded to the Codex CLI. */
  apiKey?: string;
  /** Base URL of an OpenAI-compatible endpoint. */
  baseUrl?: string;
  /** Environment for the Codex child process. When set, it is not inherited. */
  env?: Record<string, string>;
  /** Use an already-built client (tests, embedding). Wins over `createClient`. */
  client?: CodexClientLike;
  /** Build the client lazily on first use. */
  createClient?: (opts: CodexBackendOptions) => CodexClientLike;
  /**
   * Worker id that receives turn results as directed `codex.result` events.
   * Empty means the result goes to the caller of `codex.prompt`, which may
   * override it with `target`.
   */
  resultTarget?: string;
  /**
   * Also forward every streamed turn event to `resultTarget` as a directed
   * `codex.event` (default false: only the final result is forwarded).
   */
  forwardEvents?: boolean;
  /** Diagnostics sink. Defaults to stderr. */
  logger?: CodexLogger;
}

interface Session {
  thread: CodexThreadLike;
  /** Thread options this session was created/resumed with. */
  options: CodexThreadOptionsLike;
  /** Codex thread id. Null until the first turn emits `thread.started`. */
  threadId: string | null;
  turns: number;
}

/**
 * The Codex ⇄ niq bridge, as a backend.
 *
 * Serves:
 *   codex.session.new     start a thread
 *   codex.session.resume  resume one by id
 *   codex.prompt          run a turn (blocking by default)
 *   codex.status          current session state
 *   codex.abort           abort the running turn
 *
 * Publishes `codex.event` for every summarized turn event.
 */
export class CodexBackend {
  private readonly options: CodexBackendOptions;
  private readonly logger: CodexLogger;
  private readonly threadOptions: CodexThreadOptionsLike;
  private readonly resultTarget: string;
  private readonly forwardEvents: boolean;

  private clientInstance?: CodexClientLike;
  private session?: Session;

  /** Serializes turns: one Codex turn per thread at a time. */
  private queue: Promise<unknown> = Promise.resolve();
  private active = false;
  private queued = 0;
  /**
   * Abort handles of turns that were accepted but have not finished, oldest
   * first. The oldest is the running turn (or the next one to run), which is
   * what `codex.abort` targets.
   */
  private readonly turnControllers: AbortController[] = [];

  private h?: BusHandle;
  private readonly work = new Set<Promise<void>>();

  constructor(opts: CodexBackendOptions = {}) {
    this.options = opts;
    this.logger = opts.logger ?? DEFAULT_CODEX_LOGGER;
    this.resultTarget = opts.resultTarget?.trim() ?? "";
    this.forwardEvents = opts.forwardEvents ?? false;
    this.threadOptions = {
      ...(opts.workingDirectory ? { workingDirectory: opts.workingDirectory } : {}),
      ...(opts.model ? { model: opts.model } : {}),
      ...(opts.sandboxMode ? { sandboxMode: opts.sandboxMode } : {}),
      ...(opts.approvalPolicy ? { approvalPolicy: opts.approvalPolicy } : {}),
      ...(opts.skipGitRepoCheck !== undefined
        ? { skipGitRepoCheck: opts.skipGitRepoCheck }
        : {}),
      ...(opts.additionalDirectories?.length
        ? { additionalDirectories: [...opts.additionalDirectories] }
        : {}),
      ...(opts.modelReasoningEffort
        ? { modelReasoningEffort: opts.modelReasoningEffort }
        : {}),
    };
  }

  // ── Backend: injection ──

  setHandler(h: BusHandle): void {
    this.h = h;
  }

  // ── Runnable: lifetime ──

  /** Nothing to connect: the Codex thread is created lazily on first use. */
  async start(): Promise<void> {
    this.logger.info(
      `[${NS}] backend ready (cwd=${this.threadOptions.workingDirectory ?? process.cwd()} model=${this.threadOptions.model ?? "cli-default"})`,
    );
  }

  /** Abort the running turn, wait for the queue, and drop the session. */
  async stop(): Promise<void> {
    for (const controller of this.turnControllers) controller.abort();
    await this.queue.catch(() => {});
    while (this.work.size > 0) {
      await Promise.allSettled([...this.work]);
    }
    this.session = undefined;
  }

  // ── Tools ──

  /** Attach this backend's capabilities to the worker that serves them. */
  registerTools(host: ToolHost): void {
    host.registerReadme(
      "Read this worker's usage guide: the Codex coding-agent bridge, its session tools and its event stream.",
      () => this.renderReadme(),
    );

    host.register(
      {
        event: CODEX_SESSION_NEW,
        description:
          "Start a new Codex thread (conversation). Replaces the current session; the thread id is assigned once the first prompt starts a turn.",
        parameters: s.object({
          cwd: s.optional(s.string("Working directory for this thread")),
          model: s.optional(s.string("Model id for this thread")),
          sandbox_mode: s.optional(
            s.enumOf(
              ["read-only", "workspace-write", "danger-full-access"],
              "Sandbox policy for this thread",
            ),
          ),
          approval_policy: s.optional(
            s.enumOf(
              ["never", "on-request", "on-failure", "untrusted"],
              "When Codex may ask for approval",
            ),
          ),
          skip_git_check: s.optional(
            s.boolean("Allow Codex to run outside a git repository"),
          ),
          additional_directories: s.optional(
            s.array(s.string(), "Extra directories Codex may touch"),
          ),
        }),
        response: s.object({
          thread_id: s.string("Codex thread id; empty until the first turn starts"),
          has_session: s.boolean("Whether a thread is now active"),
          working_directory: s.string("Effective working directory"),
          model: s.string("Effective model, empty for the CLI default"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleNewSession(call, host, evt)),
    );

    host.register(
      {
        event: CODEX_SESSION_RESUME,
        description:
          "Resume an existing Codex thread by id (threads are persisted by Codex under ~/.codex/sessions). Replaces the current session.",
        parameters: s.object({
          thread_id: s.string("Codex thread id to resume"),
          cwd: s.optional(s.string("Working directory for this thread")),
          model: s.optional(s.string("Model id for this thread")),
          sandbox_mode: s.optional(
            s.enumOf(
              ["read-only", "workspace-write", "danger-full-access"],
              "Sandbox policy for this thread",
            ),
          ),
          approval_policy: s.optional(
            s.enumOf(
              ["never", "on-request", "on-failure", "untrusted"],
              "When Codex may ask for approval",
            ),
          ),
          skip_git_check: s.optional(
            s.boolean("Allow Codex to run outside a git repository"),
          ),
          additional_directories: s.optional(
            s.array(s.string(), "Extra directories Codex may touch"),
          ),
        }),
        response: s.object({
          thread_id: s.string("The resumed Codex thread id"),
          has_session: s.boolean("Whether a thread is now active"),
          working_directory: s.string("Effective working directory"),
          model: s.string("Effective model, empty for the CLI default"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleResume(call, host, evt)),
    );

    host.register(
      {
        event: CODEX_PROMPT,
        description:
          "Send a prompt to the active Codex thread and run one turn. Creates a thread if none exists. Replies immediately once the prompt is accepted; the outcome is delivered as a codex.result event (directed to the target worker: the target param, the configured target, else the caller).",
        parameters: s.object({
          text: s.string("The prompt / user message"),
          target: s.optional(
            s.string(
              "Worker id that receives the turn result as a directed codex.result event (overrides the configured target)",
            ),
          ),
          forward_events: s.optional(
            s.boolean(
              "Forward every streamed turn event to the target as codex.event (default: the worker's setting)",
            ),
          ),
        }),
        response: s.object({
          accepted: s.boolean("Whether the prompt entered the thread queue"),
          thread_id: s.string("Codex thread id (empty until the first turn starts)"),
          result_event: s.string("Event type that carries the outcome (codex.result)"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handlePrompt(call, host, evt)),
    );

    host.register(
      {
        event: CODEX_STATUS,
        description: "Return the active Codex session and turn state.",
        parameters: s.object({}),
        response: s.object({
          has_session: s.boolean("Whether a thread exists"),
          thread_id: s.string("Codex thread id, empty when not assigned yet"),
          turns: s.integer("Turns completed on this thread"),
          busy: s.boolean("Whether a turn is running right now"),
          queued: s.integer("Prompts waiting behind the running turn"),
          working_directory: s.string("Effective working directory"),
          model: s.string("Effective model, empty for the CLI default"),
          result_target: s.string("Worker id receiving turn results, empty when unset"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleStatus(call, host)),
    );

    host.register(
      {
        event: CODEX_ABORT,
        description: "Abort the Codex turn currently running.",
        parameters: s.object({}),
        response: s.object({
          aborted: s.boolean("Whether a running turn was asked to abort"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleAbort(call, host)),
    );
  }

  // ── Handlers ──

  private async handleNewSession(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    if (this.active || this.queued > 0) {
      throw new Error("a turn is running; wait for it or abort it before starting a new session");
    }
    const options = this.threadOptionsFrom(evt.payload);
    const thread = this.client().startThread(options);
    this.session = {
      thread,
      options,
      threadId: thread.id,
      turns: 0,
    };
    if (call.callID) {
      await host.replyCompleted(call.callerID, call.callID, this.sessionInfo(), call.traceID);
    }
  }

  private async handleResume(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    const threadId = argStr(evt.payload, "thread_id");
    if (!threadId) throw new Error("thread_id is required");
    if (this.active || this.queued > 0) {
      throw new Error("a turn is running; wait for it or abort it before resuming a session");
    }
    const options = this.threadOptionsFrom(evt.payload);
    const thread = this.client().resumeThread(threadId, options);
    this.session = {
      thread,
      options,
      threadId: thread.id ?? threadId,
      turns: 0,
    };
    if (call.callID) {
      await host.replyCompleted(call.callerID, call.callID, this.sessionInfo(), call.traceID);
    }
  }

  private async handlePrompt(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    const text = argStr(evt.payload, "text").trim();
    if (!text) {
      if (call.callID) {
        await host.replyFailed(call.callerID, call.callID, "text is required", call.traceID);
      }
      return;
    }
    const target = argStr(evt.payload, "target") || this.resultTarget || call.callerID;
    const forwardEvents =
      typeof evt.payload["forward_events"] === "boolean"
        ? evt.payload["forward_events"]
        : this.forwardEvents;
    const session = this.ensureSession();
    const requestID = call.callID;
    const traceID = call.traceID;
    const turn = this.enqueueTurn((signal) =>
      this.runTurn(session, text, signal, { target, forwardEvents }),
    );

    // The prompt is always asynchronous: accept it now, deliver the outcome as
    // a codex.result event (directed to the target worker: the target param, the configured target, else the caller).
    if (call.callID) {
      await host.replyCompleted(
        call.callerID,
        call.callID,
        {
          accepted: true,
          thread_id: session.threadId ?? "",
          result_event: CODEX_RESULT,
        },
        call.traceID,
      );
    }
    this.track(
      turn.then(
        (result) =>
          this.deliverResult(target, {
            ok: true,
            request_id: requestID,
            trace_id: traceID,
            ...result,
          }),
        (err: unknown) =>
          this.deliverResult(target, {
            ok: false,
            request_id: requestID,
            trace_id: traceID,
            thread_id: session.threadId ?? "",
            error: errorMessage(err),
          }),
      ),
    );
  }

  private async handleStatus(call: ToolCall, host: ToolHost): Promise<void> {
    if (!call.callID) return;
    const options = this.session?.options ?? this.threadOptions;
    await host.replyCompleted(call.callerID, call.callID, {
      has_session: Boolean(this.session),
      thread_id: this.session?.threadId ?? "",
      turns: this.session?.turns ?? 0,
      busy: this.active,
      queued: this.queued,
      working_directory: options.workingDirectory ?? process.cwd(),
      model: options.model ?? "",
      result_target: this.resultTarget,
    }, call.traceID);
  }

  private async handleAbort(call: ToolCall, host: ToolHost): Promise<void> {
    // Oldest first: that is the running turn, or the next one to run if this
    // arrived while it was still queued.
    const controller = this.turnControllers[0];
    controller?.abort();
    if (call.callID) {
      await host.replyCompleted(
        call.callerID,
        call.callID,
        { aborted: Boolean(controller) },
        call.traceID,
      );
    }
  }

  // ── Turn execution ──

  private ensureSession(): Session {
    if (!this.session) {
      const thread = this.client().startThread(this.threadOptions);
      this.session = {
        thread,
        options: this.threadOptions,
        threadId: thread.id,
        turns: 0,
      };
    }
    return this.session;
  }

  /**
   * Run one turn, streaming its events to `codex.event` and collecting the
   * result. `finalResponse` is the last completed agent message, matching the
   * SDK's own `Thread.run` semantics.
   */
  private async runTurn(
    session: Session,
    text: string,
    signal: AbortSignal,
    forward: { target: string; forwardEvents: boolean },
  ): Promise<Record<string, unknown>> {
    if (signal.aborted) throw new Error("turn aborted before it started");
    this.active = true;
    const items: Record<string, unknown>[] = [];
    let finalResponse = "";
    let usage: Record<string, unknown> | null = null;

    try {
      const stream = await session.thread.runStreamed(text, { signal });
      for await (const evt of stream.events) {
        if (evt.type === "thread.started" && typeof evt["thread_id"] === "string") {
          session.threadId = evt["thread_id"];
        }
        if (evt.type === "item.completed") {
          const item = asRecord(evt["item"]);
          items.push(summarizeItem(item));
          if (item["type"] === "agent_message" && typeof item["text"] === "string") {
            finalResponse = item["text"];
          }
        }
        if (evt.type === "turn.completed") {
          usage = asRecord(evt["usage"]);
        }
        if (evt.type === "turn.failed") {
          throw new Error(String(asRecord(evt["error"])["message"] ?? "Codex turn failed"));
        }
        if (evt.type === "error") {
          throw new Error(String(evt["message"] ?? "Codex stream error"));
        }
        const summary = summarizeEvent(evt);
        await this.broadcast(CODEX_EVENT, summary);
        if (forward.forwardEvents && forward.target) {
          await this.sendTo(forward.target, CODEX_EVENT, summary);
        }
      }
    } finally {
      this.active = false;
      session.turns += 1;
      session.threadId = session.thread.id ?? session.threadId;
    }

    return {
      thread_id: session.threadId ?? "",
      final_response: finalResponse,
      items,
      ...(usage ? { usage } : {}),
    };
  }

  /**
   * Enqueue one turn with its own abort handle, so `codex.abort` can target a
   * turn that is still waiting behind another one.
   */
  private enqueueTurn<T>(task: (signal: AbortSignal) => Promise<T>): Promise<T> {
    const controller = new AbortController();
    this.turnControllers.push(controller);
    return this.enqueue(async () => {
      try {
        return await task(controller.signal);
      } finally {
        const i = this.turnControllers.indexOf(controller);
        if (i >= 0) this.turnControllers.splice(i, 1);
      }
    });
  }

  /**
   * Serialize turns. Codex threads are stateful: two turns must not overlap or
   * the transcript interleaves. A queued caller waits for its own turn.
   */
  private enqueue<T>(task: () => Promise<T>): Promise<T> {
    this.queued += 1;
    const run = this.queue.then(task, task);
    this.queue = run.then(
      () => undefined,
      () => undefined,
    );
    return run.finally(() => {
      this.queued -= 1;
    });
  }

  // ── Internals ──

  private client(): CodexClientLike {
    if (!this.clientInstance) {
      this.clientInstance =
        this.options.client ??
        this.options.createClient?.(this.options) ??
        createDefaultClient(this.options);
    }
    return this.clientInstance;
  }

  private threadOptionsFrom(payload: Record<string, unknown>): CodexThreadOptionsLike {
    const merged: CodexThreadOptionsLike = { ...this.threadOptions };
    const cwd = argStr(payload, "cwd");
    if (cwd) merged.workingDirectory = cwd;
    const model = argStr(payload, "model");
    if (model) merged.model = model;
    const sandbox = argStr(payload, "sandbox_mode");
    if (isSandboxMode(sandbox)) merged.sandboxMode = sandbox;
    const approval = argStr(payload, "approval_policy");
    if (isApprovalMode(approval)) merged.approvalPolicy = approval;
    if (typeof payload["skip_git_check"] === "boolean") {
      merged.skipGitRepoCheck = payload["skip_git_check"];
    }
    const dirs = argList(payload["additional_directories"]);
    if (dirs.length > 0) merged.additionalDirectories = dirs;
    return merged;
  }

  private sessionInfo(): Record<string, unknown> {
    const options = this.session?.options ?? this.threadOptions;
    return {
      thread_id: this.session?.threadId ?? "",
      has_session: Boolean(this.session),
      working_directory: options.workingDirectory ?? process.cwd(),
      model: options.model ?? "",
    };
  }

  /**
   * Wrap a handler: parse the envelope, catch failures, and always answer a
   * request (a throwing handler would leave the caller waiting forever).
   */
  private serve(
    host: ToolHost,
    evt: Event,
    fn: (call: ToolCall) => Promise<void>,
  ): void {
    this.track(
      (async () => {
        const call = parseToolCall(evt);
        try {
          await fn(call);
        } catch (err) {
          this.logger.error(`[${NS}] ${evt.type} failed:`, err);
          if (call.callID) {
            await host
              .replyFailed(call.callerID, call.callID, errorMessage(err), call.traceID)
              .catch(() => {});
          }
        }
      })(),
    );
  }

  private track(promise: Promise<void>): void {
    const wrapped = promise.catch((err: unknown) => {
      this.logger.error(`[${NS}] background task failed:`, err);
    });
    this.work.add(wrapped);
    void wrapped.finally(() => this.work.delete(wrapped));
  }

  private async broadcast(type: string, payload: Record<string, unknown>): Promise<void> {
    const h = this.h;
    if (!h) return;
    try {
      await h.broadcast(createEvent(type, payload));
    } catch (err) {
      this.logger.warn(`[${NS}] broadcast ${type} failed:`, err);
    }
  }

  /** Send one event to a specific worker (directed). */
  private async sendTo(
    target: string,
    type: string,
    payload: Record<string, unknown>,
  ): Promise<void> {
    const h = this.h;
    if (!h || !target) return;
    try {
      await h.send(createEvent(type, payload), target);
    } catch (err) {
      this.logger.warn(`[${NS}] send ${type} to ${target} failed:`, err);
    }
  }

  /** Deliver a turn result, always directed: results are never broadcast. */
  private async deliverResult(
    target: string,
    payload: Record<string, unknown>,
  ): Promise<void> {
    if (!target) {
      this.logger.warn(`[${NS}] no result target (caller unknown); dropping result`);
      return;
    }
    await this.sendTo(target, CODEX_RESULT, payload);
  }

  private renderReadme(): string {
    const session = this.session;
    return [
      `# codex — a Codex coding-agent worker`,
      ``,
      `Identity: \`${this.h?.id ?? "?"}\` (type \`${NS}\`)`,
      `Working directory: \`${this.threadOptions.workingDirectory ?? process.cwd()}\``,
      `Model: \`${this.threadOptions.model ?? "CLI default"}\``,
      `Result target: \`${this.resultTarget || "(none — results go to the caller)"}\``,
      `Session: ${session ? `thread \`${session.threadId ?? "(id pending)"}\`, ${session.turns} turn(s)` : "none yet"}`,
      ``,
      `Tools:`,
      `  \`${CODEX_SESSION_NEW}\`     start a thread (optional cwd/model/sandbox/approval)`,
      `  \`${CODEX_SESSION_RESUME}\`  resume a persisted thread by thread_id`,
      `  \`${CODEX_PROMPT}\`          send a prompt; replies as soon as it is accepted`,
      `                          (the outcome arrives as \`${CODEX_RESULT}\`; per call: target=… overrides`,
      `                          the result target, forward_events=true forwards every event)`,
      `  \`${CODEX_STATUS}\`          session and turn state`,
      `  \`${CODEX_ABORT}\`           abort the running turn`,
      ``,
      `Every turn also broadcasts summarized events as \`${CODEX_EVENT}\``,
      `(thread.started, item.completed, turn.completed, turn.failed, error).`,
      `The final result is sent as a directed \`${CODEX_RESULT}\` event to the target`,
      `worker (the caller by default): {ok, request_id, thread_id, final_response, items, usage?, error?}.`,
      ``,
      `Try: \`${CODEX_PROMPT}\` with \`{"text":"list the files here"}\`,`,
      `then resume the reported thread id later with \`${CODEX_SESSION_RESUME}\`.`,
    ].join("\n");
  }
}

// ── Default client ──

/** Build the real SDK client, forwarding only configured options. */
function createDefaultClient(opts: CodexBackendOptions): CodexClientLike {
  return new Codex({
    ...(opts.codexPathOverride ? { codexPathOverride: opts.codexPathOverride } : {}),
    ...(opts.apiKey ? { apiKey: opts.apiKey } : {}),
    ...(opts.baseUrl ? { baseUrl: opts.baseUrl } : {}),
    ...(opts.env ? { env: opts.env } : {}),
  });
}

// ── Small helpers ──

function argStr(args: Record<string, unknown>, key: string): string {
  const v = args[key];
  return typeof v === "string" ? v.trim() : "";
}

function argList(v: unknown): string[] {
  if (typeof v === "string") {
    return v
      .split(",")
      .map((x) => x.trim())
      .filter(Boolean);
  }
  if (Array.isArray(v)) {
    return v.filter((x): x is string => typeof x === "string" && x.trim() !== "");
  }
  return [];
}

function asRecord(v: unknown): Record<string, unknown> {
  return v && typeof v === "object" && !Array.isArray(v)
    ? (v as Record<string, unknown>)
    : {};
}

function isSandboxMode(v: string): v is CodexSandboxMode {
  return v === "read-only" || v === "workspace-write" || v === "danger-full-access";
}

function isApprovalMode(v: string): v is CodexApprovalMode {
  return v === "never" || v === "on-request" || v === "on-failure" || v === "untrusted";
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

function truncate(text: string, max: number): string {
  return text.length <= max ? text : `${text.slice(0, max)}… (${text.length - max} chars truncated)`;
}

/** Bound for tool arguments forwarded on the event stream. */
const TOOL_ARGS_MAX = 4000;
/** Bound for a tool's result or error forwarded on the event stream. */
const TOOL_RESULT_MAX = 4000;

/** Render a value for the event stream and bound it. */
function truncateJson(value: unknown, max: number): string {
  if (value === undefined || value === null) return "";
  let text: string;
  if (typeof value === "string") {
    text = value;
  } else {
    try {
      text = JSON.stringify(value) ?? String(value);
    } catch {
      text = String(value);
    }
  }
  return truncate(text, max);
}

/** Compact a raw Codex event to a bus-safe payload. */
function summarizeEvent(evt: CodexEventLike): Record<string, unknown> {
  const out: Record<string, unknown> = { type: evt.type };
  if (evt.type === "thread.started") out["thread_id"] = evt["thread_id"];
  if (evt.type === "turn.completed") out["usage"] = evt["usage"];
  if (evt.type === "turn.failed") {
    out["error"] = String(asRecord(evt["error"])["message"] ?? "turn failed");
  }
  if (evt.type === "error") out["message"] = evt["message"];
  if (evt.type.startsWith("item.")) out["item"] = summarizeItem(asRecord(evt["item"]));
  return out;
}

/** Keep the useful fields of a thread item and bound the free text. */
function summarizeItem(item: Record<string, unknown>): Record<string, unknown> {
  const type = String(item["type"] ?? "unknown");
  const out: Record<string, unknown> = { id: item["id"], type };
  switch (type) {
    case "agent_message":
      out["text"] = truncate(String(item["text"] ?? ""), 8000);
      break;
    case "reasoning":
      out["text"] = truncate(String(item["text"] ?? ""), 4000);
      break;
    case "command_execution":
      out["command"] = item["command"];
      out["status"] = item["status"];
      out["exit_code"] = item["exit_code"];
      out["output"] = truncate(String(item["aggregated_output"] ?? ""), 2000);
      break;
    case "file_change":
      out["changes"] = item["changes"];
      out["status"] = item["status"];
      break;
    case "mcp_tool_call":
      out["server"] = item["server"];
      out["tool"] = item["tool"];
      out["status"] = item["status"];
      out["arguments"] = truncateJson(item["arguments"], TOOL_ARGS_MAX);
      if (item["result"] !== undefined) {
        out["result"] = truncateJson(item["result"], TOOL_RESULT_MAX);
      }
      if (item["error"] !== undefined) {
        out["error"] = truncateJson(item["error"], TOOL_RESULT_MAX);
      }
      break;
    case "tool_call":
      out["tool"] = item["tool"];
      break;
    case "collab_tool_call":
      out["tool"] = item["tool"];
      out["status"] = item["status"];
      out["prompt"] = truncateJson(item["prompt"], TOOL_ARGS_MAX);
      break;
    case "function_call_output":
      out["name"] = item["name"];
      break;
    case "web_search":
      out["query"] = item["query"];
      break;
    case "todo_list":
      out["items"] = item["items"];
      break;
    case "error":
      out["message"] = item["message"];
      break;
    default:
      break;
  }
  return out;
}
