/**
 * The Pi backend — the capability half of the pi worker.
 *
 * A `BaseWorker` (`@niq.run/worker-sdk`) faces the bus; this backend is the Pi
 * side it holds. Here the capability is "drive a local Pi coding agent", so
 * this file holds everything about Pi and nothing about niq: the embedded
 * session, the turn queue, the abort handles and the event fan-out.
 *
 * It embeds Pi through its in-process SDK
 * (`@earendil-works/pi-coding-agent`):
 *
 *   createAgentSession(options)   -> { session, modelFallbackMessage? }
 *   session.prompt(text)          one turn; resolves when the run finishes
 *   session.steer / followUp      queue input into a running turn
 *   session.abort()               stop the active run
 *   session.subscribe(fn)         stream events (messages, tools, compaction…)
 *   session.dispose()             release the session
 *
 * The backend keeps ONE active Pi session per worker instance, mirroring the
 * codex worker: a niq worker identity is a session. `pi.session.new` and
 * `pi.session.resume` replace it; the session id / file are returned on every
 * reply so a caller can carry the conversation elsewhere.
 */
import {
  createAgentSession,
  ModelRuntime,
  SessionManager,
} from "@earendil-works/pi-coding-agent";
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
export const NS = "pi";

/** Start a new Pi session. */
export const PI_SESSION_NEW = "pi.session.new";
/** Resume a persisted Pi session (by file path, or the most recent one). */
export const PI_SESSION_RESUME = "pi.session.resume";
/** Run one prompt turn on the active session. */
export const PI_PROMPT = "pi.prompt";
/** Queue a steering message into the running turn. */
export const PI_STEER = "pi.steer";
/** Queue a follow-up message for after the running turn. */
export const PI_FOLLOW_UP = "pi.follow-up";
/** Abort the turn currently running. */
export const PI_ABORT = "pi.abort";
/** List the models this worker can switch to. */
export const PI_MODEL_LIST = "pi.model.list";
/** Switch the active session to another model. */
export const PI_MODEL_SET = "pi.model.set";
/** Read the backend's current session state. */
export const PI_STATUS = "pi.status";
/** Broadcast: a summarized Pi session event. */
export const PI_EVENT = "pi.event";
/** Directed result of a turn: to the target worker, the caller by default. */
export const PI_RESULT = "pi.result";

/** Thinking levels accepted by Pi. */
export type PiThinkingLevel = "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max";

/** A Pi session event, kept loose: the SDK's union grows over time. */
export interface PiEventLike {
  type: string;
  [key: string]: unknown;
}

/**
 * The slice of Pi's `AgentSession` this backend uses. Keeping it structural is
 * what lets tests drive the backend with a fake session instead of a model.
 */
export interface PiSessionLike {
  readonly sessionId: string;
  readonly sessionFile: string | undefined;
  readonly isStreaming: boolean;
  readonly messages: readonly unknown[];
  readonly model: { provider: string; id: string } | undefined;
  readonly thinkingLevel: string;
  prompt(text: string, options?: { streamingBehavior?: "steer" | "followUp" }): Promise<void>;
  steer(text: string): Promise<"queued" | "handled">;
  followUp(text: string): Promise<"queued" | "handled">;
  /** Drop queued steering/follow-up messages (what abort should not leave behind). */
  clearQueue(): { steering: string[]; followUp: string[] };
  abort(): Promise<void>;
  /** Switch the model; the argument is a model descriptor from the catalog. */
  setModel(model: unknown): Promise<void>;
  subscribe(listener: (event: PiEventLike) => void): () => void;
  dispose(): void;
  getLastAssistantText(): string | undefined;
}

/** How a session is opened: defaults from the constructor, overrides per call. */
export interface PiSessionSpec {
  cwd?: string;
  agentDir?: string;
  provider?: string;
  model?: string;
  thinkingLevel?: PiThinkingLevel;
  tools?: string[];
  /** Persist the transcript on disk (default true). */
  persist?: boolean;
  /** Custom directory for session files. */
  sessionDir?: string;
  /** Open this exact session file. */
  resumePath?: string;
  /** Continue the most recent session in `cwd`. */
  continueRecent?: boolean;
}

/** What the session factory returns. */
export interface PiCreateResultLike {
  session: PiSessionLike;
  /** Set when Pi restored a session with a different model than requested. */
  modelFallbackMessage?: string;
}

/** Builds a Pi session. Injectable so tests never need a model or credentials. */
export type PiSessionFactory = (spec: PiSessionSpec) => Promise<PiCreateResultLike>;

/** One model a caller can switch to. */
export interface PiModelInfo {
  provider: string;
  id: string;
  name?: string;
  reasoning?: boolean;
  context_window?: number;
}

/**
 * Model discovery and resolution. Injectable so tests do not need Pi's
 * credential store; the default is backed by `ModelRuntime`.
 */
export interface PiModelCatalog {
  /** Models with usable credentials, optionally narrowed to one provider. */
  list(provider?: string): Promise<PiModelInfo[]>;
  /** The opaque descriptor `PiSessionLike.setModel` expects, or undefined. */
  resolve(provider: string, model: string): Promise<unknown>;
}

/** Where diagnostics go. */
export interface PiLogger {
  info(message: string, ...args: unknown[]): void;
  warn(message: string, ...args: unknown[]): void;
  error(message: string, ...args: unknown[]): void;
}

/** Default logger: everything to stderr, because stdout is the data channel. */
export const DEFAULT_PI_LOGGER: PiLogger = {
  info: (message, ...args) => console.error(message, ...args),
  warn: (message, ...args) => console.error(message, ...args),
  error: (message, ...args) => console.error(message, ...args),
};

/** Constructor options: Pi side plus injectable factory for tests. */
export interface PiBackendOptions {
  /** Working directory for the agent and its tools. Defaults to the process cwd. */
  cwd?: string;
  /** Pi's global config directory (default: ~/.pi/agent). */
  agentDir?: string;
  /** Provider id for the model, with `model`. */
  provider?: string;
  /** Model id, e.g. `claude-sonnet-4`. */
  model?: string;
  /** Thinking level for the session. */
  thinkingLevel?: PiThinkingLevel;
  /** Tool allowlist (e.g. ["read", "bash"]). Empty means Pi's defaults. */
  tools?: string[];
  /** Persist transcripts (default true). */
  persist?: boolean;
  /** Custom session directory. */
  sessionDir?: string;
  /** Broadcast text deltas as `pi.event` (default false: lifecycle events only). */
  streamText?: boolean;
  /** Use an already-built session factory (tests, embedding). */
  createSession?: PiSessionFactory;
  /** Override model discovery (tests, embedding). Defaults to `ModelRuntime`. */
  modelCatalog?: () => Promise<PiModelCatalog>;
  /**
   * Worker id that receives turn results as directed `pi.result` events.
   * Empty means the result goes to the caller of `pi.prompt`, which may
   * override it with `target`.
   */
  resultTarget?: string;
  /**
   * Also forward every session event to `resultTarget` as a directed
   * `pi.event` (default false: only the final result is forwarded).
   */
  forwardEvents?: boolean;
  /** Diagnostics sink. Defaults to stderr. */
  logger?: PiLogger;
}

/**
 * The Pi ⇄ niq bridge, as a backend.
 *
 * Serves:
 *   pi.session.new   start a session
 *   pi.session.resume open one by file, or the most recent
 *   pi.prompt        run a turn (blocking by default)
 *   pi.steer         steer the running turn
 *   pi.follow-up     queue after the running turn
 *   pi.abort         abort the running turn
 *   pi.model.list    list available models
 *   pi.model.set     switch model
 *   pi.status        current session state
 *
 * Publishes `pi.event` for lifecycle, tool and (optionally) text events.
 */
export class PiBackend {
  private readonly logger: PiLogger;
  private readonly streamText: boolean;
  private readonly createSession: PiSessionFactory;
  private readonly defaultSpec: PiSessionSpec;
  private readonly resultTarget: string;
  private readonly forwardEvents: boolean;
  private readonly modelCatalogFactory?: () => Promise<PiModelCatalog>;
  private catalogPromise?: Promise<PiModelCatalog>;

  private session?: PiSessionLike;
  private unsubscribe?: () => void;
  private spec: PiSessionSpec = {};
  private modelFallbackMessage = "";

  /** Serializes prompt turns: one prompt at a time per session. */
  private queue: Promise<unknown> = Promise.resolve();
  private active = false;
  private queued = 0;
  private readonly turnControllers: AbortController[] = [];
  private activeController?: AbortController;
  /** Forwarding policy of the turn currently running (set at turn start). */
  private forward?: { target: string; events: boolean };

  /** Broadcasts are chained so event order equals event order in the SDK. */
  private eventChain: Promise<void> = Promise.resolve();

  private h?: BusHandle;
  private readonly work = new Set<Promise<void>>();

  constructor(opts: PiBackendOptions = {}) {
    this.logger = opts.logger ?? DEFAULT_PI_LOGGER;
    this.streamText = opts.streamText ?? false;
    this.createSession = opts.createSession ?? createDefaultSession;
    this.resultTarget = opts.resultTarget?.trim() ?? "";
    this.forwardEvents = opts.forwardEvents ?? false;
    this.modelCatalogFactory = opts.modelCatalog;
    this.defaultSpec = {
      ...(opts.cwd ? { cwd: opts.cwd } : {}),
      ...(opts.agentDir ? { agentDir: opts.agentDir } : {}),
      ...(opts.provider ? { provider: opts.provider } : {}),
      ...(opts.model ? { model: opts.model } : {}),
      ...(opts.thinkingLevel ? { thinkingLevel: opts.thinkingLevel } : {}),
      ...(opts.tools?.length ? { tools: [...opts.tools] } : {}),
      ...(opts.persist !== undefined ? { persist: opts.persist } : {}),
      ...(opts.sessionDir ? { sessionDir: opts.sessionDir } : {}),
    };
    // Until a session is opened, status reports the configured defaults.
    this.spec = { ...this.defaultSpec };
  }

  // ── Backend: injection ──

  setHandler(h: BusHandle): void {
    this.h = h;
  }

  // ── Runnable: lifetime ──

  /** Nothing to connect: the Pi session is created lazily on first use. */
  async start(): Promise<void> {
    this.logger.info(
      `[${NS}] backend ready (cwd=${this.defaultSpec.cwd ?? process.cwd()} model=${modelLabelFromSpec(this.defaultSpec) || "pi-default"})`,
    );
  }

  /** Abort in-flight work, drain the queue, then dispose the session. */
  async stop(): Promise<void> {
    for (const controller of this.turnControllers) controller.abort();
    if (this.session) {
      try {
        await this.session.abort();
      } catch {
        // an already-idle session may reject; nothing to do
      }
      try {
        this.session.clearQueue();
      } catch {
        // nothing queued / already disposed
      }
    }
    await this.queue.catch(() => {});
    while (this.work.size > 0) {
      await Promise.allSettled([...this.work]);
    }
    await this.eventChain.catch(() => {});
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    this.session?.dispose();
    this.session = undefined;
  }

  // ── Tools ──

  /** Attach this backend's capabilities to the worker that serves them. */
  registerTools(host: ToolHost): void {
    host.registerReadme(
      "Read this worker's usage guide: the Pi coding-agent bridge, its session tools and its event stream.",
      () => this.renderReadme(),
    );

    host.register(
      {
        event: PI_SESSION_NEW,
        description:
          "Start a new Pi session. Replaces the current session; subsequent prompts run on it.",
        parameters: s.object({
          cwd: s.optional(s.string("Working directory for the agent and its tools")),
          provider: s.optional(s.string("Provider id for the model")),
          model: s.optional(s.string("Model id (requires provider)")),
          thinking_level: s.optional(
            s.enumOf(
              ["off", "minimal", "low", "medium", "high", "xhigh", "max"],
              "Thinking level",
            ),
          ),
          tools: s.optional(s.array(s.string(), "Tool allowlist, e.g. read, bash, edit")),
          persist: s.optional(s.boolean("Persist the transcript on disk (default true)")),
        }),
        response: sessionSchema(),
      },
      (evt) => this.serve(host, evt, (call) => this.handleNewSession(call, host, evt)),
    );

    host.register(
      {
        event: PI_SESSION_RESUME,
        description:
          "Resume a persisted Pi session: open a specific session file, or continue the most recent one in cwd. Replaces the current session.",
        parameters: s.object({
          path: s.optional(s.string("Session file to open")),
          cwd: s.optional(s.string("Working directory for the agent and its tools")),
          continue_recent: s.optional(
            s.boolean("Continue the most recent session in cwd when no path is given"),
          ),
        }),
        response: sessionSchema(),
      },
      (evt) => this.serve(host, evt, (call) => this.handleResume(call, host, evt)),
    );

    host.register(
      {
        event: PI_PROMPT,
        description:
          "Send a prompt to the active Pi session and run one turn. Creates a session if none exists. Replies immediately once the prompt is accepted; the outcome is delivered as a pi.result event (directed to the target worker: the target param, the configured target, else the caller).",
        parameters: s.object({
          text: s.string("The prompt / user message"),
          target: s.optional(
            s.string(
              "Worker id that receives the turn result as a directed pi.result event (overrides the configured target)",
            ),
          ),
          forward_events: s.optional(
            s.boolean(
              "Forward every session event to the target as pi.event (default: the worker's setting)",
            ),
          ),
        }),
        response: s.object({
          accepted: s.boolean("Whether the prompt entered the session queue"),
          session_id: s.string("Pi session id"),
          session_file: s.string("Session file, empty when not persisted"),
          result_event: s.string("Event type that carries the outcome (pi.result)"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handlePrompt(call, host, evt)),
    );

    host.register(
      {
        event: PI_STEER,
        description:
          "Queue a steering message into the running turn (delivered after the current assistant turn and its tool calls).",
        parameters: s.object({ text: s.string("The steering message") }),
        response: s.object({
          disposition: s.enumOf(["queued", "handled"], "What Pi did with the message"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleSteer(call, host, evt)),
    );

    host.register(
      {
        event: PI_FOLLOW_UP,
        description:
          "Queue a follow-up message for after the running turn finishes.",
        parameters: s.object({ text: s.string("The follow-up message") }),
        response: s.object({
          disposition: s.enumOf(["queued", "handled"], "What Pi did with the message"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleFollowUp(call, host, evt)),
    );

    host.register(
      {
        event: PI_ABORT,
        description: "Abort the Pi turn currently running (or the next queued one).",
        parameters: s.object({}),
        response: s.object({
          aborted: s.boolean("Whether a turn was asked to abort"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleAbort(call, host)),
    );

    host.register(
      {
        event: PI_MODEL_LIST,
        description:
          "List the models with usable credentials, plus the current one. Use model.set to switch.",
        parameters: s.object({
          provider: s.optional(s.string("Only list models of this provider")),
        }),
        response: s.object({
          current: s.string("Current provider/model, empty when unset"),
          models: s.array(
            s.object({
              provider: s.string("Provider id"),
              id: s.string("Model id"),
              name: s.optional(s.string("Display name")),
              reasoning: s.optional(s.boolean("Whether the model supports reasoning")),
              context_window: s.optional(s.integer("Context window in tokens")),
            }),
            "Available models",
          ),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleModelList(call, host, evt)),
    );

    host.register(
      {
        event: PI_MODEL_SET,
        description:
          "Switch the active session to another model (see model.list). Creates a session if none exists, and applies to the next prompt.",
        parameters: s.object({
          provider: s.string("Provider id"),
          model: s.string("Model id"),
        }),
        response: s.object({
          provider: s.string("Provider now in effect"),
          model: s.string("Model now in effect"),
          applied: s.enumOf(
            ["session", "next-session"],
            "session: switched the live session; next-session: no session yet, saved for the next one",
          ),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleModelSet(call, host, evt)),
    );

    host.register(
      {
        event: PI_STATUS,
        description: "Return the active Pi session and turn state.",
        parameters: s.object({}),
        response: s.object({
          has_session: s.boolean("Whether a session exists"),
          session_id: s.string("Pi session id"),
          session_file: s.string("Session file, empty when not persisted"),
          busy: s.boolean("Whether a turn is running right now"),
          queued: s.integer("Prompts waiting behind the running turn"),
          streaming: s.boolean("Whether the session is streaming"),
          model: s.string("provider/model, empty when unset"),
          thinking_level: s.string("Current thinking level"),
          messages: s.integer("Messages in the session transcript"),
          result_target: s.string("Worker id receiving turn results, empty when unset"),
        }),
      },
      (evt) => this.serve(host, evt, (call) => this.handleStatus(call, host)),
    );
  }

  // ── Handlers ──

  private async handleNewSession(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    const session = await this.openSession(this.specFromArgs(evt.payload), true);
    if (call.callID) {
      await host.replyCompleted(call.callerID, call.callID, this.sessionInfo(session), call.traceID);
    }
  }

  private async handleResume(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    const path = argStr(evt.payload, "path");
    const continueRecent = evt.payload["continue_recent"] === true;
    if (!path && !continueRecent) {
      throw new Error("provide path (a session file) or continue_recent: true");
    }
    const spec: PiSessionSpec = {
      ...(path ? { resumePath: path } : {}),
      ...(continueRecent ? { continueRecent: true } : {}),
      ...(argStr(evt.payload, "cwd") ? { cwd: argStr(evt.payload, "cwd") } : {}),
    };
    const session = await this.openSession(spec, true);
    if (call.callID) {
      await host.replyCompleted(call.callerID, call.callID, this.sessionInfo(session), call.traceID);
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
    const session = await this.openSession({}, false);
    const requestID = call.callID;
    const traceID = call.traceID;

    const turn = this.enqueueTurn(async (signal) => {
      if (signal.aborted) throw new Error("turn aborted before it started");
      this.active = true;
      this.activeController = this.turnControllers[0];
      this.forward = { target, events: forwardEvents };
      try {
        await session.prompt(text);
        await this.eventChain;
        // Pi does not reject prompt() for a provider failure: it records the
        // failure in the transcript. Reporting that as an empty answer would
        // look like success, so surface it as the turn's error.
        const failure = lastAssistantFailure(session.messages);
        if (failure) throw new Error(failure);
        return {
          session_id: session.sessionId,
          session_file: session.sessionFile ?? "",
          response: session.getLastAssistantText() ?? "",
        };
      } finally {
        this.active = false;
        this.activeController = undefined;
        this.forward = undefined;
      }
    });

    // The prompt is always asynchronous: accept it now, deliver the outcome as
    // a pi.result event (directed to the target worker: the target param, the configured target, else the caller).
    if (call.callID) {
      await host.replyCompleted(
        call.callerID,
        call.callID,
        {
          accepted: true,
          session_id: session.sessionId,
          session_file: session.sessionFile ?? "",
          result_event: PI_RESULT,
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
            session_id: session.sessionId,
            error: errorMessage(err),
          }),
      ),
    );
  }

  private async handleSteer(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    const session = this.requireSession();
    const text = argStr(evt.payload, "text").trim();
    if (!text) throw new Error("text is required");
    const disposition = await session.steer(text);
    if (call.callID) {
      await host.replyCompleted(call.callerID, call.callID, { disposition }, call.traceID);
    }
  }

  private async handleFollowUp(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    const session = this.requireSession();
    const text = argStr(evt.payload, "text").trim();
    if (!text) throw new Error("text is required");
    const disposition = await session.followUp(text);
    if (call.callID) {
      await host.replyCompleted(call.callerID, call.callID, { disposition }, call.traceID);
    }
  }

  private async handleAbort(call: ToolCall, host: ToolHost): Promise<void> {
    const controller = this.turnControllers[0];
    controller?.abort();
    // If the targeted turn is the one running, ask Pi to stop it too. A turn
    // that has not started yet sees the aborted signal when it does.
    if (controller && controller === this.activeController && this.session) {
      try {
        await this.session.abort();
      } catch (err) {
        this.logger.warn(`[${NS}] abort failed:`, err);
      }
      // An abort does not discard messages already queued into the run; they
      // would leak into the next prompt. Aborting means dropping them.
      try {
        this.session.clearQueue();
      } catch (err) {
        this.logger.warn(`[${NS}] clear queue failed:`, err);
      }
    }
    if (call.callID) {
      await host.replyCompleted(
        call.callerID,
        call.callID,
        { aborted: Boolean(controller) },
        call.traceID,
      );
    }
  }

  private async handleModelList(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    if (!call.callID) return;
    const provider = argStr(evt.payload, "provider");
    const catalog = await this.catalog();
    const models = await catalog.list(provider || undefined);
    const current = this.session ? modelLabel(this.session) : modelLabelFromSpec(this.spec);
    await host.replyCompleted(
      call.callerID,
      call.callID,
      { current, models },
      call.traceID,
    );
  }

  /**
   * Switch models. With a live session Pi's own `setModel` applies it; without
   * one the choice is saved for the next session. The catalog resolves the id
   * to the descriptor Pi expects.
   */
  private async handleModelSet(
    call: ToolCall,
    host: ToolHost,
    evt: Event,
  ): Promise<void> {
    const provider = argStr(evt.payload, "provider");
    const modelId = argStr(evt.payload, "model");
    if (!provider || !modelId) throw new Error("provider and model are required");
    if (this.active || this.queued > 0) {
      throw new Error("a turn is running; wait for it or abort it before switching models");
    }

    const catalog = await this.catalog();
    const model = await catalog.resolve(provider, modelId);
    if (!model) throw new Error(`model not found: ${provider}/${modelId}`);

    // The choice outlives this session: the next one starts on it too.
    this.spec.provider = provider;
    this.spec.model = modelId;
    this.defaultSpec.provider = provider;
    this.defaultSpec.model = modelId;

    let applied: "session" | "next-session" = "next-session";
    if (this.session) {
      await this.session.setModel(model);
      applied = "session";
    }

    if (call.callID) {
      await host.replyCompleted(
        call.callerID,
        call.callID,
        { provider, model: modelId, applied },
        call.traceID,
      );
    }
  }

  /** Model discovery, created once per worker. */
  private catalog(): Promise<PiModelCatalog> {
    if (!this.catalogPromise) {
      this.catalogPromise = (this.modelCatalogFactory ?? defaultModelCatalog)();
    }
    return this.catalogPromise;
  }

  private async handleStatus(call: ToolCall, host: ToolHost): Promise<void> {
    if (!call.callID) return;
    const session = this.session;
    await host.replyCompleted(call.callerID, call.callID, {
      has_session: Boolean(session),
      session_id: session?.sessionId ?? "",
      session_file: session?.sessionFile ?? "",
      busy: this.active,
      queued: this.queued,
      streaming: session?.isStreaming ?? false,
      model: session ? modelLabel(session) : modelLabelFromSpec(this.spec),
      thinking_level: session?.thinkingLevel ?? this.spec.thinkingLevel ?? "",
      messages: session?.messages.length ?? 0,
      result_target: this.resultTarget,
    }, call.traceID);
  }

  // ── Session lifecycle ──

  private async openSession(overrides: PiSessionSpec, replace: boolean): Promise<PiSessionLike> {
    if (this.session && !replace) return this.session;
    if (replace && this.session) {
      if (this.active || this.queued > 0) {
        throw new Error(
          "a turn is running; wait for it or abort it before replacing the session",
        );
      }
      await this.closeSession();
    }
    const spec = mergeSpec(this.defaultSpec, overrides);
    const result = await this.createSession(spec);
    this.session = result.session;
    this.spec = spec;
    this.modelFallbackMessage = result.modelFallbackMessage ?? "";
    this.unsubscribe = result.session.subscribe((evt) => this.queueEvent(evt));
    return result.session;
  }

  private async closeSession(): Promise<void> {
    this.unsubscribe?.();
    this.unsubscribe = undefined;
    const session = this.session;
    this.session = undefined;
    if (!session) return;
    try {
      await session.abort();
    } catch {
      // idle session: nothing to abort
    }
    session.dispose();
    await this.eventChain.catch(() => {});
  }

  private requireSession(): PiSessionLike {
    if (!this.session) {
      throw new Error("no session yet; run pi.session.new, pi.session.resume or pi.prompt first");
    }
    return this.session;
  }

  private specFromArgs(args: Record<string, unknown>): PiSessionSpec {
    const spec: PiSessionSpec = {};
    const cwd = argStr(args, "cwd");
    if (cwd) spec.cwd = cwd;
    const provider = argStr(args, "provider");
    if (provider) spec.provider = provider;
    const model = argStr(args, "model");
    if (model) spec.model = model;
    const thinking = argStr(args, "thinking_level");
    if (thinking) {
      if (!THINKING_LEVELS.includes(thinking as PiThinkingLevel)) {
        throw new Error(
          `invalid thinking_level "${thinking}"; expected ${THINKING_LEVELS.join(" | ")}`,
        );
      }
      spec.thinkingLevel = thinking as PiThinkingLevel;
    }
    const tools = argList(args["tools"]);
    if (tools.length > 0) spec.tools = tools;
    if (typeof args["persist"] === "boolean") spec.persist = args["persist"];
    return spec;
  }

  private sessionInfo(session: PiSessionLike): Record<string, unknown> {
    return {
      session_id: session.sessionId,
      session_file: session.sessionFile ?? "",
      model: modelLabel(session),
      thinking_level: session.thinkingLevel,
      messages: session.messages.length,
      ...(this.modelFallbackMessage ? { model_fallback: this.modelFallbackMessage } : {}),
    };
  }

  // ── Turn execution ──

  /** Enqueue one turn with its own abort handle (oldest first is abortable). */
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

  /** Serialize prompt turns: Pi rejects overlapping prompts on one session. */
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

  // ── Events ──

  private queueEvent(evt: PiEventLike): void {
    const summary = summarizePiEvent(evt, this.streamText);
    if (!summary) return;
    this.eventChain = this.eventChain
      .then(() => this.broadcast(PI_EVENT, summary))
      .then(() => {
        const forward = this.forward;
        if (forward?.events && forward.target) {
          return this.sendTo(forward.target, PI_EVENT, summary);
        }
        return undefined;
      });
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
    await this.sendTo(target, PI_RESULT, payload);
  }

  // ── Internals ──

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

  private renderReadme(): string {
    const session = this.session;
    return [
      `# pi — a Pi coding-agent worker`,
      ``,
      `Identity: \`${this.h?.id ?? "?"}\` (type \`${NS}\`)`,
      `Working directory: \`${this.spec.cwd ?? process.cwd()}\``,
      `Model: \`${session ? modelLabel(session) : modelLabelFromSpec(this.spec) || "Pi default"}\``,
      `Result target: \`${this.resultTarget || "(none — results go to the caller)"}\``,
      `Session: ${
        session
          ? `\`${session.sessionId}\` (${session.messages.length} message(s))${session.sessionFile ? ` at \`${session.sessionFile}\`` : ""}`
          : "none yet"
      }`,
      ``,
      `Tools:`,
      `  \`${PI_SESSION_NEW}\`     start a session (cwd/model/thinking/tools/persist)`,
      `  \`${PI_SESSION_RESUME}\`  open a session file, or continue the most recent`,
      `  \`${PI_PROMPT}\`         send a prompt; replies as soon as it is accepted`,
      `                       (the outcome arrives as \`${PI_RESULT}\`; per call: target=… overrides`,
      `                       the result target, forward_events=true forwards every event)`,
      `  \`${PI_STEER}\`          steer the running turn`,
      `  \`${PI_FOLLOW_UP}\`      queue a message for after the running turn`,
      `  \`${PI_ABORT}\`          abort the running turn`,
      `  \`${PI_MODEL_LIST}\`     list available models (optionally by provider)`,
      `  \`${PI_MODEL_SET}\`      switch model, e.g. {provider, model}`,
      `  \`${PI_STATUS}\`         session and turn state`,
      ``,
      `Every session event is broadcast as \`${PI_EVENT}\` (lifecycle, tools,`,
      `compaction, retries; text deltas only when the worker is started with`,
      `--stream-text). The final result is sent as a directed \`${PI_RESULT}\` event`,
      `to the target worker (the caller by default):`,
      `{ok, request_id, session_id, session_file, response?, error?}.`,
    ].join("\n");
  }
}

// ── Default session factory ──

/** Build a real in-process Pi session from the spec. */
async function createDefaultSession(spec: PiSessionSpec): Promise<PiCreateResultLike> {
  const modelRuntime = await ModelRuntime.create();
  const cwd = spec.cwd ?? process.cwd();

  let model;
  if (spec.provider || spec.model) {
    if (!spec.provider || !spec.model) {
      throw new Error("provider and model must be given together");
    }
    model = modelRuntime.getModel(spec.provider, spec.model);
    if (!model) throw new Error(`model not found: ${spec.provider}/${spec.model}`);
  }

  const sessionManager = spec.resumePath
    ? SessionManager.open(spec.resumePath)
    : spec.continueRecent
      ? SessionManager.continueRecent(cwd, spec.sessionDir)
      : spec.persist === false
        ? SessionManager.inMemory(cwd)
        : SessionManager.create(cwd, spec.sessionDir);

  const { session, modelFallbackMessage } = await createAgentSession({
    cwd,
    ...(spec.agentDir ? { agentDir: spec.agentDir } : {}),
    ...(model ? { model } : {}),
    modelRuntime,
    ...(spec.thinkingLevel ? { thinkingLevel: spec.thinkingLevel } : {}),
    ...(spec.tools?.length ? { tools: spec.tools } : {}),
    sessionManager,
  });

  return {
    session,
    ...(modelFallbackMessage ? { modelFallbackMessage } : {}),
  };
}

// ── Model catalog ──

/**
 * The default catalog: Pi's own `ModelRuntime`, which knows the built-in and
 * configured providers, their models and which ones have credentials.
 */
async function defaultModelCatalog(): Promise<PiModelCatalog> {
  const runtime = await ModelRuntime.create();
  return {
    list: async (provider) => {
      const models = await runtime.getAvailable(provider);
      return models.map((m) => ({
        provider: m.provider,
        id: m.id,
        ...(m.name ? { name: m.name } : {}),
        ...(m.reasoning ? { reasoning: true } : {}),
        ...(m.contextWindow ? { context_window: m.contextWindow } : {}),
      }));
    },
    resolve: async (provider, model) => runtime.getModel(provider, model),
  };
}

// ── Schema helpers ──

function sessionSchema() {
  return s.object({
    session_id: s.string("Pi session id"),
    session_file: s.string("Session file, empty when not persisted"),
    model: s.string("provider/model, empty when unset"),
    thinking_level: s.string("Thinking level"),
    messages: s.integer("Messages in the session transcript"),
    model_fallback: s.optional(
      s.string("Warning when Pi restored the session with a different model"),
    ),
  });
}

// ── Small helpers ──

const THINKING_LEVELS: readonly PiThinkingLevel[] = [
  "off",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
];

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

function mergeSpec(base: PiSessionSpec, over: PiSessionSpec): PiSessionSpec {
  const merged: PiSessionSpec = { ...base };
  for (const [key, value] of Object.entries(over)) {
    if (value !== undefined) {
      (merged as Record<string, unknown>)[key] = value;
    }
  }
  return merged;
}

function modelLabel(session: PiSessionLike): string {
  const model = session.model;
  return model ? `${model.provider}/${model.id}` : "";
}

function modelLabelFromSpec(spec: PiSessionSpec): string {
  return spec.provider && spec.model ? `${spec.provider}/${spec.model}` : "";
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

/**
 * The failure a finished turn left in the transcript, or "".
 *
 * Pi records a provider error as an assistant message with stopReason "error"
 * (or "aborted") and an errorMessage; prompt() still resolves. Reading the last
 * assistant message is what distinguishes a real answer from a failed one.
 */
function lastAssistantFailure(messages: readonly unknown[]): string {
  for (let i = messages.length - 1; i >= 0; i -= 1) {
    const msg = messages[i] as
      | { role?: string; stopReason?: string; errorMessage?: string }
      | null
      | undefined;
    if (!msg || typeof msg !== "object" || msg.role !== "assistant") continue;
    if (msg.errorMessage) return msg.errorMessage;
    if (msg.stopReason === "error") return "Pi turn failed: the model returned an error";
    if (msg.stopReason === "aborted") return "Pi turn aborted";
    return "";
  }
  return "";
}

function truncate(text: string, max: number): string {
  return text.length <= max ? text : `${text.slice(0, max)}… (${text.length - max} chars truncated)`;
}

/** Bound for tool arguments forwarded on the event stream. */
const TOOL_ARGS_MAX = 4000;
/** Bound for a tool's (partial or final) result forwarded on the event stream. */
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

/** Extract plain text from a Pi message's content blocks. */
function messageText(message: unknown): string {
  const msg = message as { content?: unknown } | null;
  const content = msg?.content;
  if (typeof content === "string") return content;
  if (Array.isArray(content)) {
    return content
      .filter((c): c is { type: string; text: string } =>
        Boolean(c) && typeof c === "object" && (c as { type?: unknown }).type === "text",
      )
      .map((c) => c.text)
      .join("");
  }
  return "";
}

/** Extract thinking text from a Pi message's content blocks. */
function messageThinking(message: unknown): string {
  const msg = message as { content?: unknown } | null;
  const content = msg?.content;
  if (!Array.isArray(content)) return "";
  return content
    .filter((c): c is { type: string; thinking: string } =>
      Boolean(c) && typeof c === "object" &&
      (c as { type?: unknown }).type === "thinking" &&
      typeof (c as { thinking?: unknown }).thinking === "string",
    )
    .map((c) => c.thinking)
    .join("");
}

/**
 * Compact a Pi event to a bus-safe payload. Returns null for events that are
 * pure noise on the bus (token deltas unless streaming was requested).
 */
function summarizePiEvent(
  evt: PiEventLike,
  streamText: boolean,
): Record<string, unknown> | null {
  const out: Record<string, unknown> = { type: evt.type };
  switch (evt.type) {
    case "agent_start":
    case "turn_start":
      return out;
    case "agent_end":
      out["will_retry"] = evt["willRetry"] ?? false;
      return out;
    case "agent_settled":
      out["aborted"] = evt["aborted"] ?? false;
      return out;
    case "turn_end":
      return out;
    case "message_start":
    case "message_end": {
      const msg = evt["message"] as { role?: string; type?: string } | undefined;
      out["role"] = msg?.role ?? msg?.type ?? "unknown";
      if (evt.type === "message_end" && msg?.role === "assistant") {
        out["text"] = truncate(messageText(evt["message"]), 8000);
        const thinking = messageThinking(evt["message"]);
        if (thinking) out["thinking"] = truncate(thinking, 8000);
      }
      return out;
    }
    case "message_update": {
      const update = evt["assistantMessageEvent"] as
        | { type?: string; delta?: string }
        | undefined;
      if (!streamText || update?.type !== "text_delta") return null;
      out["delta"] = truncate(String(update.delta ?? ""), 2000);
      return out;
    }
    case "tool_execution_start":
      out["tool"] = evt["toolName"];
      out["tool_call_id"] = evt["toolCallId"];
      out["args"] = truncateJson(evt["args"], TOOL_ARGS_MAX);
      return out;
    case "tool_execution_update":
      out["tool"] = evt["toolName"];
      out["tool_call_id"] = evt["toolCallId"];
      out["partial"] = truncateJson(evt["partialResult"], TOOL_RESULT_MAX);
      return out;
    case "tool_execution_end":
      out["tool"] = evt["toolName"];
      out["tool_call_id"] = evt["toolCallId"];
      out["is_error"] = evt["isError"];
      out["duration_ms"] = evt["durationMs"];
      out["result"] = truncateJson(evt["result"], TOOL_RESULT_MAX);
      return out;
    case "compaction_start":
      out["reason"] = evt["reason"];
      return out;
    case "compaction_end":
      out["reason"] = evt["reason"];
      out["aborted"] = evt["aborted"];
      out["will_retry"] = evt["willRetry"];
      return out;
    case "auto_retry_start":
      out["attempt"] = evt["attempt"];
      out["max_attempts"] = evt["maxAttempts"];
      out["error"] = evt["errorMessage"];
      return out;
    case "auto_retry_end":
      out["success"] = evt["success"];
      out["attempt"] = evt["attempt"];
      return out;
    case "queue_update":
      out["steering"] = evt["steering"];
      out["follow_up"] = evt["followUp"];
      return out;
    case "session_info_changed":
      out["name"] = evt["name"];
      return out;
    case "thinking_level_changed":
      out["level"] = evt["level"];
      return out;
    default:
      return out;
  }
}
