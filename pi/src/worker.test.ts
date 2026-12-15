import { describe, expect, it, vi } from "vitest";
import { HTTPWorkerClient } from "@niq.run/worker-sdk";
import {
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
  PiWorker,
  type PiEventLike,
  type PiModelCatalog,
  type PiSessionLike,
  type PiSessionSpec,
  type PiWorkerOptions,
} from "./worker.js";

interface RecordedEvent {
  type: string;
  request_id?: string;
  exclude_worker_id?: string;
  transient?: boolean;
  payload: Record<string, unknown>;
}

interface RecordedPublish {
  url: string;
  body: {
    worker_id: string;
    type: "send" | "broadcast";
    events: RecordedEvent[];
    targets?: string[];
  };
}

interface Incoming {
  type: string;
  payload?: Record<string, unknown>;
  /** Present for a request; omit for a notification. */
  requestId?: string;
  /** Stamped by the bus; defaults to `caller@bus`. */
  workerID?: string;
}

/** A fake bus: one SSE stream of the given events, and every `/publish` recorded. */
function fakeBus(incoming: Incoming[] = []) {
  const publishes: RecordedPublish[] = [];
  const encoder = new TextEncoder();

  const sse = incoming
    .map((evt, i) =>
      `data: ${JSON.stringify({
        id: `evt-${i + 1}`,
        type: evt.type,
        status: "routed",
        payload: evt.payload ?? {},
        worker_id: evt.workerID ?? "caller@bus",
        ...(evt.requestId ? { request_id: evt.requestId } : {}),
        timestamp: Date.now(),
      })}\n\n`,
    )
    .join("");

  const fetchImpl = vi.fn(
    async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
      const url = String(input);
      if (url.includes("/events")) {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(encoder.encode(sse));
            controller.close();
          },
        });
        return new Response(stream, { status: 200 });
      }
      if (url.includes("/publish")) {
        publishes.push({
          url,
          body: JSON.parse(String(init?.body)) as RecordedPublish["body"],
        });
        return new Response("ok", { status: 200 });
      }
      throw new Error(`unexpected url: ${url}`);
    },
  );

  return { fetchImpl, publishes };
}

function published(publishes: RecordedPublish[], kind: "send" | "broadcast"): RecordedEvent[] {
  return publishes.filter((p) => p.body.type === kind).flatMap((p) => p.body.events);
}

/** A fake Pi session: emits a realistic event sequence per prompt. */
class FakeSession implements PiSessionLike {
  sessionId = "sess-1";
  sessionFile: string | undefined = "/tmp/sess-1.jsonl";
  isStreaming = false;
  messages: unknown[] = [];
  model = { provider: "fake", id: "fake-model" };
  thinkingLevel = "medium";

  readonly prompts: string[] = [];
  readonly steers: string[] = [];
  readonly followUps: string[] = [];
  /** Everything ever steered/queued, even if the live queue was later cleared. */
  readonly steerHistory: string[] = [];
  readonly followUpHistory: string[] = [];
  aborts = 0;
  private lastText = "";
  private listeners = new Set<(event: PiEventLike) => void>();
  private readonly turns: Array<"normal" | "hang" | "error">;
  private abortResolvers: Array<() => void> = [];

  constructor(turns: Array<"normal" | "hang" | "error"> = []) {
    this.turns = [...turns];
  }

  async prompt(text: string): Promise<void> {
    this.prompts.push(text);
    const turn = this.turns.shift() ?? "normal";
    this.isStreaming = true;
    this.emit({ type: "agent_start" });
    this.emit({
      type: "message_update",
      message: { role: "assistant" },
      assistantMessageEvent: { type: "text_delta", delta: "partial" },
    });
    this.emit({
      type: "tool_execution_start",
      toolName: "read",
      toolCallId: "t1",
      args: { path: "a.txt" },
    });
    this.emit({
      type: "tool_execution_end",
      toolName: "read",
      toolCallId: "t1",
      isError: false,
      result: { content: [{ type: "text", text: "file body" }] },
    });
    if (turn === "hang") {
      await new Promise<void>((resolve) => this.abortResolvers.push(resolve));
      throw new Error("aborted");
    }
    if (turn === "error") {
      // What Pi does on a provider failure: prompt() resolves, the transcript
      // carries an assistant message with stopReason "error".
      this.messages.push({
        role: "assistant",
        content: [],
        stopReason: "error",
        errorMessage: "429: free usage limit reached",
      });
      this.emit({ type: "agent_end", messages: [] });
      this.emit({ type: "agent_settled", aborted: false });
      this.isStreaming = false;
      return;
    }
    this.emit({ type: "agent_end", messages: [] });
    this.emit({ type: "agent_settled", aborted: false });
    this.lastText = `answer: ${text}`;
    this.messages.push({ role: "assistant", content: [{ type: "text", text: this.lastText }] });
    this.isStreaming = false;
  }

  async steer(text: string): Promise<"queued" | "handled"> {
    this.steers.push(text);
    this.steerHistory.push(text);
    return "queued";
  }

  async followUp(text: string): Promise<"queued" | "handled"> {
    this.followUps.push(text);
    this.followUpHistory.push(text);
    return "queued";
  }

  async abort(): Promise<void> {
    this.aborts += 1;
    for (const resolve of this.abortResolvers.splice(0)) resolve();
  }

  readonly modelsSet: unknown[] = [];

  async setModel(model: unknown): Promise<void> {
    this.modelsSet.push(model);
    this.model = model as { provider: string; id: string };
  }

  clearQueue(): { steering: string[]; followUp: string[] } {
    const steering = this.steers.splice(0);
    const followUp = this.followUps.splice(0);
    return { steering, followUp };
  }

  subscribe(listener: (event: PiEventLike) => void): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  dispose(): void {
    this.listeners.clear();
  }

  getLastAssistantText(): string | undefined {
    return this.lastText;
  }

  private emit(event: PiEventLike): void {
    for (const listener of this.listeners) listener(event);
  }
}

function fakeCatalog(): PiModelCatalog {
  return {
    list: async (provider?: string) =>
      [
        { provider: "fake", id: "fake-model" },
        { provider: "fake", id: "m2" },
      ].filter((m) => !provider || m.provider === provider),
    resolve: async (provider: string, model: string) =>
      provider === "fake" && model === "m2" ? { provider, id: model } : undefined,
  };
}

function fakeFactory(sessions: FakeSession[]) {
  const calls: PiSessionSpec[] = [];
  const factory = async (spec: PiSessionSpec) => {
    calls.push(spec);
    const session = sessions.shift() ?? new FakeSession();
    return { session };
  };
  return { factory, calls };
}

function makeWorker(
  fetchImpl: typeof fetch,
  over: Partial<Omit<PiWorkerOptions, "bus">> = {},
): PiWorker {
  const bus = new HTTPWorkerClient({
    baseURL: "http://localhost:8080",
    workerID: "pi@me",
    credential: "secret",
    fetchImpl,
  });
  return new PiWorker({ bus, ...over });
}

/** Run to the end of the stream, then drain handlers. */
async function run(worker: PiWorker): Promise<void> {
  await worker.run();
  await worker.close();
}

describe("PiWorker", () => {
  it("starts a new session with per-call options", async () => {
    const { factory, calls } = fakeFactory([new FakeSession()]);
    const { fetchImpl, publishes } = fakeBus([
      {
        type: PI_SESSION_NEW,
        payload: { cwd: "/tmp/project", provider: "fake", model: "fake-model", thinking_level: "high" },
        requestId: "req-1",
      },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory, cwd: "/base" }));

    expect(calls[0]).toMatchObject({
      cwd: "/tmp/project",
      provider: "fake",
      model: "fake-model",
      thinkingLevel: "high",
    });
    const reply = published(publishes, "send")[0];
    expect(reply.type).toBe("request.completed");
    expect(reply.payload).toMatchObject({
      session_id: "sess-1",
      session_file: "/tmp/sess-1.jsonl",
      model: "fake/fake-model",
    });
  });

  it("accepts a prompt immediately, then delivers the answer as a result event", async () => {
    const session = new FakeSession();
    const { factory } = fakeFactory([session]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_PROMPT, payload: { text: "hello" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory }));

    expect(session.prompts).toEqual(["hello"]);
    const reply = published(publishes, "send")[0];
    expect(reply.type).toBe("request.completed");
    expect(reply.payload).toMatchObject({
      accepted: true,
      session_id: "sess-1",
      result_event: PI_RESULT,
    });

    const results = published(publishes, "send").filter((e) => e.type === PI_RESULT);
    expect(results).toHaveLength(1);
    expect(results[0].payload).toMatchObject({
      ok: true,
      request_id: "req-1",
      response: "answer: hello",
    });

    const events = published(publishes, "broadcast").filter((e) => e.type === PI_EVENT);
    expect(events.map((e) => e.payload["type"])).toEqual([
      "agent_start",
      "tool_execution_start",
      "tool_execution_end",
      "agent_end",
      "agent_settled",
    ]);
    // Tool parameters and results ride along, bounded.
    expect(events[1].payload["args"]).toContain("a.txt");
    expect(events[2].payload["result"]).toContain("file body");
  });

  it("reports a provider failure in the transcript in the result event", async () => {
    const { factory } = fakeFactory([new FakeSession(["error"])]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_PROMPT, payload: { text: "hello" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory }));

    // The prompt was accepted…
    expect(published(publishes, "send")[0].type).toBe("request.completed");
    // …and the failure arrives as the result.
    const result = published(publishes, "send").find((e) => e.type === PI_RESULT);
    expect(result?.payload).toMatchObject({ ok: false, request_id: "req-1" });
    expect(String(result?.payload["error"])).toContain("429");
  });

  it("broadcasts text deltas only when streamText is enabled", async () => {
    const session = new FakeSession();
    const { factory } = fakeFactory([session]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_PROMPT, payload: { text: "hello" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory, streamText: true }));

    const events = published(publishes, "broadcast").filter((e) => e.type === PI_EVENT);
    expect(events.map((e) => e.payload["type"])).toEqual([
      "agent_start",
      "message_update",
      "tool_execution_start",
      "tool_execution_end",
      "agent_end",
      "agent_settled",
    ]);
    expect(events[1].payload["delta"]).toBe("partial");
  });

  it("resumes a session file and continues the most recent one", async () => {
    const { factory, calls } = fakeFactory([new FakeSession(), new FakeSession()]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_SESSION_RESUME, payload: { path: "/tmp/a.jsonl" }, requestId: "req-1" },
      { type: PI_SESSION_RESUME, payload: { continue_recent: true }, requestId: "req-2" },
      { type: PI_SESSION_RESUME, payload: {}, requestId: "req-3" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory }));

    expect(calls[0]).toMatchObject({ resumePath: "/tmp/a.jsonl" });
    expect(calls[1]).toMatchObject({ continueRecent: true });
    const replies = published(publishes, "send");
    expect(replies.find((r) => r.request_id === "req-3")?.type).toBe("request.failed");
  });

  it("steers and queues follow-ups", async () => {
    const session = new FakeSession();
    const { factory } = fakeFactory([session]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_SESSION_NEW, payload: {}, requestId: "req-0" },
      { type: PI_STEER, payload: { text: "focus on tests" }, requestId: "req-1" },
      { type: PI_FOLLOW_UP, payload: { text: "then commit" }, requestId: "req-2" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory }));

    expect(session.steerHistory).toEqual(["focus on tests"]);
    expect(session.followUpHistory).toEqual(["then commit"]);
    const replies = published(publishes, "send");
    expect(replies.find((r) => r.request_id === "req-1")?.payload).toEqual({ disposition: "queued" });
    expect(replies.find((r) => r.request_id === "req-2")?.payload).toEqual({ disposition: "queued" });
  });

  it("aborts a running turn", async () => {
    const session = new FakeSession(["hang"]);
    const { factory } = fakeFactory([session]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_PROMPT, payload: { text: "long task" }, requestId: "req-1" },
      { type: PI_STEER, payload: { text: "queued steer" }, requestId: "req-2" },
      { type: PI_ABORT, requestId: "req-3" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory }));

    const replies = published(publishes, "send");
    // The prompt is accepted first; the abort later fails its turn.
    expect(replies.find((r) => r.request_id === "req-1")?.type).toBe("request.completed");
    const abortReply = replies.find((r) => r.request_id === "req-3");
    expect(abortReply?.type).toBe("request.completed");
    expect(abortReply?.payload).toEqual({ aborted: true });
    // Abort drops what was queued into the run, so it cannot leak into the next
    // prompt.
    expect(session.steers).toEqual([]);
  });

  it("reports status", async () => {
    const { factory } = fakeFactory([new FakeSession()]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_STATUS, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory, provider: "fake", model: "fake-model" }));

    const reply = published(publishes, "send")[0];
    expect(reply.payload).toMatchObject({
      has_session: false,
      busy: false,
      queued: 0,
      model: "fake/fake-model",
    });
  });

  it("does not reply to a notification", async () => {
    const { factory } = fakeFactory([new FakeSession()]);
    const { fetchImpl, publishes } = fakeBus([{ type: PI_SESSION_NEW, payload: {} }]);

    await run(makeWorker(fetchImpl, { createSession: factory }));

    expect(published(publishes, "send")).toHaveLength(0);
  });

  it("sends the turn result to the configured target worker", async () => {
    const { factory } = fakeFactory([new FakeSession()]);
    const { fetchImpl, publishes } = fakeBus([
      {
        type: PI_PROMPT,
        payload: { text: "go", forward_events: true },
        requestId: "req-1",
      },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory, resultTarget: "reporter@bus" }));

    const directed = publishes
      .filter((p) => p.body.type === "send")
      .flatMap((p) => p.body.events.map((evt) => ({ evt, targets: p.body.targets })));

    const result = directed.find((d) => d.evt.type === PI_RESULT);
    expect(result?.targets).toEqual(["reporter@bus"]);
    expect(result?.evt.payload).toMatchObject({ ok: true, response: "answer: go" });

    // forward_events=true also sends each session event to the target.
    const forwarded = directed.filter((d) => d.evt.type === PI_EVENT);
    expect(forwarded.length).toBeGreaterThan(0);
    expect(forwarded.every((d) => d.targets?.[0] === "reporter@bus")).toBe(true);
  });

  it("lists models from the catalog with the current one", async () => {
    const session = new FakeSession();
    const { factory } = fakeFactory([session]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_SESSION_NEW, payload: {}, requestId: "req-0" },
      { type: PI_MODEL_LIST, payload: {}, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory, modelCatalog: async () => fakeCatalog() }));

    const reply = published(publishes, "send").find((r) => r.request_id === "req-1");
    expect(reply?.type).toBe("request.completed");
    expect(reply?.payload).toEqual({
      current: "fake/fake-model",
      models: [
        { provider: "fake", id: "fake-model" },
        { provider: "fake", id: "m2" },
      ],
    });
  });

  it("switches the session's model through the catalog", async () => {
    const session = new FakeSession();
    const { factory } = fakeFactory([session]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_SESSION_NEW, payload: {}, requestId: "req-0" },
      { type: PI_MODEL_SET, payload: { provider: "fake", model: "m2" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory, modelCatalog: async () => fakeCatalog() }));

    expect(session.modelsSet).toEqual([{ provider: "fake", id: "m2" }]);
    expect(session.model).toEqual({ provider: "fake", id: "m2" });
    const reply = published(publishes, "send").find((r) => r.request_id === "req-1");
    expect(reply?.payload).toEqual({ provider: "fake", model: "m2", applied: "session" });
  });

  it("rejects an unknown model", async () => {
    const { factory } = fakeFactory([new FakeSession()]);
    const { fetchImpl, publishes } = fakeBus([
      { type: PI_MODEL_SET, payload: { provider: "fake", model: "nope" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { createSession: factory, modelCatalog: async () => fakeCatalog() }));

    const reply = published(publishes, "send").find((r) => r.request_id === "req-1");
    expect(reply?.type).toBe("request.failed");
    expect(String(reply?.payload["error"])).toContain("model not found");
  });
});
