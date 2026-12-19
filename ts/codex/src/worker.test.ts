import { describe, expect, it, vi } from "vitest";
import { HTTPWorkerClient } from "@niq.run/worker-sdk";
import {
  CODEX_ABORT,
  CODEX_EVENT,
  CODEX_PROMPT,
  CODEX_RESULT,
  CODEX_SESSION_NEW,
  CODEX_SESSION_RESUME,
  CODEX_STATUS,
  CodexWorker,
  type CodexClientLike,
  type CodexEventLike,
  type CodexStreamLike,
  type CodexThreadLike,
  type CodexThreadOptionsLike,
  type CodexWorkerOptions,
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

/**
 * A fake Codex thread. Each queued turn is either a list of events or "hang",
 * which waits for the abort signal and then throws like an aborted CLI run.
 */
class FakeThread implements CodexThreadLike {
  id: string | null;
  readonly prompts: string[] = [];
  private readonly turns: Array<CodexEventLike[] | "hang">;

  constructor(turns: Array<CodexEventLike[] | "hang"> = [], id: string | null = null) {
    this.turns = [...turns];
    this.id = id;
  }

  async runStreamed(
    input: string,
    turnOptions?: { signal?: AbortSignal },
  ): Promise<CodexStreamLike> {
    this.prompts.push(input);
    const turn = this.turns.shift() ?? [];
    const self = this;
    const signal = turnOptions?.signal;

    async function* events(): AsyncGenerator<CodexEventLike> {
      if (turn === "hang") {
        yield { type: "turn.started" };
        await new Promise<void>((resolve) => {
          if (signal?.aborted) {
            resolve();
            return;
          }
          signal?.addEventListener("abort", () => resolve(), { once: true });
        });
        throw new Error("aborted by signal");
      }
      for (const evt of turn) {
        if (evt.type === "thread.started") self.id = String(evt["thread_id"]);
        yield evt;
      }
    }

    return { events: events() };
  }
}

class FakeCodex implements CodexClientLike {
  readonly starts: CodexThreadOptionsLike[] = [];
  readonly resumes: Array<{ id: string; options?: CodexThreadOptionsLike }> = [];
  private readonly threads: FakeThread[];

  constructor(threads: FakeThread[] = []) {
    this.threads = [...threads];
  }

  startThread(options?: CodexThreadOptionsLike): CodexThreadLike {
    this.starts.push(options ?? {});
    return this.threads.shift() ?? new FakeThread();
  }

  resumeThread(id: string, options?: CodexThreadOptionsLike): CodexThreadLike {
    this.resumes.push({ id, options });
    return this.threads.shift() ?? new FakeThread([], id);
  }
}

function makeWorker(
  fetchImpl: typeof fetch,
  over: Partial<Omit<CodexWorkerOptions, "bus">> = {},
): CodexWorker {
  const bus = new HTTPWorkerClient({
    baseURL: "http://localhost:8080",
    workerID: "codex@me",
    credential: "secret",
    fetchImpl,
  });
  return new CodexWorker({ bus, ...over });
}

/** Run to the end of the stream, then drain handlers. */
async function run(worker: CodexWorker): Promise<void> {
  await worker.run();
  await worker.close();
}

describe("CodexWorker", () => {
  it("starts a new thread with per-call options", async () => {
    const client = new FakeCodex([new FakeThread([])]);
    const { fetchImpl, publishes } = fakeBus([
      {
        type: CODEX_SESSION_NEW,
        payload: { cwd: "/tmp/project", sandbox_mode: "read-only" },
        requestId: "req-1",
      },
    ]);

    await run(makeWorker(fetchImpl, { client, workingDirectory: "/base" }));

    expect(client.starts[0]).toMatchObject({
      workingDirectory: "/tmp/project",
      sandboxMode: "read-only",
    });
    const reply = published(publishes, "send")[0];
    expect(reply.type).toBe("request.completed");
    expect(reply.request_id).toBe("req-1");
    expect(reply.payload).toMatchObject({
      has_session: true,
      thread_id: "",
      working_directory: "/tmp/project",
    });
  });

  it("accepts a prompt immediately, broadcasts turn events, and delivers the answer", async () => {
    const thread = new FakeThread([
      [
        { type: "turn.started" },
        { type: "thread.started", thread_id: "thread-42" },
        {
          type: "item.completed",
          item: { id: "i1", type: "agent_message", text: "all done" },
        },
        {
          type: "item.completed",
          item: {
            id: "i2",
            type: "command_execution",
            command: "ls",
            aggregated_output: "a.txt\n",
            exit_code: 0,
            status: "completed",
          },
        },
        {
          type: "turn.completed",
          usage: { input_tokens: 10, cached_input_tokens: 0, output_tokens: 5 },
        },
      ],
    ]);
    const client = new FakeCodex([thread]);
    const { fetchImpl, publishes } = fakeBus([
      { type: CODEX_PROMPT, payload: { text: "list files" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { client }));

    expect(thread.prompts).toEqual(["list files"]);
    const reply = published(publishes, "send")[0];
    expect(reply.type).toBe("request.completed");
    expect(reply.payload).toMatchObject({ accepted: true, result_event: CODEX_RESULT });

    const results = published(publishes, "send").filter((e) => e.type === CODEX_RESULT);
    expect(results).toHaveLength(1);
    expect(results[0].payload).toMatchObject({
      ok: true,
      request_id: "req-1",
      thread_id: "thread-42",
      final_response: "all done",
    });
    expect((results[0].payload["items"] as unknown[]).length).toBe(2);

    const events = published(publishes, "broadcast").filter((e) => e.type === CODEX_EVENT);
    expect(events.map((e) => e.payload["type"])).toEqual([
      "turn.started",
      "thread.started",
      "item.completed",
      "item.completed",
      "turn.completed",
    ]);
    expect(events[2].payload["item"]).toMatchObject({ type: "agent_message", text: "all done" });
  });

  it("resumes a persisted thread by id", async () => {
    const client = new FakeCodex([new FakeThread([], "thread-7")]);
    const { fetchImpl, publishes } = fakeBus([
      { type: CODEX_SESSION_RESUME, payload: { thread_id: "thread-7" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { client }));

    expect(client.resumes[0]).toMatchObject({ id: "thread-7" });
    const reply = published(publishes, "send")[0];
    expect(reply.payload).toMatchObject({ thread_id: "thread-7", has_session: true });
  });

  it("reports status", async () => {
    const client = new FakeCodex([new FakeThread([])]);
    const { fetchImpl, publishes } = fakeBus([
      { type: CODEX_STATUS, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { client, model: "gpt-test" }));

    const reply = published(publishes, "send")[0];
    expect(reply.payload).toMatchObject({
      has_session: false,
      busy: false,
      queued: 0,
      model: "gpt-test",
    });
  });

  it("aborts a running turn", async () => {
    const thread = new FakeThread(["hang"]);
    const client = new FakeCodex([thread]);
    const { fetchImpl, publishes } = fakeBus([
      { type: CODEX_PROMPT, payload: { text: "long task" }, requestId: "req-1" },
      { type: CODEX_ABORT, requestId: "req-2" },
    ]);

    await run(makeWorker(fetchImpl, { client }));

    const replies = published(publishes, "send");
    // The prompt is accepted first; the abort later fails its turn.
    expect(replies.find((r) => r.request_id === "req-1")?.type).toBe("request.completed");
    const abortReply = replies.find((r) => r.request_id === "req-2");
    expect(abortReply?.type).toBe("request.completed");
    expect(abortReply?.payload).toEqual({ aborted: true });

    const result = published(publishes, "send").find((e) => e.type === CODEX_RESULT);
    expect(result?.payload).toMatchObject({ ok: false, request_id: "req-1" });
  });

  it("does not reply to a notification", async () => {
    const client = new FakeCodex([new FakeThread([])]);
    const { fetchImpl, publishes } = fakeBus([
      { type: CODEX_SESSION_NEW, payload: {} },
    ]);

    await run(makeWorker(fetchImpl, { client }));

    expect(published(publishes, "send")).toHaveLength(0);
  });

  it("directs the result to the caller when no target is configured", async () => {
    const thread = new FakeThread([
      [
        { type: "thread.started", thread_id: "thread-9" },
        { type: "item.completed", item: { id: "i1", type: "agent_message", text: "later" } },
        { type: "turn.completed", usage: { input_tokens: 1, output_tokens: 1 } },
      ],
    ]);
    const client = new FakeCodex([thread]);
    const { fetchImpl, publishes } = fakeBus([
      { type: CODEX_PROMPT, payload: { text: "go" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { client }));

    const reply = published(publishes, "send")[0];
    expect(reply.type).toBe("request.completed");
    expect(reply.payload).toMatchObject({ accepted: true, thread_id: "" });

    const results = published(publishes, "send").filter(
      (e) => e.type === CODEX_RESULT,
    );
    expect(results).toHaveLength(1);
    expect(results[0].payload).toMatchObject({ ok: true, thread_id: "thread-9", final_response: "later" });
  });

  it("sends the turn result to the configured target worker", async () => {
    const thread = new FakeThread([
      [
        { type: "thread.started", thread_id: "thread-3" },
        { type: "item.completed", item: { id: "i1", type: "agent_message", text: "done" } },
        { type: "turn.completed", usage: { input_tokens: 2, output_tokens: 1 } },
      ],
    ]);
    const client = new FakeCodex([thread]);
    const { fetchImpl, publishes } = fakeBus([
      {
        type: CODEX_PROMPT,
        payload: { text: "go", forward_events: true },
        requestId: "req-1",
      },
    ]);

    await run(makeWorker(fetchImpl, { client, resultTarget: "reporter@bus" }));

    const directed = publishes
      .filter((p) => p.body.type === "send")
      .flatMap((p) => p.body.events.map((evt) => ({ evt, targets: p.body.targets })));

    const result = directed.find((d) => d.evt.type === CODEX_RESULT);
    expect(result?.targets).toEqual(["reporter@bus"]);
    expect(result?.evt.payload).toMatchObject({
      ok: true,
      thread_id: "thread-3",
      final_response: "done",
    });

    // forward_events=true also sends each streamed event to the target.
    const forwarded = directed.filter((d) => d.evt.type === CODEX_EVENT);
    expect(forwarded.length).toBeGreaterThan(0);
    expect(forwarded.every((d) => d.targets?.[0] === "reporter@bus")).toBe(true);
  });

  it("summarizes tool parameters and results in codex.event", async () => {
    const thread = new FakeThread([
      [
        {
          type: "item.completed",
          item: {
            id: "i1",
            type: "mcp_tool_call",
            server: "srv",
            tool: "lookup",
            status: "completed",
            arguments: { path: "a.txt" },
            result: { content: [{ type: "text", text: "ok" }] },
          },
        },
        { type: "item.completed", item: { id: "i2", type: "tool_call", tool: "my_tool" } },
        { type: "turn.completed", usage: {} },
      ],
    ]);
    const client = new FakeCodex([thread]);
    const { fetchImpl, publishes } = fakeBus([
      { type: CODEX_PROMPT, payload: { text: "go" }, requestId: "req-1" },
    ]);

    await run(makeWorker(fetchImpl, { client }));

    const events = published(publishes, "broadcast").filter((e) => e.type === CODEX_EVENT);
    const mcp = events.find(
      (e) => (e.payload["item"] as Record<string, unknown>)["type"] === "mcp_tool_call",
    )?.payload["item"] as Record<string, unknown>;
    expect(String(mcp["arguments"])).toContain("a.txt");
    expect(String(mcp["result"])).toContain("ok");

    const toolCall = events.find(
      (e) => (e.payload["item"] as Record<string, unknown>)["type"] === "tool_call",
    )?.payload["item"] as Record<string, unknown>;
    expect(toolCall["tool"]).toBe("my_tool");
  });
});
