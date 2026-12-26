import { assert, it } from "@effect/vitest";
import {
  CheckpointId,
  CommandId,
  EnvironmentId,
  IsoDateTime,
  LocationId,
  MessageId,
  NodeId,
  NonNegativeInt,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
  type ApplicationAgent,
  type ConversationContextSnapshot,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderTurn,
} from "@seszat/contracts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { NodeServices } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ServerConfig } from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { linkApplicationCodexHome } from "../../provider/Drivers/CodexHomeLayout.ts";
import {
  codexApplicationThreadParams,
  codexMcpStartupFailure,
  makeCodexAppServerProtocolLogger,
  makeCodexAdapter,
} from "./CodexAdapter.ts";
import type { CodexAppServerClientFactoryShape } from "./CodexAdapterSupport.ts";

// Recorded from Codex 0.180.0. Telling someone who never signed in that their sign-in expired is wrong.
it("tells an expired MCP sign-in from one that was never made", () => {
  assert.deepEqual(
    codexMcpStartupFailure({
      error: "The x MCP server requires OAuth reauthentication. Run `codex mcp login x`.",
      failureReason: "reauthenticationRequired",
    }).signIn,
    { signInExpired: true },
  );
  assert.deepEqual(
    codexMcpStartupFailure({
      error: "The x MCP server is not logged in. Run `codex mcp login x`.",
      failureReason: null,
    }).signIn,
    { signInExpired: false },
  );
  assert.isUndefined(codexMcpStartupFailure({ error: "connection closed" }).signIn);
});

// regression: the protocol log kept what an MCP server had answered, secrets included, on disk.
it.effect("keeps an MCP server's own words out of the protocol log", () =>
  Effect.gen(function* () {
    const written: Array<unknown> = [];
    const log = makeCodexAppServerProtocolLogger({
      nativeEventLogger: {
        filePath: "",
        write: (event) => Effect.sync(() => void written.push(event)),
        close: () => Effect.void,
      },
      providerSessionId: ProviderSessionId.make("session"),
    })!;
    yield* log({
      direction: "incoming",
      stage: "decoded",
      payload: {
        method: "mcpServer/startupStatus/updated",
        params: { threadId: "t", name: "x", status: "failed", error: "HTTP 500: password hunter2" },
      },
    });
    const text = JSON.stringify(written);
    assert.include(text, '"status":"failed"');
    assert.notInclude(text, "hunter2");
  }),
);

// Opting into interactive tools must not grant execution or widen other applications' access.
it("keeps web lookups and default-mode questions opt-in for isolated applications", () => {
  const agent = { agentId: "chat", instructions: "Help the user.", tools: [] };
  const input = {
    agent,
    model: "model",
    reasoningEffort: undefined,
    cwd: null,
    mcpServers: [],
    pluginIds: [],
  };
  assert.include(codexApplicationThreadParams(input).config, {
    web_search: "disabled",
    "tools.experimental_request_user_input.enabled": false,
  });
  const thread = codexApplicationThreadParams({
    ...input,
    agent: { ...agent, webSearch: true, requestUserInput: true },
  });
  assert.include(thread.config, {
    web_search: "live",
    "tools.experimental_request_user_input.enabled": true,
    "features.default_mode_request_user_input": true,
    "features.shell_tool": false,
    "features.browser_use": false,
  });
  assert.deepEqual(thread.environments, []);
  assert.equal(thread.sandbox, "read-only");
  assert.equal(thread.developerInstructions, agent.instructions);
});

const testLayer = Layer.mergeAll(
  Digest.layerWebCrypto,
  IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
  McpProviderSessions.layer,
  ServerConfig.layerTest("/tmp", "/tmp"),
  ServerSettings.layerTest(),
).pipe(Layer.provideMerge(NodeServices.layer));

const startApplicationTurn = Effect.gen(function* () {
  const interrupts: unknown[] = [];
  const terminals = new Set<string>();
  let threadCounter = 0;
  let turnCounter = 0;
  const threadStarts: Array<unknown> = [];
  const unsubscribes: Array<string> = [];
  const turnStarts: Array<Record<string, unknown>> = [];
  const notifHandlers = new Map<string, (payload: unknown) => Effect.Effect<void, unknown>>();

  const clientFactory: CodexAppServerClientFactoryShape = {
    open: () =>
      Effect.succeed({
        raw: {
          request: (method: string, input: { threadId: string; processId: string }) =>
            Effect.sync(() => {
              assert.equal(input.threadId, "native-app-1");
              if (method === "thread/backgroundTerminals/list")
                return {
                  data: [...terminals].map((processId) => ({ processId })),
                  nextCursor: null,
                };
              assert.equal(method, "thread/backgroundTerminals/terminate");
              return { terminated: terminals.delete(input.processId) };
            }),
        } as never,
        awaitTermination: Effect.never,
        notify: () => Effect.void,
        handleServerRequest: () => Effect.void,
        handleServerNotification: (method, handler) =>
          Effect.sync(() => {
            notifHandlers.set(method, handler as never);
          }),
        handleUnknownServerRequest: () => Effect.void,
        handleUnknownServerNotification: () => Effect.void,
        request: ((method: string, params: Record<string, unknown>) =>
          Effect.gen(function* () {
            if (method === "turn/interrupt") interrupts.push(params);
            if (method === "initialize") {
              return {
                userAgent: "seszat/0.177.4",
                codexHome: "/tmp",
                platformFamily: "unix",
                platformOs: "linux",
              };
            }
            if (method === "config/read") return { config: {} };
            if (method === "plugin/installed") return { marketplaces: [] };
            if (method === "thread/start") {
              threadStarts.push(params);
              return {
                thread: { id: `native-app-${++threadCounter}`, preview: "", ephemeral: true },
                instructionSources: [],
              };
            }
            if (method === "thread/unsubscribe") {
              unsubscribes.push(String(params.threadId));
              return { status: "unsubscribed" };
            }
            if (method === "turn/start") {
              turnStarts.push(params);
              return {
                turn: {
                  id: `turn-${++turnCounter}`,
                  status: "inProgress",
                  startedAt: 1,
                  items: [],
                },
              };
            }
            return {};
          })) as never,
      }),
  };

  const instanceId = ProviderInstanceId.make("codex-app");
  const threadId = ThreadId.make("thread-tet");
  const agent: ApplicationAgent = {
    agentId: "tet",
    turnContext: "application",
    idleTimeoutMs: 45 * 60 * 1_000,
    instructions: "You are Tet.",
    tools: [],
  };
  const providerSessionId = ProviderSessionId.make("provider-session:app:codex-app:sess");
  const modelSelection = { instanceId, model: "gpt-6.3-astra" };
  const runtimePolicy = {
    cwd: null,
    runtimeMode: "approval-required" as const,
    interactionMode: "default" as const,
    applicationAgent: agent,
  };
  const adapter = yield* makeCodexAdapter({
    sampleUsage: { record: () => Effect.void },
    instanceId,
    settings: {
      enabled: true,
      setupMode: "existing",
      binaryPath: "codex",
      homePath: "",
      shadowHomePath: "",
      launchArgs: "",
      customModels: [],
    },
    environment: {},
    clientFactory,
    digest: yield* Digest.Digest,
    fileSystem: yield* FileSystem.FileSystem,
    idAllocator: yield* IdAllocator.IdAllocatorV2,
    serverConfig: yield* ServerConfig,
  });
  const session = yield* adapter.openSession({
    threadId,
    providerSessionId,
    modelSelection,
    runtimePolicy,
  });
  assert.equal(session.idleTimeoutMs, 45 * 60 * 1_000);

  const appThread = { id: threadId, title: "Tet" } as OrchestrationV2AppThread;

  const t1 = yield* session.ensureThread({
    threadId,
    title: "Tet",
    modelSelection,
    runtimePolicy,
    providerSessionId,
  });
  assert.equal(t1.nativeThreadRef?.nativeId, "native-app-1");
  yield* session.startTurn({
    threadId,
    appThread,
    providerThread: t1,
    runId: RunId.make("run-1"),
    attemptId: RunAttemptId.make("att-1"),
    rootNodeId: NodeId.make("node-1"),
    runOrdinal: 1,
    providerTurnOrdinal: 1,
    message: {
      messageId: MessageId.make("msg-1"),
      text: "Pierwsze pytanie",
      attachments: [],
      createdBy: "user",
      creationSource: "sdk",
    },
    modelSelection,
    runtimePolicy: {
      ...runtimePolicy,
      localGuidance: {
        revision: "application",
        preview: "fresh-prefix",
        skills: [],
        readSkill: () => undefined,
      },
    },
  });
  return {
    session,
    terminals,
    notifHandlers,
    interrupts,
    threadId,
    modelSelection,
    runtimePolicy,
    providerSessionId,
    t1,
    threadStarts,
    appThread,
    turnStarts,
    agent,
    unsubscribes,
  };
});

// A stale selection or one from a different thread must never stop a sibling or a new turn.
it.effect("stops a single settled Codex command without a listener", () =>
  Effect.gen(function* () {
    const {
      session,
      terminals,
      notifHandlers,
      threadId,
      appThread,
      t1,
      modelSelection,
      runtimePolicy,
      interrupts,
    } = yield* startApplicationTurn;
    for (const id of ["a", "b"]) {
      terminals.add("terminal-" + id);
      yield* notifHandlers.get("item/started")!({
        threadId: "native-app-1",
        turnId: "turn-1",
        startedAtMs: 1200,
        item: {
          type: "commandExecution",
          id,
          command: "sleep 30",
          status: "inProgress",
          processId: "terminal-" + id,
          cwd: "/tmp",
          commandActions: [],
        },
      });
    }
    yield* notifHandlers.get("turn/completed")!({
      threadId: "native-app-1",
      turn: { id: "turn-1", status: "completed", items: [], error: null },
    });
    const target = { threadId, runId: RunId.make("run-1"), taskId: "a", action: "stop" } as const;
    const command = session.backgroundCommand!;
    assert.equal((yield* command(target)).status, "stopped");
    const events = yield* session.events.pipe(
      Stream.takeUntil(
        (event) => event.type === "turn_item.updated" && event.turnItem.status === "cancelled",
      ),
      Stream.runCollect,
    );
    assert.isTrue(
      events.some(
        (event) =>
          event.type === "turn_item.updated" &&
          event.turnItem.status === "cancelled" &&
          event.turnItem.nativeItemRef?.nativeId === "a",
      ),
    );
    yield* session.startTurn({
      threadId,
      appThread,
      providerThread: t1,
      runId: RunId.make("run-2"),
      attemptId: RunAttemptId.make("att-2"),
      rootNodeId: NodeId.make("node-2"),
      runOrdinal: 2,
      providerTurnOrdinal: 2,
      modelSelection,
      runtimePolicy,
      message: {
        messageId: MessageId.make("msg-2"),
        text: "Next",
        attachments: [],
        createdBy: "user",
        creationSource: "sdk",
      },
    });
    assert.equal((yield* command(target)).status, "finished");
    assert.equal(
      (yield* command({ ...target, taskId: "b", threadId: ThreadId.make("other") })).status,
      "finished",
    );
    assert.equal((yield* command({ ...target, taskId: "b", action: "inspect" })).status, "running");
    assert.deepEqual([...terminals], ["terminal-b"]);
    assert.deepEqual(interrupts, []);
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// A person's global AGENTS.md must neither reach an application agent nor stop it from starting.
it.effect("runs an application agent beside a global AGENTS.md with the same sign-in", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const home = yield* fs.makeTempDirectoryScoped();
    yield* fs.writeFileString(`${home}/config.toml`, "");
    assert.isUndefined(yield* linkApplicationCodexHome(home));
    yield* fs.writeFileString(`${home}/AGENTS.md`, "Coding rules");
    const linked = yield* linkApplicationCodexHome(home);
    assert.isFalse(yield* fs.exists(`${linked}/AGENTS.md`));
    assert.isTrue(yield* fs.exists(`${linked}/config.toml`));
    // A sign-in from either side is one sign-in.
    yield* fs.writeFileString(`${linked}/auth.json`, "{}");
    assert.equal(yield* fs.readFileString(`${home}/auth.json`), "{}");
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// A compaction estimate must not hide a full-size next request or let the turn compact forever.
it.effect("stops only when the first sample after compaction has not shrunk", () =>
  Effect.gen(function* () {
    const { session, notifHandlers, interrupts } = yield* startApplicationTurn;
    const turn = { threadId: "native-app-1", turnId: "turn-1" };
    const compact = (id: string) =>
      notifHandlers.get("item/completed")!({
        ...turn,
        item: { type: "contextCompaction", id },
        completedAtMs: 2000,
      });
    let cumulative = 0;
    const sample = (inputTokens: number, estimate = false) => {
      if (!estimate) cumulative += inputTokens;
      const last = {
        inputTokens,
        cachedInputTokens: 0,
        outputTokens: estimate ? 0 : 10,
        reasoningOutputTokens: 0,
        totalTokens: inputTokens + (estimate ? 0 : 10),
      };
      return notifHandlers.get("thread/tokenUsage/updated")!({
        ...turn,
        tokenUsage: {
          last,
          total: { ...last, inputTokens: cumulative },
          modelContextWindow: 258_400,
        },
      });
    };
    yield* sample(246_238);
    yield* compact("good");
    yield* sample(49_000);
    yield* sample(246_238);
    yield* compact("bad");
    yield* sample(49_000, true);
    yield* sample(250_248);
    const events = yield* session.events.pipe(
      Stream.takeUntil((event) => event.type === "turn.terminal"),
      Stream.runCollect,
    );
    yield* Effect.yieldNow;
    assert.deepEqual(interrupts, [turn]);
    const items = events.flatMap((event) =>
      event.type === "turn_item.updated" ? [event.turnItem] : [],
    );
    assert.deepEqual(
      items.map((item) => item.status),
      ["completed", "completed", "failed"],
    );
    assert.equal(items[1]?.id, items[2]?.id);
    assert.equal(items[2]?.title, "Context compaction had no effect");
    const terminal = events.find((event) => event.type === "turn.terminal");
    assert.equal(terminal?.status, "failed");
    assert.include(terminal?.failure?.message, "250248");
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// Warm application sessions must reuse one in-memory ephemeral thread across turns and rotate on forceNewNativeThread or manifest change.
it.effect(
  "reuses one ephemeral Codex thread across application turns and rotates on freshContext or manifest change",
  () =>
    Effect.gen(function* () {
      const {
        session,
        notifHandlers,
        threadId,
        modelSelection,
        runtimePolicy,
        providerSessionId,
        t1,
        threadStarts,
        appThread,
        turnStarts,
        agent,
        unsubscribes,
      } = yield* startApplicationTurn;
      const onCompleted = notifHandlers.get("turn/completed")!;
      yield* onCompleted({
        threadId: "native-app-1",
        turn: { id: "turn-1", status: "completed", items: [], error: null },
      });

      // Turn 2: reuses the warm ephemeral native thread and uses personal_guidance_tail.
      const t2 = yield* session.ensureThread({
        threadId,
        title: "Tet",
        modelSelection,
        runtimePolicy,
        providerSessionId,
        existingProviderThread: t1,
      });
      assert.equal(t2.nativeThreadRef?.nativeId, "native-app-1");
      assert.equal(threadStarts.length, 1);
      yield* session.startTurn({
        threadId,
        appThread,
        providerThread: t2,
        runId: RunId.make("run-2"),
        attemptId: RunAttemptId.make("att-2"),
        rootNodeId: NodeId.make("node-2"),
        runOrdinal: 2,
        providerTurnOrdinal: 2,
        message: {
          messageId: MessageId.make("msg-2"),
          text: "Drugie pytanie",
          attachments: [],
          createdBy: "user",
          creationSource: "sdk",
        },
        modelSelection,
        runtimePolicy: {
          ...runtimePolicy,
          localGuidance: {
            revision: "application",
            preview: "delta-only",
            warmTail: true,
            skills: [],
            readSkill: () => undefined,
          },
        },
      });
      yield* onCompleted({
        threadId: "native-app-1",
        turn: { id: "turn-2", status: "completed", items: [], error: null },
      });
      assert.deepEqual(turnStarts[1]?.additionalContext, {
        personal_guidance_tail: { kind: "untrusted", value: "delta-only" },
      });

      // Turn 3: manifest change must not reuse the warm thread, even with hasCompletedTurn=true.
      const t3 = yield* session.ensureThread({
        threadId,
        title: "Tet",
        modelSelection,
        runtimePolicy: {
          ...runtimePolicy,
          applicationAgent: { ...agent, instructions: "You are Tet v2." },
        },
        providerSessionId,
        existingProviderThread: t2,
      });
      assert.equal(t3.nativeThreadRef?.nativeId, "native-app-2");
      assert.deepEqual(unsubscribes, ["native-app-1"]);

      // Turn 4: forceNewNativeThread unsubscribes the current ephemeral thread and starts a new one.
      const t4 = yield* session.ensureThread({
        threadId,
        title: "Tet",
        modelSelection,
        runtimePolicy,
        providerSessionId,
        existingProviderThread: t3,
        forceNewNativeThread: true,
      });
      assert.equal(t4.nativeThreadRef?.nativeId, "native-app-3");
      assert.deepEqual(unsubscribes, ["native-app-1", "native-app-2"]);
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

const makeLocationSnapshot = (input: {
  readonly threadId: ThreadId;
  readonly revision: number;
  readonly locations: ReadonlyArray<{
    readonly id: string;
    readonly cwd: string;
    readonly role: "reference" | "working";
    readonly instructions: ReadonlyArray<{
      readonly sourcePath: string;
      readonly scopePath: string;
      readonly content: string;
    }>;
  }>;
}): ConversationContextSnapshot => ({
  threadId: input.threadId,
  revision: NonNegativeInt.make(input.revision),
  createdAt: IsoDateTime.make("2026-12-25T20:00:00.000Z"),
  executionCwd: TrimmedNonEmptyString.make("/tmp/scratch"),
  locations: input.locations.map((entry) => ({
    attachmentId: CommandId.make(`attach:${entry.id}`),
    location: {
      id: LocationId.make(entry.id),
      environmentId: EnvironmentId.make("env:local"),
      kind: "directory",
      cwd: TrimmedNonEmptyString.make(entry.cwd),
      directoryIdentity: TrimmedNonEmptyString.make(`dir:${entry.cwd}`),
      gitDirectory: null,
      gitCommonDirectory: null,
      gitCommonDirectoryIdentity: null,
      registeredAt: IsoDateTime.make("2026-12-25T20:00:00.000Z"),
    },
    role: entry.role,
    baselineId: null,
    instructions: entry.instructions.map((instruction) => ({
      sourcePath: TrimmedNonEmptyString.make(instruction.sourcePath),
      scopePath: TrimmedNonEmptyString.make(instruction.scopePath),
      content: instruction.content,
      kind: "agents",
      paths: [],
      importedFrom: null,
    })),
  })),
});

const makeLocationCodexHarness = Effect.gen(function* () {
  let threadCounter = 0;
  let turnCounter = 0;
  const turnStarts: Array<Record<string, unknown>> = [];
  const resumes: Array<Record<string, unknown>> = [];
  const unsubscribes: Array<string> = [];
  const notifHandlers = new Map<
    string,
    Array<(payload: unknown) => Effect.Effect<void, unknown>>
  >();

  const emitNotification = (method: string, payload: unknown) =>
    Effect.forEach(notifHandlers.get(method) ?? [], (handler) => handler(payload), {
      discard: true,
    });

  const clientFactory: CodexAppServerClientFactoryShape = {
    open: () =>
      Effect.succeed({
        raw: {
          request: (method: string, params: Record<string, unknown>) =>
            Effect.sync(() => {
              if (method === "thread/resume") {
                resumes.push(params);
                return {
                  thread: {
                    id: String(params.threadId),
                    preview: "",
                    updatedAt: 2000,
                    turns: [],
                  },
                };
              }
              if (method === "thread/read") {
                return {
                  thread: {
                    id: String(params.threadId),
                    preview: "",
                    updatedAt: 2000,
                    historyMode: "paginated",
                    turns: [],
                  },
                };
              }
              return {};
            }),
        } as never,
        awaitTermination: Effect.never,
        notify: () => Effect.void,
        handleServerRequest: () => Effect.void,
        handleServerNotification: (method, handler) =>
          Effect.sync(() => {
            const list = notifHandlers.get(method) ?? [];
            list.push(handler as never);
            notifHandlers.set(method, list);
          }),
        handleUnknownServerRequest: () => Effect.void,
        handleUnknownServerNotification: () => Effect.void,
        request: ((method: string, params: Record<string, unknown>) =>
          Effect.gen(function* () {
            if (method === "initialize") {
              return {
                userAgent: "seszat/0.180.0",
                codexHome: "/tmp",
                platformFamily: "unix",
                platformOs: "linux",
              };
            }
            if (method === "config/read") return { config: {} };
            if (method === "plugin/installed") return { marketplaces: [] };
            if (method === "thread/start") {
              return {
                thread: {
                  id: `native-loc-${++threadCounter}`,
                  preview: "",
                  updatedAt: 1000,
                },
                instructionSources: [],
              };
            }
            if (method === "thread/unsubscribe") {
              unsubscribes.push(String(params.threadId));
              return { status: "unsubscribed" };
            }
            if (method === "thread/turns/list") {
              return {
                data: [{ id: "turn-4" }],
                nextCursor: null,
              };
            }
            if (method === "thread/revert" || method === "thread/rollback") {
              return {
                thread: {
                  id: String(params.threadId),
                  preview: "",
                  updatedAt: 3000,
                  turns: [],
                },
              };
            }
            if (method === "thread/compact/start") {
              return {};
            }
            if (method === "turn/start") {
              turnStarts.push(params);
              return {
                turn: {
                  id: `turn-${++turnCounter}`,
                  status: "inProgress",
                  startedAt: 1,
                  items: [],
                },
              };
            }
            return {};
          })) as never,
      }),
  };

  const instanceId = ProviderInstanceId.make("codex");
  const threadId = ThreadId.make("thread-loc");
  const providerSessionId = ProviderSessionId.make("session-loc");
  const modelSelection = {
    instanceId,
    model: "gpt-6.3-astra",
  };
  const baseRuntimePolicy = {
    cwd: "/tmp/scratch",
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
  };
  const appThread = {
    id: threadId,
    title: "Location resume test",
    workspaceRoot: "/tmp/scratch",
  } as unknown as OrchestrationV2AppThread;
  const adapter = yield* makeCodexAdapter({
    sampleUsage: { record: () => Effect.void },
    instanceId,
    settings: {
      enabled: true,
      setupMode: "existing",
      binaryPath: "codex",
      homePath: "",
      shadowHomePath: "",
      launchArgs: "",
      customModels: [],
    },
    environment: {},
    clientFactory,
    digest: yield* Digest.Digest,
    fileSystem: yield* FileSystem.FileSystem,
    idAllocator: yield* IdAllocator.IdAllocatorV2,
    serverConfig: yield* ServerConfig,
  });
  const session = yield* adapter.openSession({
    threadId,
    providerSessionId,
    modelSelection,
    runtimePolicy: baseRuntimePolicy,
  });

  const turnInputText = (index: number) => {
    const input = turnStarts[index]?.input as ReadonlyArray<{ readonly text?: string }> | undefined;
    return input?.map((part) => part.text ?? "").join("\n") ?? "";
  };

  const startTurn = (input: {
    readonly providerThread: Parameters<typeof session.startTurn>[0]["providerThread"];
    readonly ordinal: number;
    readonly text: string;
    readonly locationContext: ConversationContextSnapshot;
  }) =>
    session.startTurn({
      threadId,
      appThread,
      providerThread: input.providerThread,
      runId: RunId.make(`run-${input.ordinal}`),
      attemptId: RunAttemptId.make(`att-${input.ordinal}`),
      rootNodeId: NodeId.make(`node-${input.ordinal}`),
      runOrdinal: input.ordinal,
      providerTurnOrdinal: input.ordinal,
      modelSelection,
      runtimePolicy: {
        ...baseRuntimePolicy,
        locationContext: input.locationContext,
      },
      message: {
        messageId: MessageId.make(`msg-${input.ordinal}`),
        text: input.text,
        attachments: [],
        createdBy: "user",
        creationSource: "sdk",
      },
    });

  return {
    session,
    threadId,
    providerSessionId,
    modelSelection,
    appThread,
    turnStarts,
    resumes,
    unsubscribes,
    emitNotification,
    turnInputText,
    startTurn,
  };
});

// Regression for seszat#zc8m: thread/closed + thread/resume keeps rollout history, so unchanged
// location instructions must not be re-prepended on every resume, while changes, detachments,
// compaction, revert, dropped prompts, and cold re-entry still deliver what the model needs.
it.effect(
  "skips unchanged location instructions across repeated Codex unload/resume cycles and delivers updates",
  () =>
    Effect.gen(function* () {
      const h = yield* makeLocationCodexHarness;
      const rev1 = makeLocationSnapshot({
        threadId: h.threadId,
        revision: 1,
        locations: [
          {
            id: "loc-a",
            cwd: "/repos/a",
            role: "reference",
            instructions: [
              {
                sourcePath: "/repos/a/AGENTS.md",
                scopePath: "/repos/a",
                content: "Repo A canonical rule",
              },
            ],
          },
        ],
      });
      const rev2 = makeLocationSnapshot({
        threadId: h.threadId,
        revision: 2,
        locations: [
          {
            id: "loc-a",
            cwd: "/repos/a",
            role: "reference",
            instructions: [
              {
                sourcePath: "/repos/a/AGENTS.md",
                scopePath: "/repos/a",
                content: "Repo A canonical rule",
              },
            ],
          },
          {
            id: "loc-b",
            cwd: "/repos/b",
            role: "working",
            instructions: [
              {
                sourcePath: "/repos/b/AGENTS.md",
                scopePath: "/repos/b",
                content: "Repo B new rule",
              },
            ],
          },
        ],
      });
      const rev3 = makeLocationSnapshot({
        threadId: h.threadId,
        revision: 3,
        locations: [
          {
            id: "loc-a",
            cwd: "/repos/a",
            role: "reference",
            instructions: [
              {
                sourcePath: "/repos/a/AGENTS.md",
                scopePath: "/repos/a",
                content: "Repo A updated rule",
              },
            ],
          },
        ],
      });

      const thread = yield* h.session.ensureThread({
        threadId: h.threadId,
        title: "Location resume test",
        modelSelection: h.modelSelection,
        runtimePolicy: {
          cwd: "/tmp/scratch",
          runtimeMode: "full-access",
          interactionMode: "default",
          locationContext: rev1,
        },
        providerSessionId: h.providerSessionId,
      });
      const nativeId = thread.nativeThreadRef!.nativeId;

      // Turn 1: fresh thread receives full rev 1 instructions.
      yield* h.startTurn({
        providerThread: thread,
        ordinal: 1,
        text: "First",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-1",
          status: "completed",
          items: [{ type: "userMessage", id: "u1", content: [] }],
          error: null,
        },
      });
      assert.include(h.turnInputText(0), "Current conversation locations (revision 1).");
      assert.include(h.turnInputText(0), "Repo A canonical rule");

      // Unload + resume #1 with unchanged rev 1: no duplicate instructions.
      yield* h.session.unloadThread!({ providerThread: thread });
      yield* h.emitNotification("thread/closed", { threadId: nativeId });
      const resumed1 = yield* h.session.resumeThread!({
        threadId: h.threadId,
        providerThread: thread,
        modelSelection: h.modelSelection,
        runtimePolicy: {
          cwd: "/tmp/scratch",
          runtimeMode: "full-access",
          interactionMode: "default",
          locationContext: rev1,
        },
      });
      assert.equal(
        yield* h.session.getLocationContextText!({
          providerThread: resumed1,
          runtimePolicy: {
            cwd: "/tmp/scratch",
            runtimeMode: "full-access",
            interactionMode: "default",
            locationContext: rev1,
          },
          modelSelection: h.modelSelection,
          appThread: h.appThread,
        }),
        "",
      );
      yield* h.startTurn({
        providerThread: resumed1,
        ordinal: 2,
        text: "Second",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-2",
          status: "completed",
          items: [{ type: "userMessage", id: "u2", content: [] }],
          error: null,
        },
      });
      assert.equal(h.turnInputText(1), "Second");

      // Unload + resume #2 with unchanged rev 1: still no duplicate instructions.
      yield* h.session.unloadThread!({ providerThread: resumed1 });
      yield* h.emitNotification("thread/closed", { threadId: nativeId });
      const resumed2 = yield* h.session.resumeThread!({
        threadId: h.threadId,
        providerThread: resumed1,
        modelSelection: h.modelSelection,
        runtimePolicy: {
          cwd: "/tmp/scratch",
          runtimeMode: "full-access",
          interactionMode: "default",
          locationContext: rev1,
        },
      });
      yield* h.startTurn({
        providerThread: resumed2,
        ordinal: 3,
        text: "Third",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-3",
          status: "completed",
          items: [{ type: "userMessage", id: "u3", content: [] }],
          error: null,
        },
      });
      assert.equal(h.turnInputText(2), "Third");
      assert.equal(h.resumes.length, 2);

      // Rev 2 after resume: newly attached location arrives, unchanged Repo A body is referenced.
      yield* h.startTurn({
        providerThread: resumed2,
        ordinal: 4,
        text: "Fourth",
        locationContext: rev2,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-4",
          status: "completed",
          items: [{ type: "userMessage", id: "u4", content: [] }],
          error: null,
        },
      });
      assert.include(h.turnInputText(3), "Current conversation locations (revision 2).");
      assert.include(h.turnInputText(3), "Repo B new rule");
      assert.notInclude(h.turnInputText(3), "Repo A canonical rule");
      assert.include(
        h.turnInputText(3),
        "Instruction text is unchanged from the previously supplied",
      );

      // Rev 3: changed instructions arrive and detached Repo B is no longer attached.
      yield* h.startTurn({
        providerThread: resumed2,
        ordinal: 5,
        text: "Fifth",
        locationContext: rev3,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-5",
          status: "completed",
          items: [{ type: "userMessage", id: "u5", content: [] }],
          error: null,
        },
      });
      assert.include(h.turnInputText(4), "Current conversation locations (revision 3).");
      assert.include(h.turnInputText(4), "Repo A updated rule");
      assert.include(
        h.turnInputText(4),
        "This snapshot replaces the previously attached location scope.",
      );
      assert.notInclude(h.turnInputText(4), "Location loc-b:");
      assert.notInclude(h.turnInputText(4), "Repo B new rule");
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

it.effect(
  "restores full location instructions after compaction, revert, dropped prompt, or cold re-entry",
  () =>
    Effect.gen(function* () {
      const h = yield* makeLocationCodexHarness;
      const rev1 = makeLocationSnapshot({
        threadId: h.threadId,
        revision: 1,
        locations: [
          {
            id: "loc-a",
            cwd: "/repos/a",
            role: "reference",
            instructions: [
              {
                sourcePath: "/repos/a/AGENTS.md",
                scopePath: "/repos/a",
                content: "Repo A canonical rule",
              },
            ],
          },
        ],
      });

      const thread = yield* h.session.ensureThread({
        threadId: h.threadId,
        title: "Location restore test",
        modelSelection: h.modelSelection,
        runtimePolicy: {
          cwd: "/tmp/scratch",
          runtimeMode: "full-access",
          interactionMode: "default",
          locationContext: rev1,
        },
        providerSessionId: h.providerSessionId,
      });
      const nativeId = thread.nativeThreadRef!.nativeId;

      // Turn 1 interrupted before Codex records the userMessage (promptDropped): next turn must resend.
      yield* h.startTurn({
        providerThread: thread,
        ordinal: 1,
        text: "Dropped",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: { id: "turn-1", status: "interrupted", items: [], error: null },
      });
      assert.include(h.turnInputText(0), "Repo A canonical rule");

      // Turn 2 failed before Codex records the userMessage: next turn must also resend.
      yield* h.startTurn({
        providerThread: thread,
        ordinal: 2,
        text: "Failed before recording",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: { id: "turn-2", status: "failed", items: [], error: { message: "boom" } },
      });
      assert.include(h.turnInputText(1), "Repo A canonical rule");

      yield* h.startTurn({
        providerThread: thread,
        ordinal: 3,
        text: "Retry after drop and failure",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-3",
          status: "completed",
          items: [{ type: "userMessage", id: "u3", content: [] }],
          error: null,
        },
      });
      assert.include(h.turnInputText(2), "Repo A canonical rule");

      // Compaction clears applied state, so full instructions return on the next turn.
      yield* h.emitNotification("item/completed", {
        threadId: nativeId,
        turnId: "turn-3",
        item: { type: "contextCompaction", id: "cmp-1" },
      });
      yield* h.startTurn({
        providerThread: thread,
        ordinal: 4,
        text: "After compaction",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-4",
          status: "completed",
          items: [{ type: "userMessage", id: "u4", content: [] }],
          error: null,
        },
      });
      assert.include(h.turnInputText(3), "Repo A canonical rule");

      // Revert (rollbackThread) clears applied state, so full instructions return on the next turn.
      yield* h.session.rollbackThread!({
        providerThread: thread,
        target: {
          type: "thread_start",
          checkpointId: CheckpointId.make("ckpt-0"),
          appRunOrdinal: 0,
        },
        providerThreadTurns: [
          {
            id: ProviderTurnId.make("pturn-4"),
            providerThreadId: thread.id,
            status: "completed",
            nativeTurnRef: { driver: "codex", nativeId: "turn-4", strength: "strong" },
          } as unknown as OrchestrationV2ProviderTurn,
        ],
      });
      yield* h.startTurn({
        providerThread: thread,
        ordinal: 5,
        text: "After revert",
        locationContext: rev1,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-5",
          status: "completed",
          items: [{ type: "userMessage", id: "u5", content: [] }],
          error: null,
        },
      });
      assert.include(h.turnInputText(4), "Repo A canonical rule");

      // Cold re-entry (fresh adapter session with no confirmation) must not silently omit instructions.
      const cold = yield* makeLocationCodexHarness;
      const coldResumed = yield* cold.session.resumeThread!({
        threadId: cold.threadId,
        providerThread: thread,
        modelSelection: cold.modelSelection,
        runtimePolicy: {
          cwd: "/tmp/scratch",
          runtimeMode: "full-access",
          interactionMode: "default",
          locationContext: rev1,
        },
      });
      yield* cold.startTurn({
        providerThread: coldResumed,
        ordinal: 1,
        text: "Cold resume",
        locationContext: rev1,
      });
      assert.include(cold.turnInputText(0), "Repo A canonical rule");
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// A completed seszat_location_change tool call does not guarantee model visibility (e.g. Codex
// Code Mode can trim or discard tool output), so the next turn still delivers the new revision
// once, and later unload/resume cycles skip it.
it.effect(
  "delivers a new revision once after seszat_location_change and skips it on later resumes",
  () =>
    Effect.gen(function* () {
      const h = yield* makeLocationCodexHarness;
      const rev1 = makeLocationSnapshot({
        threadId: h.threadId,
        revision: 1,
        locations: [],
      });
      const rev2 = makeLocationSnapshot({
        threadId: h.threadId,
        revision: 2,
        locations: [
          {
            id: "loc-a",
            cwd: "/repos/a",
            role: "working",
            instructions: [
              {
                sourcePath: "/repos/a/AGENTS.md",
                scopePath: "/repos/a",
                content: "Repo A tool-delivered rule",
              },
            ],
          },
        ],
      });

      const thread = yield* h.session.ensureThread({
        threadId: h.threadId,
        title: "Location tool delivery test",
        modelSelection: h.modelSelection,
        runtimePolicy: {
          cwd: "/tmp/scratch",
          runtimeMode: "full-access",
          interactionMode: "default",
          locationContext: rev1,
        },
        providerSessionId: h.providerSessionId,
      });
      const nativeId = thread.nativeThreadRef!.nativeId;

      yield* h.startTurn({
        providerThread: thread,
        ordinal: 1,
        text: "Attach repo A",
        locationContext: rev1,
      });
      yield* h.emitNotification("item/completed", {
        threadId: nativeId,
        turnId: "turn-1",
        item: {
          type: "mcpToolCall",
          id: "mcp-1",
          server: "seszat",
          tool: "seszat_location_change",
          status: "completed",
          arguments: { clientRequestId: "req-1", change: { type: "attach" } },
          result: {
            structuredContent: {
              status: "ready",
              threadId: h.threadId,
              contextRevision: 2,
              context: "Current conversation locations (revision 2).\n\nRepo A tool-delivered rule",
            },
          },
          error: null,
        },
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-1",
          status: "completed",
          items: [{ type: "userMessage", id: "u1", content: [] }],
          error: null,
        },
      });

      // Turn 2 must still deliver rev 2 because the tool output is not confirmed model-visible.
      yield* h.startTurn({
        providerThread: thread,
        ordinal: 2,
        text: "Continue with repo A",
        locationContext: rev2,
      });
      yield* h.emitNotification("turn/completed", {
        threadId: nativeId,
        turn: {
          id: "turn-2",
          status: "completed",
          items: [{ type: "userMessage", id: "u2", content: [] }],
          error: null,
        },
      });
      assert.include(h.turnInputText(1), "Current conversation locations (revision 2).");
      assert.include(h.turnInputText(1), "Repo A tool-delivered rule");

      // Once Turn 2 delivers rev 2, unload + resume skips it.
      yield* h.session.unloadThread!({ providerThread: thread });
      yield* h.emitNotification("thread/closed", { threadId: nativeId });
      const resumed = yield* h.session.resumeThread!({
        threadId: h.threadId,
        providerThread: thread,
        modelSelection: h.modelSelection,
        runtimePolicy: {
          cwd: "/tmp/scratch",
          runtimeMode: "full-access",
          interactionMode: "default",
          locationContext: rev2,
        },
      });
      yield* h.startTurn({
        providerThread: resumed,
        ordinal: 3,
        text: "After resume",
        locationContext: rev2,
      });
      assert.equal(h.turnInputText(2), "After resume");
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
);
