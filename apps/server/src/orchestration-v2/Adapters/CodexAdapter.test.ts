import { assert, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
  type ApplicationAgent,
  type OrchestrationV2AppThread,
} from "@seszat/contracts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { NodeServices } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ServerConfig } from "../../config.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { codexApplicationThreadParams, makeCodexAdapter } from "./CodexAdapter.ts";
import type { CodexAppServerClientFactoryShape } from "./CodexAdapterSupport.ts";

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

// Warm application sessions must reuse one in-memory ephemeral thread across turns and rotate on forceNewNativeThread or manifest change.
it.effect(
  "reuses one ephemeral Codex thread across application turns and rotates on freshContext or manifest change",
  () =>
    Effect.gen(function* () {
      let threadCounter = 0;
      let turnCounter = 0;
      const threadStarts: Array<unknown> = [];
      const unsubscribes: Array<string> = [];
      const turnStarts: Array<Record<string, unknown>> = [];
      const notifHandlers = new Map<string, (payload: unknown) => Effect.Effect<void, unknown>>();

      const clientFactory: CodexAppServerClientFactoryShape = {
        open: () =>
          Effect.succeed({
            raw: {} as never,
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

      // Turn 1: starts fresh ephemeral native thread and completes it so Turn 2 can reuse it.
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
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          Digest.layerWebCrypto,
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          McpProviderSessions.layer,
          ServerConfig.layerTest("/tmp", "/tmp"),
          ServerSettings.layerTest(),
        ).pipe(Layer.provideMerge(NodeServices.layer)),
      ),
    ),
);
