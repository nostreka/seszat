import { assert, it } from "@effect/vitest";
import { NodeServices } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  ANTIGRAVITY_DEFAULT_MODEL,
  EnvironmentId,
  MessageId,
  NodeId,
  ProviderInstanceId,
  ProviderSessionId,
  RunAttemptId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
} from "@seszat/contracts";
import type * as EffectAcpSchema from "@seszat/effect-acp/compat";
import type * as AcpSessionRuntime from "@seszat/provider-acp/server/AcpSessionRuntime";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as ProviderHost from "@seszat/provider-core/server/ProviderHost";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import { PULL_REQUEST_LINKING_INSTRUCTIONS } from "@seszat/provider-core/server/runtimeInstructions";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";

import { readSkillForCaller } from "../../mcp/GuidanceResource.ts";
import { McpInvocationContext } from "../../mcp/McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import { ProviderInstanceRegistry } from "../../provider/ProviderInstanceRegistry.ts";
import { ProjectionStoreV2 } from "../ProjectionStore.ts";
import {
  makeAntigravityAdapterV2,
  type AntigravityAdapterV2RuntimeInput,
} from "./AntigravityAdapterV2.ts";

const instanceId = ProviderInstanceId.make("antigravity");
const threadId = ThreadId.make("thread:antigravity-owner");
const modelSelection = { instanceId, model: ANTIGRAVITY_DEFAULT_MODEL };
const basePolicy = {
  cwd: null,
  runtimeMode: "full-access" as const,
  interactionMode: "default" as const,
};

const initializeResult = {
  protocolVersion: 1,
  agentInfo: { name: "agy", version: "1.5.28" },
  agentCapabilities: {
    sessionCapabilities: { resume: {} },
    _meta: { antigravity: { systemPrompt: { append: true } } },
  },
  authMethods: [],
} as unknown as EffectAcpSchema.InitializeResponse;

interface FakeAgy {
  readonly append: string | undefined;
  readonly resumed: Array<string>;
  readonly prompts: Array<string>;
}

// Owner rules must reach agy's system prompt once, follow edits by reopening the same session,
// and leave the session alone when they do not change; each turn must be bound for read_skill.
it.effect(
  "carries owner instructions in agy's system prompt and reopens the session when they change",
  () =>
    Effect.gen(function* () {
      const agys: Array<FakeAgy> = [];
      const started = (sessionId: string): AcpSessionRuntime.AcpSessionRuntimeStartResult => ({
        sessionId,
        initializeResult,
        sessionSetupResult: { sessionId } as never,
        modelConfigId: undefined,
      });
      const makeRuntime = (input: AntigravityAdapterV2RuntimeInput) =>
        Effect.sync(() => {
          const agy: FakeAgy = {
            append: input.sessionSystemPromptAppend,
            resumed: [],
            prompts: [],
          };
          agys.push(agy);
          const ignore = () => Effect.void;
          return {
            handleRequestPermission: ignore,
            handleElicitation: ignore,
            handleMcpConnect: ignore,
            handleMcpMessage: ignore,
            handleMcpDisconnect: ignore,
            handleMcpNotification: ignore,
            handleReadTextFile: ignore,
            handleWriteTextFile: ignore,
            handleCreateTerminal: ignore,
            handleTerminalOutput: ignore,
            handleTerminalWaitForExit: ignore,
            handleTerminalKill: ignore,
            handleTerminalRelease: ignore,
            handleSessionUpdate: ignore,
            handleElicitationComplete: ignore,
            handleUnknownExtRequest: ignore,
            handleUnknownExtNotification: ignore,
            handleExtRequest: ignore,
            handleExtNotification: ignore,
            initialize: () => Effect.succeed(initializeResult),
            start: () => Effect.succeed(started(input.resumeSessionId ?? "agy-session")),
            getEvents: () => Stream.empty,
            drainEvents: Effect.void,
            getModeState: Effect.succeed(undefined),
            getConfigOptions: Effect.succeed([]),
            configOptionChanges: Stream.make([]),
            newSession: () => Effect.succeed(started("agy-other-session")),
            loadSession: (sessionId: string) => Effect.succeed(started(sessionId)),
            resumeSession: (sessionId: string) =>
              Effect.sync(() => {
                agy.resumed.push(sessionId);
                return started(sessionId);
              }),
            forkSession: () => Effect.die("unused"),
            listSessions: () => Effect.succeed({ sessions: [] }),
            closeSession: () => Effect.succeed({}),
            deleteSession: () => Effect.succeed({}),
            listProviders: Effect.succeed({ providers: [] }),
            setProvider: () => Effect.succeed({}),
            disableProvider: () => Effect.succeed({}),
            logout: Effect.succeed({}),
            prompt: (
              payload: { readonly prompt: ReadonlyArray<EffectAcpSchema.ContentBlock> },
              options?: { readonly dispatched?: Deferred.Deferred<void> },
            ) =>
              Effect.gen(function* () {
                agy.prompts.push(
                  payload.prompt
                    .map((block) => (block.type === "text" ? block.text : ""))
                    .join("\n"),
                );
                if (options?.dispatched) yield* Deferred.succeed(options.dispatched, undefined);
                return { stopReason: "end_turn" as const };
              }),
            cancel: Effect.void,
            setMode: () => Effect.succeed({}),
            setSessionModel: () => Effect.succeed({}),
            setConfigOption: () => Effect.succeed({ configOptions: [] }),
            setModel: () => Effect.void,
            request: () => Effect.succeed({}),
            notify: () => Effect.void,
          } as unknown as AcpSessionRuntime.AcpSessionRuntime["Service"];
        });

      const adapter = yield* makeAntigravityAdapterV2({
        instanceId,
        selfInvocation: { command: process.execPath, args: [] } as never,
        makeRuntime,
        withProcess: (_stop, task) => task,
        defaultModel: Effect.succeed(undefined),
      });
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const mcpSession = {
        environmentId: EnvironmentId.make("env:antigravity-test"),
        threadId,
        providerSessionId: "mcp:antigravity-owner",
        providerInstanceId: instanceId,
        endpoint: "http://127.0.0.1/mcp",
        authorizationHeader: "Bearer test",
        browserToolsAvailable: false,
      };
      yield* mcpSessions.set(mcpSession);

      const providerSessionId = ProviderSessionId.make("provider-session:antigravity-owner");
      const rulesA = "## Rules\nAlways answer in Polish.";
      const rulesB = "## Rules\nAlways answer in English.";
      const session = yield* adapter.openSession({
        threadId,
        providerSessionId,
        modelSelection,
        runtimePolicy: { ...basePolicy, ownerInstructions: rulesA },
      });
      const providerThread = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy: { ...basePolicy, ownerInstructions: rulesA },
        providerSessionId,
      });
      assert.equal(agys.length, 1);
      assert.equal(agys[0]?.append, `${rulesA}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`);

      const appThread = idleThreadProjection(liveThreadShell(threadId))
        .thread as OrchestrationV2AppThread;
      let ordinal = 0;
      const runTurn = (
        ownerInstructions: string | undefined,
        ownerLibrary?: ProviderAdapter.ProviderAdapterV2RuntimePolicy["ownerLibrary"],
      ) =>
        Effect.gen(function* () {
          ordinal += 1;
          const turn: ProviderAdapter.ProviderAdapterV2TurnInput = {
            threadId,
            appThread,
            providerThread: providerThread as OrchestrationV2ProviderThread,
            runId: RunId.make(`run:${ordinal}`),
            attemptId: RunAttemptId.make(`attempt:${ordinal}`),
            rootNodeId: NodeId.make(`node:${ordinal}`),
            runOrdinal: ordinal,
            providerTurnOrdinal: ordinal,
            message: {
              messageId: MessageId.make(`message:${ordinal}`),
              text: `Question ${ordinal}`,
              attachments: [],
              createdBy: "user",
              creationSource: "web",
            },
            modelSelection,
            runtimePolicy: {
              ...basePolicy,
              ...(ownerInstructions === undefined ? {} : { ownerInstructions }),
              ...(ownerLibrary === undefined ? {} : { ownerLibrary }),
            },
          };
          yield* session.startTurn(turn);
          // Let the prompt fiber settle and the deferred finalize run.
          yield* TestClock.adjust("10 seconds");
          return turn;
        });

      // Turn 1: the system prompt already carries the rules, so the prompt never repeats them.
      const files: Record<string, string> = { "planning:SKILL.md": "# Planning" };
      const library = (revision: string) => ({
        revision,
        skills: ["planning"],
        readSkill: (skill: string, path?: string) => {
          const content = files[`${skill}:${path ?? "SKILL.md"}`];
          return content === undefined ? Effect.fail("Missing") : Effect.succeed(content);
        },
      });
      const turn1 = yield* runTurn(rulesA, library("rev-1"));
      assert.equal(agys.length, 1);
      assert.equal(agys[0]?.prompts.length, 1);
      assert.notInclude(agys[0]!.prompts[0]!, "Always answer");
      assert.notInclude(agys[0]!.prompts[0]!, "<pull_request_linking>");

      // The ACP turn is bound, so read_skill resolves against its pinned library.
      const read = yield* readSkillForCaller({ skill: "planning" }).pipe(
        Effect.provideService(McpInvocationContext, {
          environmentId: mcpSession.environmentId,
          capabilities: new Set(["orchestration"] as const),
          issuedAt: 0,
          requestNamespace: "test",
          client: undefined,
          thread: {
            threadId,
            providerSessionId: mcpSession.providerSessionId,
            providerInstanceId: instanceId,
          },
        }),
        Effect.provide(
          Layer.mergeAll(
            Layer.mock(ProjectionStoreV2)({
              getThreadRecords: () =>
                Effect.succeed({
                  thread: appThread,
                  runs: [
                    {
                      id: turn1.runId,
                      status: "running",
                      activeAttemptId: turn1.attemptId,
                      providerInstanceId: instanceId,
                    },
                  ],
                } as never),
            }),
            Layer.mock(ProviderInstanceRegistry)({
              getInstance: () =>
                Effect.succeed({
                  snapshot: {
                    getSnapshot: Effect.succeed({
                      driver: "antigravity",
                      applicationOnly: false,
                      enabled: true,
                      installed: true,
                      availability: "available",
                    }),
                  },
                } as never),
            }),
          ),
        ),
      );
      assert.equal(read.content, "# Planning");

      // Turn 2: a skill body edit changes only the library revision, so agy keeps its session.
      files["planning:SKILL.md"] = "# Planning v2";
      yield* runTurn(rulesA, library("rev-2"));
      assert.equal(agys.length, 1);
      assert.equal(agys[0]?.prompts.length, 2);

      // Turn 3: edited rules reopen the same session in a new agy carrying them.
      yield* runTurn(rulesB);
      assert.equal(agys.length, 2);
      assert.equal(agys[1]?.append, `${rulesB}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`);
      assert.deepEqual(agys[1]?.resumed, ["agy-session"]);
      assert.notInclude(agys[1]!.prompts[0]!, "Always answer");

      // Turn 4: a turn without the owner's library (a guest's) reopens it without the rules.
      yield* runTurn(undefined);
      assert.equal(agys.length, 3);
      assert.equal(agys[2]?.append, PULL_REQUEST_LINKING_INSTRUCTIONS);
      assert.deepEqual(agys[2]?.resumed, ["agy-session"]);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        Layer.mergeAll(
          IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
          NodeCrypto.layerSecureRandom,
          McpProviderSessions.layer,
          Layer.succeed(ProviderHost.ProviderHost, {
            paths: {
              cwd: "/tmp",
              baseDir: "/tmp",
              stateDir: "/tmp/seszat-antigravity-test",
              providerStatusCacheDir: "/tmp",
              attachmentsDir: "/tmp/seszat-antigravity-test/attachments",
            },
            resolveAttachmentPath: () => null,
          } as unknown as ProviderHost.ProviderHost["Service"]),
        ).pipe(Layer.provideMerge(NodeServices.layer)),
      ),
    ),
);
