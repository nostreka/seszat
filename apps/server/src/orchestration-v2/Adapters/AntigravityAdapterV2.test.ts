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
import * as EffectAcpErrors from "@seszat/effect-acp/errors";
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
const rulesA = "## Rules\nAlways answer in Polish.";
const rulesB = "## Rules\nAlways answer in English.";
const rulesC = "## Rules\nAlways answer in German.";
const withRules = (rules: string) => `${rules}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`;

interface FakeAgy {
  readonly append: string | undefined;
  readonly resumed: Array<string>;
  readonly prompts: Array<string>;
  failNextResume: boolean;
  onUpdate?: (notification: EffectAcpSchema.SessionNotification) => Effect.Effect<void, unknown>;
}

type OwnerLibrary = ProviderAdapter.ProviderAdapterV2RuntimePolicy["ownerLibrary"];

/** A Seszat thread on a stubbed `agy acp` whose runtimes record what each one was started with. */
const harness = Effect.fn(function* (appendsSystemPrompt: boolean) {
  const initializeResult = {
    protocolVersion: 1,
    agentInfo: { name: "agy", version: "1.5.28" },
    agentCapabilities: {
      sessionCapabilities: { resume: {} },
      ...(appendsSystemPrompt
        ? { _meta: { antigravity: { systemPrompt: { append: true } } } }
        : {}),
    },
    authMethods: [],
  } as unknown as EffectAcpSchema.InitializeResponse;
  const started = (sessionId: string): AcpSessionRuntime.AcpSessionRuntimeStartResult => ({
    sessionId,
    initializeResult,
    sessionSetupResult: { sessionId } as never,
    modelConfigId: undefined,
  });
  const agys: Array<FakeAgy> = [];
  let failNextRuntimeResume = false;
  const makeRuntime = (input: AntigravityAdapterV2RuntimeInput) =>
    Effect.sync(() => {
      const agy: FakeAgy = {
        append: input.sessionSystemPromptAppend,
        resumed: [],
        prompts: [],
        failNextResume: failNextRuntimeResume,
      };
      failNextRuntimeResume = false;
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
        handleSessionUpdate: (handler: NonNullable<FakeAgy["onUpdate"]>) =>
          Effect.sync(() => {
            agy.onUpdate = handler;
          }),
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
          Effect.suspend(() => {
            if (agy.failNextResume) {
              agy.failNextResume = false;
              return Effect.fail(EffectAcpErrors.AcpRequestError.invalidParams("resume failed"));
            }
            agy.resumed.push(sessionId);
            return Effect.succeed(started(sessionId));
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
              payload.prompt.map((block) => (block.type === "text" ? block.text : "")).join("\n"),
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
    continuationRequests: { offer: () => Effect.void },
  });
  const mcpSession = {
    environmentId: EnvironmentId.make("env:antigravity-test"),
    threadId,
    providerSessionId: "mcp:antigravity-owner",
    providerInstanceId: instanceId,
    endpoint: "http://127.0.0.1/mcp",
    authorizationHeader: "Bearer test",
    browserToolsAvailable: false,
  };
  yield* (yield* McpProviderSessions.McpProviderSessions).set(mcpSession);

  const providerSessionId = ProviderSessionId.make("provider-session:antigravity-owner");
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
  const appThread = idleThreadProjection(liveThreadShell(threadId))
    .thread as OrchestrationV2AppThread;

  let ordinal = 0;
  let current: ProviderAdapter.ProviderAdapterV2TurnInput | undefined;
  const runTurn = (
    ownerInstructions: string | undefined,
    ownerLibrary?: OwnerLibrary,
    options?: { readonly failResumeOfNextRuntime?: boolean },
  ) =>
    Effect.gen(function* () {
      ordinal += 1;
      failNextRuntimeResume = options?.failResumeOfNextRuntime === true;
      current = {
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
      const startedTurn = yield* Effect.exit(session.startTurn(current));
      // Let the prompt fiber settle and the deferred finalize run.
      yield* TestClock.adjust("10 seconds");
      return startedTurn;
    });

  // What read_skill sees for the latest turn while that turn's run is running.
  const readSkill = Effect.suspend(() => {
    const turn = current!;
    return readSkillForCaller({ skill: "planning" }).pipe(
      Effect.map((read) => read.content),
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
                    id: turn.runId,
                    status: "running",
                    activeAttemptId: turn.attemptId,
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
  });

  // A reply agy sends after its turn settled is a wake the session still owes the thread.
  const leaveWakePending = Effect.gen(function* () {
    yield* agys.at(-1)!.onUpdate!({
      sessionId: "agy-session",
      update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text: "Done." } },
    } as EffectAcpSchema.SessionNotification);
    yield* TestClock.adjust("1 millis");
    assert.isTrue(yield* session.hasPendingBackgroundWork!);
  });

  return { agys, runTurn, readSkill, leaveWakePending };
});

const library = (revision: string, content: string): OwnerLibrary => ({
  revision,
  skills: ["planning"],
  readSkill: () => Effect.succeed(content),
});

const testLayer = Layer.mergeAll(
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
).pipe(Layer.provideMerge(NodeServices.layer));

// Owner rules must reach agy's system prompt once and follow edits by reopening the same
// session; a turn without them must never run in a session that still carries them, even
// with background work pending; each turn must be bound for read_skill.
it.effect(
  "carries owner instructions in agy's system prompt and reopens the session when they change",
  () =>
    Effect.gen(function* () {
      const { agys, runTurn, readSkill, leaveWakePending } = yield* harness(true);
      assert.equal(agys.length, 1);
      assert.equal(agys[0]?.append, withRules(rulesA));

      // The system prompt already carries the rules, so the prompt never repeats them.
      yield* runTurn(rulesA, library("rev-1", "# Planning"));
      assert.equal(agys.length, 1);
      assert.notInclude(agys[0]!.prompts[0]!, "Always answer");
      assert.notInclude(agys[0]!.prompts[0]!, "<pull_request_linking>");
      assert.equal(yield* readSkill, "# Planning");

      // A skill body edit changes only the library revision: agy keeps its session, and
      // read_skill follows the new turn's revision.
      yield* runTurn(rulesA, library("rev-2", "# Planning v2"));
      assert.equal(agys.length, 1);
      assert.equal(yield* readSkill, "# Planning v2");

      // Edited rules reopen the same session in a new agy carrying them.
      yield* runTurn(rulesB);
      assert.equal(agys.length, 2);
      assert.equal(agys[1]?.append, withRules(rulesB));
      assert.deepEqual(agys[1]?.resumed, ["agy-session"]);
      assert.notInclude(agys[1]!.prompts[0]!, "Always answer");

      // An edit waits while the session owes a wake.
      yield* leaveWakePending;
      yield* runTurn(rulesA);
      assert.equal(agys.length, 2);

      // A guest's turn never waits: it retires the pending wake and reopens without the rules,
      // and read_skill has no owner library to serve.
      yield* leaveWakePending;
      yield* runTurn(undefined);
      assert.equal(agys.length, 3);
      assert.equal(agys[2]?.append, PULL_REQUEST_LINKING_INSTRUCTIONS);
      assert.deepEqual(agys[2]?.resumed, ["agy-session"]);
      assert.isTrue(yield* Effect.isFailure(readSkill));

      // A restart whose resume fails leaves that agy with rules C; a later turn with other
      // rules must not reuse it.
      const failed = yield* runTurn(rulesC, undefined, { failResumeOfNextRuntime: true });
      assert.isTrue(failed._tag === "Failure");
      assert.equal(agys.length, 4);
      assert.equal(agys[3]?.append, withRules(rulesC));
      yield* runTurn(rulesB);
      assert.equal(agys.length, 5);
      assert.equal(agys[4]?.append, withRules(rulesB));
      assert.deepEqual(agys[4]?.resumed, ["agy-session"]);
      assert.deepEqual(agys[3]?.prompts, []);
    }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// Without agy's system-prompt append the rules ride the prompt instead, and an edit is
// resent there rather than restarting agy.
it.effect("sends owner instructions in the prompt when agy cannot append them", () =>
  Effect.gen(function* () {
    const { agys, runTurn } = yield* harness(false);
    yield* runTurn(rulesA);
    yield* runTurn(rulesB);
    assert.equal(agys.length, 1);
    assert.include(agys[0]!.prompts[0]!, "Always answer in Polish.");
    assert.include(agys[0]!.prompts[0]!, "<pull_request_linking>");
    assert.include(agys[0]!.prompts[1]!, "Always answer in English.");
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);
