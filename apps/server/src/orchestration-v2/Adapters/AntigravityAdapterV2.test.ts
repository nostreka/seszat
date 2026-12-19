import { assert, it } from "@effect/vitest";
import { NodeServices } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  ANTIGRAVITY_DEFAULT_MODEL,
  CheckpointId,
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
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as ProviderHost from "@seszat/provider-core/server/ProviderHost";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import { PULL_REQUEST_LINKING_INSTRUCTIONS } from "@seszat/provider-core/server/runtimeInstructions";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import { TestClock } from "effect/testing";

import { readSkillForCaller } from "../../mcp/GuidanceResource.ts";
import { McpInvocationContext } from "../../mcp/McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import { ProviderInstanceRegistry } from "../../provider/ProviderInstanceRegistry.ts";
import { ProjectionStoreV2 } from "../ProjectionStore.ts";
import { makeAntigravityAdapterV2 } from "./AntigravityAdapterV2.ts";
import { makeFakeAgy } from "./AntigravityAdapterV2.testkit.ts";

const instanceId = ProviderInstanceId.make("antigravity");
const threadId = ThreadId.make("thread:antigravity-owner");
const providerSessionId = ProviderSessionId.make("provider-session:antigravity-owner");
const modelSelection = { instanceId, model: ANTIGRAVITY_DEFAULT_MODEL };
const policy = (
  ownerInstructions: string | undefined,
  ownerLibrary?: ProviderAdapter.ProviderAdapterV2RuntimePolicy["ownerLibrary"],
): ProviderAdapter.ProviderAdapterV2RuntimePolicy => ({
  cwd: null,
  runtimeMode: "full-access",
  interactionMode: "default",
  ...(ownerInstructions === undefined ? {} : { ownerInstructions }),
  ...(ownerLibrary === undefined ? {} : { ownerLibrary }),
});
const rulesA = "## Rules\nAlways answer in Polish.";
const rulesB = "## Rules\nAlways answer in English.";
const withRules = (rules: string) => `${rules}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`;
const library = (revision: string, content: string) => ({
  revision,
  skills: ["planning"],
  readSkill: () => Effect.succeed(content),
});

/** A Seszat thread on the Antigravity adapter over a stubbed `agy acp`. */
const harness = Effect.fn(function* (appendsSystemPrompt: boolean) {
  const { agys, control, makeRuntime } = makeFakeAgy({ appendsSystemPrompt });
  const adapter = yield* makeAntigravityAdapterV2({
    instanceId,
    selfInvocation: { command: process.execPath, args: [] } as never,
    makeRuntime,
    withProcess: (_stop, task) => task,
    defaultModel: Effect.succeed(undefined),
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
  const session = yield* adapter.openSession({
    threadId,
    providerSessionId,
    modelSelection,
    runtimePolicy: policy(rulesA),
  });
  let providerThread: OrchestrationV2ProviderThread = yield* session.ensureThread({
    threadId,
    modelSelection,
    runtimePolicy: policy(rulesA),
    providerSessionId,
  });
  const appThread = idleThreadProjection(liveThreadShell(threadId))
    .thread as OrchestrationV2AppThread;

  let ordinal = 0;
  let current: ProviderAdapter.ProviderAdapterV2TurnInput | undefined;
  const runTurn = (runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy) =>
    Effect.gen(function* () {
      ordinal += 1;
      current = {
        threadId,
        appThread,
        providerThread,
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
        runtimePolicy,
      };
      const startedTurn = yield* Effect.exit(session.startTurn(current));
      // Let the prompt fiber settle and the deferred finalize run.
      yield* TestClock.adjust("10 seconds");
      return startedTurn;
    });
  // How Seszat leaves a session whose owner instructions changed: a fresh native session.
  const openFreshSession = (runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy) =>
    Effect.gen(function* () {
      providerThread = yield* session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy,
        providerSessionId,
        existingProviderThread: { ...providerThread, nativeThreadRef: null },
        forceNewNativeThread: true,
      });
      return providerThread.nativeThreadRef?.nativeId;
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

  // Edit from here: the thread rolls back into a fresh native session.
  const rollBack = Effect.gen(function* () {
    const snapshot = yield* session.rollbackThread({
      providerThread,
      target: {
        type: "thread_start",
        checkpointId: CheckpointId.make("checkpoint:start"),
        appRunOrdinal: 0,
      },
      providerThreadTurns: [],
    });
    providerThread = snapshot.providerThread;
    return providerThread.nativeThreadRef?.nativeId;
  });

  return { adapter, agys, control, runTurn, openFreshSession, rollBack, readSkill };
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

// agy 1.5.28 stacks a different append onto a resumed session's system prompt. Owner rules
// must reach it once, a session must only ever resume with the rules it opened with, and
// changed rules (an edit or a guest's turn) must get a fresh session from a new agy.
it.effect("keeps each agy session on the owner instructions it opened with", () =>
  Effect.gen(function* () {
    const { adapter, agys, runTurn, openFreshSession, readSkill } = yield* harness(true);
    assert.equal(agys.length, 1);
    assert.equal(agys[0]?.append, withRules(rulesA));
    assert.deepEqual(agys[0]?.created, ["agy-session-1"]);

    // The system prompt already carries the rules, so the prompt never repeats them.
    yield* runTurn(policy(rulesA, library("rev-1", "# Planning")));
    assert.notInclude(agys[0]!.prompts[0]!, "Always answer");
    assert.notInclude(agys[0]!.prompts[0]!, "<pull_request_linking>");
    assert.equal(yield* readSkill, "# Planning");

    // A skill body edit changes only the library revision: the same session continues, and
    // read_skill follows the new turn's revision.
    yield* runTurn(policy(rulesA, library("rev-2", "# Planning v2")));
    assert.equal(agys.length, 1);
    assert.equal(agys[0]?.prompts.length, 2);
    assert.equal(yield* readSkill, "# Planning v2");

    // A session is never resumed under other rules; the refusal reads as a failed resume.
    const refused = yield* runTurn(policy(rulesB));
    assert.isTrue(Exit.isFailure(refused));
    assert.include(
      Exit.isFailure(refused) ? Cause.pretty(refused.cause) : "",
      "carries other owner instructions",
    );
    assert.equal(agys.length, 1);
    assert.deepEqual(agys[0]?.resumed, []);

    // Edited rules get a fresh session from a new agy carrying only them.
    assert.equal(yield* openFreshSession(policy(rulesB)), "agy-session-2");
    assert.equal(agys.length, 2);
    assert.equal(agys[1]?.append, withRules(rulesB));
    assert.deepEqual(agys[1]?.created, ["agy-session-2"]);
    assert.deepEqual(agys[1]?.resumed, []);
    yield* runTurn(policy(rulesB));
    assert.equal(agys[1]?.prompts.length, 1);

    // After a Seszat restart the same rules resume the same session.
    yield* adapter.openSession({
      threadId,
      providerSessionId: ProviderSessionId.make("provider-session:antigravity-reopened"),
      modelSelection,
      runtimePolicy: policy(rulesB),
      initialNativeThreadId: "agy-session-2",
    });
    assert.equal(agys[2]?.append, withRules(rulesB));
    assert.deepEqual(agys[2]?.resumed, ["agy-session-2"]);
    assert.deepEqual(agys[2]?.created, []);

    // A guest's turn gets a fresh session without the rules, and no owner library.
    assert.equal(yield* openFreshSession(policy(undefined)), "agy-session-3");
    assert.equal(agys[3]?.append, PULL_REQUEST_LINKING_INSTRUCTIONS);
    assert.deepEqual(agys[3]?.resumed, []);
    yield* runTurn(policy(undefined));
    assert.isTrue(yield* Effect.isFailure(readSkill));
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// Without agy's system-prompt append the rules ride the prompt instead, and an edit is
// resent there on the same session.
it.effect("sends owner instructions in the prompt when agy cannot append them", () =>
  Effect.gen(function* () {
    const { agys, runTurn } = yield* harness(false);
    yield* runTurn(policy(rulesA));
    yield* runTurn(policy(rulesB));
    assert.equal(agys.length, 1);
    assert.include(agys[0]!.prompts[0]!, "Always answer in Polish.");
    assert.include(agys[0]!.prompts[0]!, "<pull_request_linking>");
    assert.include(agys[0]!.prompts[1]!, "Always answer in English.");
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// A rollback's fresh session gets no guidance revision, so it must carry no owner rules: a guest
// turn may reopen it cold, and the next owner turn moves to a fresh session with them.
it.effect("rolls an owner-instructed thread back into a session without owner rules", () =>
  Effect.gen(function* () {
    const { adapter, agys, runTurn, rollBack } = yield* harness(true);
    yield* runTurn(policy(rulesA));
    assert.equal(yield* rollBack, "agy-session-2");
    assert.equal(agys[1]?.append, PULL_REQUEST_LINKING_INSTRUCTIONS);
    assert.deepEqual(agys[1]?.created, ["agy-session-2"]);
    yield* adapter.openSession({
      threadId,
      providerSessionId: ProviderSessionId.make("provider-session:antigravity-guest"),
      modelSelection,
      runtimePolicy: policy(undefined),
      initialNativeThreadId: "agy-session-2",
    });
    assert.equal(agys[2]?.append, PULL_REQUEST_LINKING_INSTRUCTIONS);
    assert.deepEqual(agys[2]?.resumed, ["agy-session-2"]);
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

// A fresh session that fails to start leaves the running agy and its session in place, so the
// thread must keep running there under the rules that agy started with.
it.effect("keeps the running agy's owner instructions when a fresh session fails to start", () =>
  Effect.gen(function* () {
    const { agys, control, runTurn, openFreshSession } = yield* harness(true);
    control.failNextStart = true;
    assert.isTrue(Exit.isFailure(yield* Effect.exit(openFreshSession(policy(rulesB)))));
    assert.isTrue(Exit.isSuccess(yield* runTurn(policy(rulesA))));
    assert.equal(agys[0]?.prompts.length, 1);
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);
