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
  type ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
} from "@seszat/contracts";
import { acpApplicationPermissionDisposition } from "@seszat/provider-acp/server/adapter";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as ProviderHost from "@seszat/provider-core/server/ProviderHost";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import { PULL_REQUEST_LINKING_INSTRUCTIONS } from "@seszat/provider-core/server/runtimeInstructions";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";

import { readSkillForCaller } from "../../mcp/GuidanceResource.ts";
import { McpInvocationContext } from "../../mcp/McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import { ProviderInstanceRegistry } from "../../provider/ProviderInstanceRegistry.ts";
import { ProjectionStoreV2 } from "../ProjectionStore.ts";
import { makeAntigravityAdapter } from "./AntigravityAdapter.ts";
import { makeFakeAgy } from "./AntigravityAdapter.testkit.ts";

const instanceId = ProviderInstanceId.make("antigravity");
const threadId = ThreadId.make("thread:antigravity-owner");
const providerSessionId = ProviderSessionId.make("provider-session:antigravity-owner");
const modelSelection = { instanceId, model: ANTIGRAVITY_DEFAULT_MODEL };
const policy = (
  ownerInstructions: string | undefined,
  ownerLibrary?: ProviderAdapter.ProviderAdapterRuntimePolicy["ownerLibrary"],
): ProviderAdapter.ProviderAdapterRuntimePolicy => ({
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
  const adapter = yield* makeAntigravityAdapter({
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
  let current: ProviderAdapter.ProviderAdapterTurnInput | undefined;
  const runTurn = (runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy) =>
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
  const openFreshSession = (runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy) =>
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

  const steer = (providerTurnId: ProviderTurnId, text: string) =>
    session.steerTurn({
      threadId,
      runId: current!.runId,
      providerThread,
      providerTurnId,
      message: { ...current!.message, messageId: MessageId.make(`message:${text}`), text },
    });

  return { adapter, session, agys, control, runTurn, steer, openFreshSession, rollBack, readSkill };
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

// The server holds each steer unread until the adapter reports it, and sends one never reported
// again as the next turn.
it.effect("reports every steer agy takes as read, whether or not it had to wait", () =>
  Effect.gen(function* () {
    const { session, agys, control, runTurn, steer } = yield* harness(true);
    assert.isTrue(session.providerSession.capabilities.turns.reportsSteerReads);
    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    yield* session.events.pipe(
      Stream.runForEach((event) => Effect.sync(() => events.push(event))),
      Effect.forkScoped({ startImmediately: true }),
    );
    const statusOf = (text: string) =>
      events.flatMap((event) =>
        event.type === "steer.updated" && event.messageId === `message:${text}`
          ? [event.status]
          : [],
      );
    const prompts = yield* Deferred.make<void>();
    control.holdPrompts = prompts;
    yield* runTurn(policy(rulesA));
    const turnId = events.flatMap((event) =>
      event.type === "provider_turn.updated" ? [event.providerTurn.id] : [],
    )[0]!;
    const agy = agys[0]!;

    // agy finished a reply, so it answers this one right away.
    yield* agy.reply!("agy-session-1", "Working on it.");
    yield* steer(turnId, "at once");
    assert.deepEqual(statusOf("at once"), ["completed"]);

    // agy is in the middle of a reply and turns to this one after it.
    yield* agy.startReply!("agy-session-1", "Still working");
    yield* steer(turnId, "waits");
    yield* TestClock.adjust("1 second");
    assert.deepEqual(statusOf("waits"), ["pending"]);
    yield* Deferred.succeed(prompts, undefined);
    yield* TestClock.adjust("10 seconds");
    assert.equal(statusOf("waits").at(-1), "completed");
    assert.isTrue(events.some((event) => event.type === "turn.terminal"));
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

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

// An application such as Tet gets its own role and tools instead of agy's coding agent, keeps one
// conversation while the process lives, and hears an event without the thread showing it.
it.effect("runs an application agent without agy's own tools or the person's rules", () =>
  Effect.gen(function* () {
    const { agys, makeRuntime } = makeFakeAgy({ appendsSystemPrompt: true });
    const fileSystem = yield* FileSystem.FileSystem;
    const adapter = yield* makeAntigravityAdapter({
      instanceId,
      selfInvocation: { command: process.execPath, args: [] } as never,
      makeRuntime,
      withProcess: (_stop, task) => task,
      defaultModel: Effect.succeed(undefined),
    });
    yield* (yield* McpProviderSessions.McpProviderSessions).set({
      environmentId: EnvironmentId.make("env:antigravity-test"),
      threadId,
      application: true,
      providerSessionId: "mcp:antigravity-application",
      providerInstanceId: instanceId,
      endpoint: "http://127.0.0.1/mcp",
      authorizationHeader: "Bearer test",
      browserToolsAvailable: false,
    });
    const application = (instructions: string): ProviderAdapter.ProviderAdapterRuntimePolicy => ({
      ...policy(undefined),
      applicationAgent: {
        agentId: "tet",
        instructions,
        webSearch: true,
        turnContext: "application",
        tools: [{ name: "home", description: "Home", inputSchema: { type: "object" } }],
      },
      localGuidance: {
        revision: "1",
        preview: "The person is Ada.",
        readSkill: () => undefined,
      },
    });
    const session = yield* adapter.openSession({
      threadId,
      providerSessionId,
      modelSelection,
      runtimePolicy: application("You are Tet."),
    });
    const events: Array<ProviderAdapter.ProviderAdapterEvent> = [];
    yield* session.events.pipe(
      Stream.runForEach((event) => Effect.sync(() => events.push(event))),
      Effect.forkScoped,
    );
    const ensure = (instructions: string, existing?: OrchestrationV2ProviderThread) =>
      session.ensureThread({
        threadId,
        modelSelection,
        runtimePolicy: application(instructions),
        providerSessionId,
        ...(existing === undefined ? {} : { existingProviderThread: existing }),
      });
    let ordinal = 0;
    const runTurn = Effect.fn(function* (
      providerThread: OrchestrationV2ProviderThread,
      privateReply: boolean,
    ) {
      ordinal += 1;
      yield* session.startTurn({
        threadId,
        appThread: idleThreadProjection(liveThreadShell(threadId))
          .thread as OrchestrationV2AppThread,
        providerThread,
        runId: RunId.make(`run:app:${ordinal}`),
        attemptId: RunAttemptId.make(`attempt:app:${ordinal}`),
        rootNodeId: NodeId.make(`node:app:${ordinal}`),
        runOrdinal: ordinal,
        providerTurnOrdinal: ordinal,
        ...(privateReply ? { privateReply: true as const } : {}),
        message: {
          messageId: MessageId.make(`message:app:${ordinal}`),
          text: "/plan my day",
          attachments: [],
          createdBy: "user",
          creationSource: "web",
        },
        modelSelection,
        runtimePolicy: application("You are Tet."),
      });
      yield* agys.at(-1)!.reply!(providerThread.nativeThreadRef!.nativeId!, `Reply ${ordinal}`);
      yield* TestClock.adjust("10 seconds");
    });

    const role = (index: number) =>
      fileSystem.readFileString(`${agys[index]!.input.cwd}/.agents/agents/application.md`);
    assert.isUndefined(agys[0]!.append);
    assert.isTrue(agys[0]!.input.application);
    assert.deepEqual(
      agys[0]!.input.httpMcpServers?.map((server) => "name" in server && server.name),
      [...(agys[0]!.input.eagerMcpServers ?? [])],
    );
    assert.isUndefined(agys[0]!.input.processEnvironment);
    assert.include(yield* role(0), "excludeDefaultComponents: true");
    assert.include(yield* role(0), "You are Tet.");
    assert.notInclude(yield* role(0), "ask_question");

    // The session agy opened with serves the first turn, and later turns continue it.
    const thread = yield* ensure("You are Tet.");
    yield* runTurn(thread, false);
    assert.isTrue(agys[0]!.prompts[0]!.startsWith("<private_context>\nThe person is Ada."));
    assert.notInclude(agys[0]!.prompts[0]!, "<pull_request_linking>");
    const warm = yield* ensure("You are Tet.", thread);
    assert.equal(warm.nativeThreadRef?.nativeId, thread.nativeThreadRef?.nativeId);
    yield* runTurn(warm, true);
    assert.equal(agys.length, 1);
    const shown = JSON.stringify(events);
    assert.include(shown, "Reply 1");
    assert.notInclude(shown, "Reply 2");

    // agy reads the role when it starts, so another role takes another process.
    const changed = yield* ensure("You are Nod.", warm);
    assert.equal(agys.length, 2);
    assert.notEqual(changed.nativeThreadRef?.nativeId, warm.nativeThreadRef?.nativeId);
    assert.include(yield* role(1), "You are Nod.");

    // No turn completed there, so that session holds no conversation to continue.
    const retried = yield* ensure("You are Nod.", changed);
    assert.equal(agys.length, 3);
    assert.notEqual(retried.nativeThreadRef?.nativeId, changed.nativeThreadRef?.nativeId);

    // Its own tools run unasked. Nobody is there to approve anything on this computer.
    const permission = (kind: "other" | "execute" | "read") =>
      acpApplicationPermissionDisposition({
        sessionId: "s",
        options: [],
        toolCall: { toolCallId: "t", kind, title: "Run mcp_app_home" },
      });
    assert.equal(permission("other"), "allow");
    assert.equal(permission("execute"), "deny");
    assert.equal(permission("read"), "deny");
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);
