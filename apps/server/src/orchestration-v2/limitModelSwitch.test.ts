import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2ThreadProjection,
  ProviderDriverKind,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
} from "@seszat/contracts";
import { makeProviderFailure } from "@seszat/provider-core/server/failure";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";

import { type CapturedTurn, makeBufferedAdapter } from "../../testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { ModelRoutingError, ModelRoutingService } from "./ModelRoutingService.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderRuntimeRecoveryService from "./ProviderRuntimeRecoveryService.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const spent = { instanceId: ProviderInstanceId.make("codex"), model: "spent" };
const free = { instanceId: ProviderInstanceId.make("other"), model: "free" };
const threadId = ThreadId.make("switch");

type Routing = ModelRoutingService["Service"];
type Services =
  | EffectWorker.OrchestrationEffectWorkerV2
  | ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;

/** A real orchestrator with one provider at its limit and one that answers. */
const scenario = (
  routing: { [K in "independent" | "reallocate"]?: (input: never) => unknown },
  test: (
    context: ReturnType<typeof makeContext> & {
      readonly turns: Effect.Effect<ReadonlyArray<CapturedTurn>>;
    },
  ) => Effect.Effect<void, unknown, Services>,
  options: { readonly holdFirst?: boolean; readonly restarts?: boolean } = {},
) =>
  Effect.gen(function* () {
    let started = 0;
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 2 }));
    const limit = makeProviderFailure({
      class: "usage_limit",
      message: "You have reached your quota.",
      resetAt,
    });
    const answering = makeBufferedAdapter(turns, {
      response: "Finished",
      modelSelection: free,
      // A delegating parent has to stay in its turn.
      ...(options.holdFirst
        ? { holdTurn: Effect.suspend(() => (started++ === 0 ? Effect.never : Effect.void)) }
        : {}),
    });
    let opened = 0;
    const adapters = [
      makeBufferedAdapter(turns, {
        response: "unused",
        modelSelection: spent,
        failTurn: () => limit,
      }),
      {
        ...answering,
        // The server goes away while the new provider still starts.
        openSession: (input: Parameters<typeof answering.openSession>[0]) =>
          Effect.suspend(() =>
            options.restarts && opened++ === 0 ? Effect.never : answering.openSession(input),
          ),
      },
    ];
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      yield* test({ ...makeContext(orchestrator), turns: Ref.get(turns) });
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name: "limit-model-switch" },
          ProviderAdapterRegistry.layerFromAdapters(adapters),
          {
            managedFolders: scratchFolders,
            runContinuationWorker: true,
            runEffectWorker: options.restarts !== true,
            continueThreadsAfterServerUpdate: true,
            settings: {
              providerInstances: {
                [free.instanceId]: { driver: ProviderDriverKind.make("codex"), enabled: true },
              },
            },
            modelRoutingEffects: Layer.merge(
              Layer.mock(ModelRoutingService)({
                beforeStart: () => Effect.void,
                bind: () => Effect.void,
                ...routing,
              } as unknown as Partial<Routing>),
              Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed([]) }),
            ),
          },
        ),
      ),
    );
  }).pipe(Effect.scoped);

const makeContext = (o: Orchestrator.OrchestratorV2["Service"]) => ({
  o,
  create: (modelSelection: ModelSelection, auto: boolean) =>
    o.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      createdBy: "user",
      creationSource: "web",
      projectId: null,
      title: "Switch",
      modelSelection,
      ...(auto ? { autoModelTier: "standard" as const } : {}),
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      workspaceRoot: null,
      worktreePath: null,
    }),
  send: (id: string, modelSelection?: ModelSelection) =>
    o.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(id),
      threadId,
      messageId: MessageId.make(id),
      text: id,
      attachments: [],
      ...(modelSelection ? { modelSelection } : {}),
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    }),
  wait: (id: ThreadId, ready: (p: OrchestrationV2ThreadProjection) => boolean) =>
    o.getThreadProjection(id).pipe(
      Effect.flatMap((p) =>
        ready(p)
          ? Effect.succeed(p)
          : Effect.fail(
              `waiting for ${id}: ${JSON.stringify({
                runs: p.runs.map((r) => [r.status, r.modelSelection.model]),
                tasks: p.subagents.map((t) => [t.status, t.model, t.result]),
              })}`,
            ),
      ),
      Effect.retry({ times: 200, schedule: Schedule.spaced("25 millis") }),
    ),
});

const chosen = { selection: free, reason: "free pool" };
const reallocated = { ...chosen, allocationId: "second", modelFamily: "anthropic" };
const exhausted = (availableAt: string | null) =>
  new ModelRoutingError({
    message: "Every pool is exhausted.",
    retryable: true,
    exhausted: true,
    retryAfterMs: 1_000,
    availableAt,
  });
const done = (p: OrchestrationV2ThreadProjection) => p.runs.at(-1)?.status === "completed";

it.live("continues an Auto thread and its queue on another model after a usage limit", () => {
  const asked: Array<Parameters<Routing["independent"]>[0]> = [];
  return scenario(
    {
      independent: (input: never) => Effect.sync(() => asked.push(input)).pipe(Effect.as(chosen)),
    },
    ({ create, send, wait, turns }) =>
      Effect.gen(function* () {
        yield* create(spent, true);
        yield* send("write the report");
        // Queued behind the running turn, so it names the model that is about to run out.
        yield* send("then the summary");
        const { thread, runs } = yield* wait(
          threadId,
          (p) => p.runs.filter((run) => run.status === "completed").length === 2,
        );
        assert.deepEqual(asked[0]?.limited, [spent]);
        assert.equal(asked[0]?.complexity, "standard");
        assert.deepEqual(thread.modelSelection, free);
        assert.equal(thread.autoModelTier, "standard");
        assert.equal(
          runs.find((r) => r.restartContinuationOfRunId)?.restartContinuationOfRunId,
          runs[0]!.id,
        );
        const answered = (yield* turns).filter((turn) => turn.instanceId === free.instanceId);
        assert.include(answered[0]?.text, "write the report");
        assert.include(answered[1]?.text, "then the summary");
        assert.lengthOf(answered, 2);
        assert.lengthOf(asked, 1);
      }),
  );
});

it.live("keeps a scheduled turn in the background after a usage limit", () =>
  scenario({ independent: () => Effect.succeed(chosen) }, ({ create, o, wait }) =>
    Effect.gen(function* () {
      yield* create(spent, true);
      yield* o.dispatch({ type: "thread.settle", commandId: CommandId.make("close"), threadId });
      yield* o.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("audit"),
        threadId,
        messageId: MessageId.make("audit"),
        text: "Audit",
        attachments: [],
        background: true,
        scheduledTaskId: ScheduledTaskId.make("audit"),
        dispatchMode: { type: "queue_after_active" },
        createdBy: "user",
        creationSource: "web",
      });
      const { thread } = yield* wait(threadId, done);
      assert.deepEqual(thread.modelSelection, free);
      assert.isTrue(thread.background);
    }),
  ),
);

it.live("keeps the model a person chose", () =>
  scenario(
    { independent: () => Effect.die("a chosen model must not be replaced") },
    ({ create, send, wait, o, turns }) =>
      Effect.gen(function* () {
        // Auto started the thread, then the person picked a model for this message.
        yield* create(free, true);
        yield* send("on my model", spent);
        const { thread } = yield* wait(threadId, (p) => p.runs[0]?.status === "failed");
        assert.isUndefined(thread.autoModelTier);
        yield* Effect.sleep("500 millis");
        const after = yield* o.getThreadProjection(threadId);
        assert.lengthOf(after.runs, 1);
        assert.deepEqual(after.thread.modelSelection, spent);
        assert.lengthOf(yield* turns, 1);
      }),
  ),
);

it.live("keeps the model a person chose when Auto was already on it", () =>
  scenario(
    { independent: () => Effect.die("a chosen model must not be replaced") },
    ({ create, send, wait, o }) =>
      Effect.gen(function* () {
        yield* create(spent, true);
        yield* o.dispatch({
          type: "thread.model-selection.set",
          commandId: CommandId.make("pick"),
          threadId,
          modelSelection: spent,
        });
        yield* send("on my model", spent);
        const { thread } = yield* wait(threadId, (p) => p.runs[0]?.status === "failed");
        assert.isUndefined(thread.autoModelTier);
        yield* Effect.sleep("500 millis");
        const after = yield* o.getThreadProjection(threadId);
        assert.lengthOf(after.runs, 1);
        assert.deepEqual(after.thread.modelSelection, spent);
      }),
  ),
);

it.live("keeps a model a person switched to during a running turn", () =>
  scenario(
    { independent: () => Effect.die("a chosen model must not be replaced") },
    ({ create, send, wait, o }) =>
      Effect.gen(function* () {
        yield* create(free, true);
        yield* send("start on Auto");
        yield* wait(threadId, (p) => p.providerTurns.some((t) => t.status === "running"));
        yield* o.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("switch"),
          threadId,
          messageId: MessageId.make("switch"),
          text: "use this one",
          attachments: [],
          modelSelection: spent,
          dispatchMode: { type: "start_immediately" },
          deliveryIntent: "restart",
          createdBy: "user",
          creationSource: "web",
        });
        const { thread } = yield* wait(threadId, (p) => p.runs[0]?.status === "failed");
        assert.deepEqual(thread.modelSelection, spent);
        assert.isUndefined(thread.autoModelTier);
        yield* Effect.sleep("500 millis");
        assert.lengthOf((yield* o.getThreadProjection(threadId)).runs, 1);
      }),
    { holdFirst: true },
  ),
);

it.live("waits for a pool to free up when all are exhausted, and Stop ends the wait", () => {
  let calls = 0;
  return scenario(
    {
      independent: () =>
        Effect.suspend(() => (++calls < 2 ? Effect.fail(exhausted(null)) : Effect.succeed(chosen))),
    },
    ({ create, send, wait }) =>
      Effect.gen(function* () {
        yield* create(spent, true);
        yield* send("wait for it");
        const waiting = yield* wait(threadId, (p) => p.thread.limitRecovery?.autoResume === true);
        assert.equal(waiting.runs.at(-1)?.status, "failed");
        const { runs } = yield* wait(threadId, done);
        assert.equal(runs.at(-1)?.modelSelection.model, "free");
        assert.equal(calls, 2);
      }),
  );
});

it.live("does not continue a limited thread after Stop", () => {
  let calls = 0;
  return scenario(
    { independent: () => Effect.suspend(() => (calls++, Effect.fail(exhausted(null)))) },
    ({ create, send, wait, o }) =>
      Effect.gen(function* () {
        yield* create(spent, true);
        yield* send("stop me");
        yield* wait(threadId, (p) => p.thread.limitRecovery?.autoResume === true);
        yield* o.dispatch({ type: "thread.stop", threadId, commandId: CommandId.make("stop") });
        yield* Effect.sleep("1500 millis");
        assert.equal(calls, 1);
        assert.lengthOf((yield* o.getThreadProjection(threadId)).runs, 1);
      }),
  );
});

const delegate = (context: ReturnType<typeof makeContext>) =>
  Effect.gen(function* () {
    const { create, send, wait, o } = context;
    yield* create(free, false);
    yield* send("start");
    const parent = yield* wait(threadId, (p) => p.runs[0]?.status === "running");
    // The real allocation path is covered by ModelRoutingEffects.test.ts.
    yield* o.dispatch({
      type: "delegated_task.request",
      createdBy: "agent",
      creationSource: "mcp",
      commandId: CommandId.make("delegate"),
      parentThreadId: threadId,
      parentRunId: parent.runs[0]!.id,
      parentNodeId: parent.runs[0]!.rootNodeId!,
      task: "Child work",
      modelSelection: spent,
      runtimeMode: "full-access",
      interactionMode: "default",
      completionWake: "always",
      routing: {
        requirements: {
          complexity: "standard",
          role: "reviewer",
          excludeFamilies: ["openai"],
          differentFromTaskIds: [],
        },
        state: "selected",
        modelFamily: "google",
        allocationId: "first",
        selection: spent,
        reason: "first pick",
      },
    });
    return (yield* o.getThreadProjection(threadId)).subagents[0]!;
  });

it.live("moves a subagent to another model before its parent hears of the limit", () => {
  const asked: Array<Parameters<Routing["reallocate"]>[0]> = [];
  return scenario(
    {
      reallocate: (input: never) =>
        Effect.sync(() => asked.push(input)).pipe(
          Effect.delay("400 millis"),
          Effect.as(reallocated),
        ),
    },
    (context) =>
      Effect.gen(function* () {
        const { wait, o } = context;
        const task = yield* delegate(context);
        const childId = task.childThreadId!;
        yield* wait(childId, (p) => p.runs[0]?.status === "failed");
        yield* Effect.sleep("150 millis");
        // The failed turn is not the task's result while the switch is pending.
        assert.isNull((yield* o.getThreadProjection(threadId)).subagents[0]!.result);
        const parent = yield* wait(threadId, (p) => p.subagents[0]?.result != null);
        assert.lengthOf(parent.subagents, 1);
        const settled = parent.subagents[0]!;
        assert.equal(settled.status, "completed");
        assert.equal(settled.result, "Finished");
        assert.equal(settled.model, "free");
        assert.equal(settled.routing?.allocationId, "second");
        assert.equal(settled.routing?.modelFamily, "anthropic");
        assert.deepEqual(settled.routing?.earlierFamilies, ["google"]);
        assert.equal(asked[0]?.executionId, task.id);
        assert.deepEqual(asked[0]?.limited, [spent]);
      }),
    { holdFirst: true },
  );
});

it.live("reports a limited subagent to its parent when no model frees up soon", () =>
  scenario(
    { reallocate: () => Effect.fail(exhausted(null)) },
    (context) =>
      Effect.gen(function* () {
        yield* delegate(context);
        const { subagents } = yield* context.wait(threadId, (p) => p.subagents[0]?.result != null);
        assert.equal(subagents[0]?.status, "failed");
        assert.include(subagents[0]?.result, "quota");
      }),
    { holdFirst: true },
  ),
);

it.live("sends the turn on the new model again when the server restarts before it starts", () =>
  scenario(
    { independent: () => Effect.succeed(chosen) },
    ({ create, send, wait, turns }) =>
      Effect.gen(function* () {
        yield* create(spent, true);
        yield* Effect.gen(function* () {
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          yield* send("survive the restart");
          yield* wait(threadId, (p) => p.runs.at(-1)?.modelSelection.model === "free");
          yield* Effect.sleep("200 millis");
        }).pipe(Effect.scoped);
        const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
        yield* recovery.recover;
        yield* Effect.gen(function* () {
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          const { runs } = yield* wait(threadId, done);
          assert.lengthOf(runs, 2);
        }).pipe(Effect.scoped);
        const answered = (yield* turns).filter((turn) => turn.instanceId === free.instanceId);
        assert.lengthOf(answered, 1);
        assert.include(answered[0]?.text, "survive the restart");
      }),
    { restarts: true },
  ),
);
