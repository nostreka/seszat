import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  type OrchestrationV2ThreadProjection,
  ProviderInstanceId,
  ProviderTurnId,
  ThreadId,
} from "@seszat/contracts";
import * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const threadId = ThreadId.make("thread:steer-delivery");

/** The first turn runs until the test ends it, and its provider never answers a steer. */
const makeProvider = Effect.gen(function* () {
  const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
  const steered: Array<string> = [];
  let failFirstTurn: Effect.Effect<unknown> = Effect.die("The first turn has not started.");
  const base = makeCapturingCodexAdapter(turns, {
    response: "Done",
    modelSelection,
    holdTurn: Ref.get(turns).pipe(
      Effect.flatMap((started) => (started.length === 1 ? Effect.never : Effect.void)),
    ),
  });
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    ...base,
    openSession: (input) =>
      Effect.gen(function* () {
        const session = yield* base.openSession(input);
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(events, event)),
          Effect.forkScoped({ startImmediately: true }),
        );
        return {
          ...session,
          events: Stream.fromQueue(events),
          startTurn: (turn: ProviderAdapter.ProviderAdapterTurnInput) => {
            if (turn.runOrdinal === 1) {
              failFirstTurn = Queue.offer(events, {
                type: "turn.terminal",
                driver: session.driver,
                providerThreadId: turn.providerThread.id,
                providerTurnId: ProviderTurnId.make(`provider-turn:${turn.threadId}:1`),
                runOrdinal: 1,
                status: "failed",
                failure: {
                  class: "provider_error",
                  message: "The provider failed.",
                  code: null,
                  retryable: null,
                },
                failureItemOrdinal: 199,
                threadDisposition: "reusable",
              });
            }
            return session.startTurn(turn);
          },
          steerTurn: ({ message }: ProviderAdapter.ProviderAdapterSteerInput) =>
            Effect.suspend(() => {
              steered.push(message.text);
              return Effect.never;
            }),
        };
      }),
  };
  return {
    turns: Ref.get(turns).pipe(Effect.map((all) => all.map((turn) => turn.text))),
    steered,
    fail: Effect.suspend(() => failFirstTurn),
    adapter,
  };
});

const server = (
  adapter: ProviderAdapter.ProviderAdapter["Service"],
  options: ProviderReplayHarness.ProviderReplayLayerOptions = {},
) =>
  ProviderReplayHarness.layerWithRegistry(
    { name: "steer-delivery" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { managedFolders: scratchFolders, ...options },
  );

const send = Effect.fnUntraced(function* (text: string) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(`command:${text}`),
    threadId,
    messageId: MessageId.make(`message:${text}`),
    text,
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    deliveryIntent: "auto",
    createdBy: "user",
    creationSource: "web",
  });
});

const until = Effect.fnUntraced(function* (
  matches: (projection: OrchestrationV2ThreadProjection) => boolean,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  return yield* orchestrator.getThreadProjection(threadId).pipe(
    Effect.filterOrFail(matches, () => "waiting" as const),
    Effect.retry({ times: 400, schedule: Schedule.spaced("25 millis") }),
  );
});

/** Leaves "held" with the provider and "queued" behind it, never sent. */
const steerTwice = Effect.fnUntraced(function* (steered: ReadonlyArray<string>) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* orchestrator.dispatch({
    type: "thread.create",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make("command:create"),
    threadId,
    projectId: null,
    title: "Steer",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    workspaceRoot: null,
    worktreePath: null,
  });
  yield* send("work");
  const { runs } = yield* until((p) => p.providerTurns.some((turn) => turn.status === "running"));
  yield* send("held");
  yield* Effect.suspend(() =>
    steered.length === 1 ? Effect.void : Effect.fail("waiting" as const),
  ).pipe(Effect.retry({ times: 400, schedule: Schedule.spaced("25 millis") }));
  yield* send("queued");
  return runs[0]!.id;
});

const itemOf = (projection: OrchestrationV2ThreadProjection, text: string) =>
  projection.turnItems.find((item) => item.type === "user_message" && item.text === text);

it.live("says that Stop dropped a steer the provider never got", () =>
  Effect.gen(function* () {
    const provider = yield* makeProvider;
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const runId = yield* steerTwice(provider.steered);
      yield* orchestrator.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make("command:stop"),
        threadId,
        runId,
      });
      const stopped = yield* until((p) => itemOf(p, "queued")?.status === "cancelled");
      assert.isTrue(
        stopped.turnItems.some(
          (item) => item.type === "system_notice" && item.message.includes('"queued"'),
        ),
      );
      assert.deepEqual(provider.steered, ["held"]);
      assert.deepEqual(yield* provider.turns, ["work"]);
    }).pipe(Effect.provide(server(provider.adapter)));
  }).pipe(Effect.scoped),
);

it.live("sends a steer the failed turn never got once, as the next turn", () =>
  Effect.gen(function* () {
    const provider = yield* makeProvider;
    yield* Effect.gen(function* () {
      yield* steerTwice(provider.steered);
      yield* provider.fail;
      const queued = (p: OrchestrationV2ThreadProjection) =>
        p.runs.filter((run) => run.userMessageId === "message:queued");
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      // A failed turn holds the messages behind it until a person continues.
      yield* until((p) => queued(p)[0]?.queueHeld === true);
      yield* orchestrator.dispatch({
        type: "queue.resume",
        commandId: CommandId.make("command:resume"),
        threadId,
      });
      yield* until((p) => queued(p)[0]?.status === "completed");
      // Its own turn ending must not send it again.
      yield* send("after");
      const done = yield* until((p) =>
        p.runs.some((run) => run.userMessageId === "message:after" && run.status === "completed"),
      );
      assert.lengthOf(queued(done), 1);
      assert.deepEqual(yield* provider.turns, ["work", "queued", "after"]);
      assert.deepEqual(provider.steered, ["held"]);
    }).pipe(Effect.provide(server(provider.adapter)));
  }).pipe(Effect.scoped),
);

it.live("keeps a steer that a server restart caught before it was sent", () =>
  Effect.gen(function* () {
    const database = Layer.succeedContext(
      yield* Layer.build(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
    );
    const before = yield* makeProvider;
    yield* steerTwice(before.steered).pipe(
      Effect.provide(server(before.adapter, { databaseLayer: database })),
    );
    const after = yield* makeProvider;
    const restarted = yield* until((p) =>
      p.runs.some((run) => run.userMessageId === "message:queued"),
    ).pipe(
      Effect.provide(server(after.adapter, { databaseLayer: database, recoverOnStartup: true })),
    );
    assert.lengthOf(
      restarted.runs.filter((run) => run.userMessageId === "message:queued"),
      1,
    );
    assert.deepEqual(before.steered, ["held"]);
  }).pipe(Effect.scoped),
);

it.live("does not send an old lost steer into a conversation that moved on", () =>
  Effect.gen(function* () {
    const database = yield* Layer.build(
      SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer)),
    );
    const databaseLayer = Layer.succeedContext(database);
    const managedFolders = Layer.succeedContext(yield* Layer.build(scratchFolders));
    const markClaimed = (attempts: number) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`UPDATE orchestration_v2_effect_outbox SET attempt_count = ${attempts}
          WHERE json_extract(payload_json, '$.messageId') = 'message:queued'`;
      }).pipe(Effect.provideContext(database));
    const first = yield* makeProvider;
    yield* steerTwice(first.steered).pipe(
      Effect.provide(server(first.adapter, { databaseLayer, managedFolders })),
    );
    // Servers before this recovery left such a steer behind and went on.
    yield* markClaimed(1);
    const second = yield* makeProvider;
    yield* send("after").pipe(
      Effect.andThen(
        // Until the provider has the turn, a restart puts it back in the queue.
        until((p) => {
          const run = p.runs.find((candidate) => candidate.userMessageId === "message:after");
          return p.providerTurns.some(
            (turn) => turn.status === "running" && turn.runAttemptId === run?.activeAttemptId,
          );
        }),
      ),
      Effect.provide(
        server(second.adapter, { databaseLayer, managedFolders, recoverOnStartup: true }),
      ),
    );
    yield* markClaimed(0);
    const third = yield* makeProvider;
    const { runs } = yield* send("last").pipe(
      Effect.andThen(until((p) => p.runs.some((run) => run.userMessageId === "message:last"))),
      Effect.provide(
        server(third.adapter, { databaseLayer, managedFolders, recoverOnStartup: true }),
      ),
    );
    assert.isFalse(runs.some((run) => run.userMessageId === "message:queued"));
  }).pipe(Effect.scoped),
);
