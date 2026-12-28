import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CheckpointScopeId,
  CommandId,
  MessageId,
  NodeId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
} from "@seszat/contracts";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  EffectOutboxV2,
  layer as outboxLayer,
  type OrchestrationEffectRequestV2,
} from "./EffectOutbox.ts";
import {
  layerWithOptions,
  OrchestrationEffectExecutorV2,
  runDaemonWithOptions,
} from "./EffectWorker.ts";

const threadId = ThreadId.make("thread:steer-queue");
const workerId = "steer-queue-worker";
const storage = outboxLayer.pipe(
  Layer.provideMerge(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
);

const effect = (id: string, request: OrchestrationEffectRequestV2) => ({
  id,
  commandId: CommandId.make(`command:${id}`),
  threadId,
  request,
});
const steer = (id: string) =>
  effect(id, {
    type: "provider-turn.steer",
    providerSessionId: ProviderSessionId.make("session"),
    providerThreadId: ProviderThreadId.make("provider-thread"),
    providerTurnId: ProviderTurnId.make("provider-turn"),
    messageId: MessageId.make(`message:${id}`),
  });
const start = (id: string) =>
  effect(id, { type: "provider-turn.start", runId: RunId.make(`run:${id}`) });
const capture = effect("capture", {
  type: "checkpoint.capture",
  runId: RunId.make("run:capture"),
  scopeId: CheckpointScopeId.make("scope:capture"),
});
const location = effect("location", {
  type: "conversation.location.change",
  operationId: CommandId.make("operation:location"),
});
const allocation = effect("allocation", {
  type: "model-routing.allocate",
  parentRunId: RunId.make("run:parent"),
  parentNodeId: NodeId.make("node:parent"),
  taskId: NodeId.make("node:task"),
  sourceCommandId: CommandId.make("command:delegate"),
  requirements: {
    role: "implementer",
    complexity: "standard",
    excludeFamilies: [],
    differentFromTaskIds: [],
  },
  runtimeMode: "auto",
  interactionMode: "default",
});

const claim = Effect.gen(function* () {
  const outbox = yield* EffectOutboxV2;
  return Option.getOrUndefined(yield* outbox.claimNext({ workerId }))?.id;
});

for (const preparation of [location, allocation]) {
  it.effect(`steers pass a running ${preparation.request.type} in the order they were sent`, () =>
    Effect.gen(function* () {
      const outbox = yield* EffectOutboxV2;
      yield* outbox.enqueue([preparation]);
      assert.equal(yield* claim, preparation.id);
      yield* outbox.enqueue([steer("first")]);
      yield* outbox.enqueue([steer("second")]);
      yield* outbox.enqueue([start("next-turn")]);

      assert.equal(yield* claim, "first");
      assert.isUndefined(yield* claim);
      yield* outbox.succeed({ effectId: "first", workerId });
      assert.equal(yield* claim, "second");
      yield* outbox.succeed({ effectId: "second", workerId });

      // The next turn needs the workspace, so it still waits for it.
      assert.isUndefined(yield* claim);
      yield* outbox.succeed({ effectId: preparation.id, workerId });
      assert.equal(yield* claim, "next-turn");
    }).pipe(Effect.provide(storage)),
  );
}

for (const earlier of [start("starting-turn"), capture]) {
  it.effect(`a steer still waits for an earlier ${earlier.request.type}`, () =>
    Effect.gen(function* () {
      const outbox = yield* EffectOutboxV2;
      yield* outbox.enqueue([earlier]);
      assert.equal(yield* claim, earlier.id);
      yield* outbox.enqueue([location]);
      yield* outbox.enqueue([steer("steer")]);
      assert.isUndefined(yield* claim);
      yield* outbox.succeed({ effectId: earlier.id, workerId });
      assert.equal(yield* claim, "location");
      assert.equal(yield* claim, "steer");
    }).pipe(Effect.provide(storage)),
  );
}

it.live("the worker delivers a steer once while a workspace is still being prepared", () =>
  Effect.gen(function* () {
    const preparing = yield* Deferred.make<void>();
    const prepared = yield* Deferred.make<void>();
    const steered = yield* Deferred.make<void>();
    const executed: Array<string> = [];
    const executor = Layer.succeed(OrchestrationEffectExecutorV2, {
      execute: ({ id }) =>
        Effect.gen(function* () {
          executed.push(id);
          if (id === location.id) {
            yield* Deferred.succeed(preparing, undefined);
            yield* Deferred.await(prepared);
          } else yield* Deferred.succeed(steered, undefined);
        }),
    });
    yield* Effect.gen(function* () {
      const outbox = yield* EffectOutboxV2;
      yield* runDaemonWithOptions().pipe(Effect.forkScoped);
      yield* outbox.enqueue([location]);
      yield* outbox.notifyAvailable();
      yield* Deferred.await(preparing);
      yield* outbox.enqueue([steer("steer")]);
      yield* outbox.notifyAvailable();
      assert.isTrue(
        Option.isSome(yield* Deferred.await(steered).pipe(Effect.timeoutOption("2 seconds"))),
        "the steer waited for the workspace",
      );
      yield* Deferred.succeed(prepared, undefined);
      yield* outbox.awaitSettled(location.id);
      assert.deepEqual(executed, ["location", "steer"]);
    }).pipe(
      Effect.scoped,
      Effect.provide(layerWithOptions().pipe(Layer.provideMerge(storage), Layer.provide(executor))),
    );
  }),
);
