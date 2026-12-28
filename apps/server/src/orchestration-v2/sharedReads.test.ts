import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import { makeSharedReads } from "./sharedReads.ts";

/** Each read reports the value committed when it started, then waits for its gate. */
const gatedReads = Effect.gen(function* () {
  const gates = [yield* Deferred.make<void>(), yield* Deferred.make<void>()];
  const started = [yield* Deferred.make<void>(), yield* Deferred.make<void>()];
  const state = { committed: 1, reads: 0 };
  const read = Effect.gen(function* () {
    const index = state.reads++;
    const value = state.committed;
    yield* Deferred.succeed(started[index]!, undefined);
    yield* Deferred.await(gates[index]!);
    return value;
  });
  return { gates, started, state, read };
});

// Catches a caller joining a read that started before it asked: it would miss its own write.
it.effect("shares one later read between callers that ask while another runs", () =>
  Effect.gen(function* () {
    const { gates, started, state, read } = yield* gatedReads;
    const share = makeSharedReads<number>();
    const first = yield* Effect.forkChild(share("thread", read));
    yield* Deferred.await(started[0]!);
    state.committed = 2;
    const later = yield* Effect.forkChild(
      Effect.all([share("thread", read), share("thread", read), share("thread", read)], {
        concurrency: "unbounded",
      }),
    );
    yield* Effect.yieldNow;
    yield* Deferred.succeed(gates[0]!, undefined);
    yield* Deferred.succeed(gates[1]!, undefined);
    assert.strictEqual(yield* Fiber.join(first), 1);
    assert.deepStrictEqual(yield* Fiber.join(later), [2, 2, 2]);
    assert.strictEqual(state.reads, 2);
  }),
);

// Catches a client that disconnects taking the read away from the others that wait for it.
it.effect("reads again for the waiting callers when the reading one is interrupted", () =>
  Effect.gen(function* () {
    const { gates, started, state, read } = yield* gatedReads;
    const share = makeSharedReads<number>();
    const gone = yield* Effect.forkChild(share("thread", read));
    yield* Deferred.await(started[0]!);
    const waiting = yield* Effect.forkChild(share("thread", read));
    yield* Effect.yieldNow;
    yield* Fiber.interrupt(gone);
    yield* Deferred.succeed(gates[1]!, undefined);
    assert.strictEqual(yield* Fiber.join(waiting), 1);
    assert.strictEqual(state.reads, 2);
  }),
);
