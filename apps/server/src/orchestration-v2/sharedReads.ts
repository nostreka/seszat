import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";

interface SharedRead<A> {
  readonly turn: Semaphore.Semaphore;
  callers: number;
  last?: { readonly startedAt: number; readonly value: A };
}

/**
 * Lets identical reads that wait for each other share one result. Several clients often ask for
 * the same snapshot within milliseconds, and building it once per client blocks everyone else.
 *
 * One read per key runs at a time. A caller takes an earlier caller's result only when that read
 * started after the caller asked, so it always sees what was committed before its own request.
 * Results live only while somebody waits for them, and failures are never shared.
 */
export function makeSharedReads<A>() {
  const entries = new Map<string, SharedRead<A>>();
  let clock = 0;

  return <E, R>(key: string, read: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const entry: SharedRead<A> = entries.get(key) ?? {
          turn: Semaphore.makeUnsafe(1),
          callers: 0,
        };
        entries.set(key, entry);
        entry.callers++;
        return { entry, askedAt: ++clock };
      }),
      ({ entry, askedAt }) =>
        Effect.gen(function* () {
          if (entry.last !== undefined && entry.last.startedAt > askedAt) return entry.last.value;
          // Requests that arrived in the same event loop pass can still join this read.
          yield* Effect.yieldNow;
          const startedAt = ++clock;
          const value = yield* read;
          entry.last = { startedAt, value };
          return value;
        }).pipe(entry.turn.withPermits(1)),
      ({ entry }) =>
        Effect.sync(() => {
          if (--entry.callers === 0) entries.delete(key);
        }),
    );
}
