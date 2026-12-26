import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import { layerTest as configLayer } from "../config.ts";
import { make } from "./WorkspaceStorageReservations.ts";

const GiB = 1024 ** 3;
const layer = configLayer(process.cwd(), { prefix: "storage-reservations-test-" }).pipe(
  Layer.provideMerge(NodeServices.layer),
);

/** 100 GiB volumes keep 15 GiB free, so 36 GiB free fits exactly two 10 GiB setups. */
const reservationsWith = (free: { bytes: number }, onProbe: Effect.Effect<void> = Effect.void) =>
  make({
    setupBytes: Effect.succeed(10 * GiB),
    volume: (directory) => Effect.succeed(directory.startsWith("/other") ? 2n : 1n),
    disk: () =>
      Effect.suspend(() => {
        const freeBytes = free.bytes;
        return onProbe.pipe(
          Effect.andThen(Effect.yieldNow),
          Effect.as({ freeBytes, totalBytes: 100 * GiB, used: 0 }),
        );
      }),
  });

it.effect("admits only the concurrent preparations that fit on each volume", () =>
  Effect.gen(function* () {
    const { reserve, volumes } = yield* reservationsWith({ bytes: 36 * GiB });
    const attempt = (operationId: string, directory = "/work") =>
      reserve({ operationId, directory }).pipe(Effect.exit);
    const exits = yield* Effect.forEach(["a", "b", "c", "d"], (id) => attempt(id), {
      concurrency: "unbounded",
    });
    assert.equal(exits.filter(Exit.isSuccess).length, 2);
    const refusal = yield* reserve({ operationId: "e", directory: "/work" }).pipe(Effect.flip);
    assert.equal(refusal.reservedBytes, 20 * GiB);
    assert.isTrue(refusal.waitsForOthers);
    // The nested step of an admitted operation shares its reservation.
    assert.isTrue(Exit.isSuccess(yield* attempt("a")));
    assert.isTrue(Exit.isSuccess(yield* attempt("e", "/other")));
    assert.deepEqual(yield* volumes, [
      { volume: "1", active: 2, reservedBytes: 20 * GiB },
      { volume: "2", active: 1, reservedBytes: 10 * GiB },
    ]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.effect("returns the space when a preparation fails or is cancelled", () =>
  Effect.gen(function* () {
    const free = { bytes: 26 * GiB };
    const { reserve } = yield* reservationsWith(free);
    const hold = (operationId: string) => reserve({ operationId, directory: "/work" });
    const failed = yield* hold("fails").pipe(
      Effect.andThen(Effect.fail("setup failed")),
      Effect.scoped,
      Effect.exit,
    );
    assert.isTrue(Exit.isFailure(failed));
    const held = yield* Deferred.make<void>();
    const running = yield* hold("cancelled").pipe(
      Effect.andThen(Deferred.succeed(held, undefined)),
      Effect.andThen(Effect.never),
      Effect.scoped,
      Effect.forkChild,
    );
    yield* Deferred.await(held);
    assert.isTrue((yield* hold("next").pipe(Effect.scoped, Effect.flip)).waitsForOthers);
    yield* Fiber.interrupt(running);
    yield* hold("next").pipe(Effect.scoped);
    free.bytes = 20 * GiB;
    assert.isFalse((yield* hold("next").pipe(Effect.scoped, Effect.flip)).waitsForOthers);
  }).pipe(Effect.provide(layer)),
);

// Catches admitting against free space measured before a preparation's last writes.
it.effect("still counts a preparation that ends while free space is being measured", () =>
  Effect.gen(function* () {
    const first = yield* Scope.make();
    let probes = 0;
    const { reserve } = yield* reservationsWith(
      { bytes: 26 * GiB },
      Effect.suspend(() => (++probes === 2 ? Scope.close(first, Exit.void) : Effect.void)),
    );
    yield* reserve({ operationId: "first", directory: "/work" }).pipe(Scope.provide(first));
    const second = reserve({ operationId: "second", directory: "/work" }).pipe(Effect.scoped);
    assert.equal((yield* Effect.flip(second)).reservedBytes, 10 * GiB);
    yield* second;
  }).pipe(Effect.provide(layer)),
);

it.effect("retries after reclaiming on the managed volume only for a real shortage", () =>
  Effect.gen(function* () {
    let freeBytes = 17 * GiB;
    const recoveries: string[] = [];
    const options = {
      disk: () => Effect.sync(() => ({ freeBytes, totalBytes: 100 * GiB, used: 0.83 })),
      volume: (directory: string) => Effect.succeed(directory === "/external" ? 2n : 1n),
      recover: (directory: string) =>
        Effect.sync(() => {
          recoveries.push(directory);
          freeBytes += 4 * GiB;
        }),
    };
    const service = yield* make(options);
    const attempt = (id: string) => service.reserve({ operationId: id, directory: id });
    yield* Effect.flip(attempt("/external"));
    yield* attempt("/managed");
    assert.isTrue((yield* Effect.flip(attempt("/wait"))).waitsForOthers);
    assert.deepEqual(recoveries, ["/managed"]);
    assert.deepEqual(yield* (yield* make(options)).volumes, []);
    freeBytes = GiB;
    yield* TestClock.adjust("1 minute");
    assert.isFalse((yield* Effect.flip(attempt("/still-low"))).waitsForOthers);
    assert.deepEqual(recoveries, ["/managed", "/still-low"]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.effect("does not queue more disk sweeps during a long recovery or the minute after it", () =>
  Effect.gen(function* () {
    const started = yield* Deferred.make<void>();
    const finish = yield* Deferred.make<void>();
    let sweeps = 0;
    const { recover } = yield* make({
      volume: () => Effect.succeed(1n),
      recover: () =>
        Effect.gen(function* () {
          sweeps++;
          yield* Deferred.succeed(started, undefined);
          if (sweeps === 1) yield* Deferred.await(finish);
        }),
    });
    const first = yield* recover("/work").pipe(Effect.forkChild);
    yield* Deferred.await(started);
    yield* TestClock.adjust("6 minutes");
    yield* recover("/home");
    assert.equal(sweeps, 1);
    yield* Deferred.succeed(finish, undefined);
    yield* Fiber.join(first);
    yield* recover("/work");
    assert.equal(sweeps, 1);
    yield* TestClock.adjust("1 minute");
    yield* recover("/work");
    assert.equal(sweeps, 2);
  }).pipe(Effect.provide(layer)),
);
