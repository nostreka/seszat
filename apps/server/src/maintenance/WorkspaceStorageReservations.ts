import type { ManagedStoragePreview, StorageCleanupSettings } from "@seszat/contracts";
import type { WorkspaceMaintenanceService } from "./WorkspaceMaintenanceService.ts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import { ServerConfig } from "../config.ts";
import {
  worktreeDisk,
  worktreeMinimumFreeBytes,
  worktreeVolume,
} from "../workspace/worktreeDisk.ts";

const GiB = 1024 ** 3;
const gib = (bytes: number) => `${(bytes / GiB).toFixed(1)} GiB`;

/** Room for one workspace's checkout, dependencies and generated files. */
export const DEFAULT_WORKSPACE_SETUP_BYTES = 5 * GiB;

export class WorkspaceStorageReservationError extends Schema.TaggedError<WorkspaceStorageReservationError>()(
  "WorkspaceStorageReservationError",
  {
    directory: Schema.String,
    freeBytes: Schema.Number,
    /** Held on the same volume by other preparations. */
    reservedBytes: Schema.Number,
    /** The volume's minimum free space plus this preparation's estimate. */
    requiredBytes: Schema.Number,
  },
) {
  /** The volume has room once the other preparations finish; nothing needs to be deleted. */
  get waitsForOthers() {
    return this.freeBytes >= this.requiredBytes;
  }

  override get message() {
    const needs = `Preparing a workspace requires ${gib(this.requiredBytes)} free on this volume; ${gib(this.freeBytes)} is free`;
    return this.reservedBytes === 0
      ? `${needs}. Free some space and try again.`
      : `${needs} and other preparations hold ${gib(this.reservedBytes)}. ${
          this.waitsForOthers ? "Try again when they finish." : "Free some space and try again."
        }`;
  }
}

export class WorkspaceStorageReservations extends Context.Service<
  WorkspaceStorageReservations,
  {
    readonly recover: (directory: string) => Effect.Effect<void>;
    readonly volumes: Effect.Effect<ManagedStoragePreview["volumes"]>;
    /**
     * Holds room for one workspace setup until the scope closes. Repeating an `operationId`
     * that already holds room on the volume adds nothing, so nested steps can each ask.
     */
    readonly reserve: (input: {
      readonly operationId: string;
      /** Defaults to where Seszat prepares worktrees. It need not exist yet. */
      readonly directory?: string | undefined;
    }) => Effect.Effect<void, WorkspaceStorageReservationError, Scope.Scope>;
  }
>()("@seszat/server/maintenance/WorkspaceStorageReservations") {}

interface VolumeReservations {
  readonly admission: Semaphore.Semaphore;
  readonly held: Map<string, number>;
}

export const make = Effect.fn("WorkspaceStorageReservations.make")(function* (options?: {
  /** Read for every reservation, so a changed setting applies to the next one. */
  readonly setupBytes?: Effect.Effect<number>;
  readonly recover?: (directory: string) => Effect.Effect<void>;
  readonly volume?: typeof worktreeVolume;
  readonly disk?: typeof worktreeDisk;
}) {
  const config = yield* ServerConfig;
  const path = yield* Path.Path;
  const setupBytes = options?.setupBytes ?? Effect.succeed(DEFAULT_WORKSPACE_SETUP_BYTES);
  const volumeOf = options?.volume ?? worktreeVolume;
  const diskOf = options?.disk ?? worktreeDisk;
  const volumes = new Map<bigint, VolumeReservations>();
  const sweep = yield* Semaphore.make(1);
  let retryAfter = 0;

  const recover = Effect.fn("WorkspaceStorageReservations.recover")(function* (directory: string) {
    const reclaim = options?.recover;
    if (!reclaim) return;
    const device = yield* volumeOf(directory, path);
    if (device === null || device !== (yield* volumeOf(config.worktreesDir, path))) return;
    // A sweep can take several minutes. Other callers recheck space without queuing another
    // sweep, and the cooldown starts when this one finishes.
    yield* sweep.withPermitsIfAvailable(1)(
      Effect.gen(function* () {
        if ((yield* Clock.currentTimeMillis) < retryAfter) return;
        yield* reclaim(directory);
        retryAfter = (yield* Clock.currentTimeMillis) + 60_000;
      }),
    );
  });

  const reserve = Effect.fn("WorkspaceStorageReservations.reserve")(function* (input: {
    readonly operationId: string;
    readonly directory?: string | undefined;
  }) {
    const directory = input.directory ?? config.worktreesDir;
    const device = yield* volumeOf(directory, path);
    // An unreadable volume does not block work, as with the plain free space check.
    if (device === null) return;
    let volume = volumes.get(device);
    if (volume === undefined) {
      volume = { admission: Semaphore.makeUnsafe(1), held: new Map() };
      volumes.set(device, volume);
    }
    const { admission, held } = volume;
    yield* admission.withPermits(1)(
      Effect.gen(function* () {
        if (held.has(input.operationId)) return;
        const bytes = yield* setupBytes;
        // Sum before probing: a preparation that ends in between must not free room its
        // final writes already used but this probe has not seen.
        const reservedBytes = [...held.values()].reduce((sum, value) => sum + value, 0);
        let disk = yield* diskOf(directory, path);
        if (disk === null) return;
        const requiredBytes = worktreeMinimumFreeBytes(disk.totalBytes) + bytes;
        // A reservation that will shortly be released is not a reason to delete anything.
        if (disk.freeBytes < requiredBytes && options?.recover) {
          yield* recover(directory);
          const after = yield* diskOf(directory, path);
          if (after !== null) disk = after;
        }
        if (disk.freeBytes - reservedBytes < requiredBytes)
          return yield* new WorkspaceStorageReservationError({
            directory,
            freeBytes: disk.freeBytes,
            reservedBytes,
            requiredBytes,
          });
        yield* Effect.acquireRelease(
          Effect.sync(() => held.set(input.operationId, bytes)),
          () => Effect.sync(() => held.delete(input.operationId)),
        );
      }),
    );
  });

  return WorkspaceStorageReservations.of({
    reserve,
    recover,
    volumes: Effect.sync(() =>
      [...volumes].flatMap(([device, { held }]) =>
        held.size === 0
          ? []
          : [
              {
                volume: String(device),
                active: held.size,
                reservedBytes: [...held.values()].reduce((sum, bytes) => sum + bytes, 0),
              },
            ],
      ),
    ),
  });
});

/** Bounds a broken host only: hundreds of worktrees take minutes when their files are not cached. */
const PREVIEW_TIMEOUT = "10 minutes";
const PREVIEW_MEASURE_MS = 60_000;

export const managedStoragePreview = Effect.fn("managedStoragePreview")(function* (
  maintenance: WorkspaceMaintenanceService["Service"],
  reservations: WorkspaceStorageReservations["Service"],
  settings: StorageCleanupSettings,
) {
  const report = yield* maintenance
    .run({
      apply: false,
      managedOnly: true,
      measureGenerated: true,
      measureMs: PREVIEW_MEASURE_MS,
      ...(settings.managedRetention && { retention: settings.managedRetention }),
      budgetGiB: settings.managedBudgetGiB,
    })
    .pipe(
      Effect.timeout(PREVIEW_TIMEOUT),
      Effect.orElseSucceed(() => null),
    );
  const largest = (report?.entries ?? [])
    .flatMap((entry) =>
      entry.owner.kind === "thread" && entry.owner.id && entry.logicalBytes !== undefined
        ? [
            {
              threadId: entry.owner.id,
              logicalBytes:
                entry.logicalBytes +
                (entry.generated?.build ?? 0) +
                (entry.generated?.dependency ?? 0),
              // File lengths alone cannot establish exclusive block ownership on cloning filesystems.
              reclaimableBytes: entry.status === "eligible" || entry.generated ? null : 0,
              reason: entry.reason,
            },
          ]
        : [],
    )
    .sort((a, b) => b.logicalBytes - a.logicalBytes)
    .slice(0, 10);
  return {
    volumes: yield* reservations.volumes,
    idleLogicalBytes: report?.idleLogicalBytes ?? 0,
    expiredBuildBytes:
      report?.entries.reduce((sum, entry) => sum + (entry.generated?.build ?? 0), 0) ?? 0,
    expiredDependencyBytes:
      report?.entries.reduce((sum, entry) => sum + (entry.generated?.dependency ?? 0), 0) ?? 0,
    protectedCount: report?.entries.filter((entry) => entry.status === "protected").length ?? 0,
    complete:
      report !== null &&
      report.status === "completed" &&
      report.warnings.length === 0 &&
      report.entries.every((e) => e.generated?.complete !== false),
    largest,
    ...(report && {
      removals: report.entries
        .flatMap(({ path, reason, inactiveSince, removal }) =>
          removal ? [{ ...removal, path, reason, inactiveSince }] : [],
        )
        .sort((a, b) => (b.bytes ?? 0) - (a.bytes ?? 0)),
    }),
  } satisfies ManagedStoragePreview;
});
