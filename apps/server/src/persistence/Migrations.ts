import * as HostProcess from "@seszat/shared/HostProcess";
import * as NodeSqliteClient from "@seszat/shared/nodeSqliteClient";
import * as Migrator from "effect/sql/Migrator";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlError from "effect/sql/SqlError";
import * as Option from "effect/Option";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Ref from "effect/Ref";
import * as DatabaseMigrationProgress from "./DatabaseMigrationProgress.ts";
import {
  DATABASE_MIGRATIONS_FINISHED_MESSAGE,
  DATABASE_MIGRATIONS_STARTED_MESSAGE,
  formatDatabaseMigrationProgress,
} from "@seszat/shared/databaseMigrationLog";

// Released ids are permanent; append new migrations.
export const migrationEntries = [
  [1, "InitialSchema", () => import("./Migrations/001_InitialSchema.ts")],
  [2, "PerformanceIndexes", () => import("./Migrations/002_PerformanceIndexes.ts")],
  [3, "LocalGuidance", () => import("./Migrations/003_LocalGuidance.ts")],
  [4, "GuidanceProviders", () => import("./Migrations/004_GuidanceProviders.ts")],
  [5, "PersonalWork", () => import("./Migrations/005_PersonalWork.ts")],
  [6, "RefreshLinkLabelSearchText", () => import("./Migrations/006_RefreshLinkLabelSearchText.ts")],
  [7, "DropUnusedNodeAndTurnItemIndexes", () => import("./Migrations/007_DropUnusedNodeAndTurnItemIndexes.ts")],
  [8, "TurnItemFoldPlanningIndexes", () => import("./Migrations/008_TurnItemFoldPlanningIndexes.ts")],
  [9, "LimitRecoveryWakeIndex", () => import("./Migrations/009_LimitRecoveryWakeIndex.ts")],
  [10, "PendingHandoffIndex", () => import("./Migrations/010_PendingHandoffIndex.ts")],
  [11, "ThreadWorktreeLookupIndex", () => import("./Migrations/011_ThreadWorktreeLookupIndex.ts")],
  [12, "IssueThreadIndex", () => import("./Migrations/012_IssueThreadIndex.ts")],
  [13, "ScheduledTaskSendMode", () => import("./Migrations/013_ScheduledTaskSendMode.ts")],
  [14, "SubagentResultTransferIndex", () => import("./Migrations/014_SubagentResultTransferIndex.ts")],
  [15, "EffectOutboxPruneIndex", () => import("./Migrations/015_EffectOutboxPruneIndex.ts")],
  [16, "WorkflowStepThreadIndex", () => import("./Migrations/016_WorkflowStepThreadIndex.ts")],
  [17, "HomeWidgets", () => import("./Migrations/017_HomeWidgets.ts")],
  [18, "HomeWidgetInlineWorkOutput", () => import("./Migrations/018_HomeWidgetInlineWorkOutput.ts")],
  [19, "ActiveThreadGroupIndex", () => import("./Migrations/019_ActiveThreadGroupIndex.ts")],
  [20, "WebhookTaskDueIndex", () => import("./Migrations/020_WebhookTaskDueIndex.ts")],
  [21, "GuestShareLookupIndex", () => import("./Migrations/021_GuestShareLookupIndex.ts")],
  [22, "RunUpdatedEventIndex", () => import("./Migrations/022_RunUpdatedEventIndex.ts")],
  [23, "WorkflowRunsByWorkflowIndex", () => import("./Migrations/023_WorkflowRunsByWorkflowIndex.ts")],
  [24, "WorkflowExpiryIndexes", () => import("./Migrations/024_WorkflowExpiryIndexes.ts")],
  [25, "WorkflowRunningStepIndex", () => import("./Migrations/025_WorkflowRunningStepIndex.ts")],
  [26, "FreshContextRunIndex", () => import("./Migrations/026_FreshContextRunIndex.ts")],
  [27, "WorkflowRunsParentWaitIndex", () => import("./Migrations/027_WorkflowRunsParentWaitIndex.ts")],
  [28, "LiveRunForkIndex", () => import("./Migrations/028_LiveRunForkIndex.ts")],
  [29, "ProjectSettledThreadsIndex", () => import("./Migrations/029_ProjectSettledThreadsIndex.ts")],
  [30, "TimelineHistoryReadIndexes", () => import("./Migrations/030_TimelineHistoryReadIndexes.ts")],
  [31, "LegacyCommandReceiptsIndex", () => import("./Migrations/031_LegacyCommandReceiptsIndex.ts")],
  [32, "ThreadMessageCjkSearch", () => import("./Migrations/032_ThreadMessageCjkSearch.ts")],
  [33, "ProviderThreadNativeIdIndex", () => import("./Migrations/033_ProviderThreadNativeIdIndex.ts")],
  [34, "EffectClaimIndex", () => import("./Migrations/034_EffectClaimIndex.ts")],
  [35, "ActiveShellIndexDelegatedFrom", () => import("./Migrations/035_ActiveShellIndexDelegatedFrom.ts")],
  [36, "ApplicationEventInputs", () => import("./Migrations/036_ApplicationEventInputs.ts")],
  [37, "DevLinks", () => import("./Migrations/037_DevLinks.ts")],
  [38, "FileDelivery", () => import("./Migrations/038_FileDelivery.ts")],
  [39, "ScheduledTaskBackground", () => import("./Migrations/039_ScheduledTaskBackground.ts")],
  [40, "ScheduledTaskOccurrences", () => import("./Migrations/040_ScheduledTaskOccurrences.ts")],
] as const;

export const migrationManifest = migrationEntries.map(([id, name]) => [id, name] as const);

// Startup screens warn before steps that scan or rewrite every turn item, event, or message.
const LONG_MIGRATION_IDS: ReadonlySet<number> = new Set([6, 8, 18, 22, 30, 32]);

/** `PRAGMA application_id` of this database format ("SZT1"). Other applications, Seszat
 * included, leave it 0. */
export const DATABASE_APPLICATION_ID = 0x535a5431;

/** Whether this database is in this format or still empty. Read-only, so setup runs it before
 * any statement that could write to a file another application owns. */
export const checkDatabaseFormat = Effect.fn("checkDatabaseFormat")(function* (
  databasePath?: string,
) {
  const sql = yield* SqlClient.SqlClient;
  const [header] = yield* sql<{ readonly application_id: number }>`PRAGMA application_id`;
  const applicationId = Number(header?.application_id ?? 0);
  if (applicationId === DATABASE_APPLICATION_ID) return "current" as const;
  const [schema] = yield* sql<{ readonly count: number }>`
    SELECT COUNT(*) AS count FROM sqlite_schema
  `;
  if (applicationId === 0 && schema?.count === 0) return "empty" as const;
  return yield* new Migrator.MigrationError({
    kind: "BadState",
    message: `The database${databasePath === undefined ? "" : ` at ${databasePath}`} belongs to another application or an unsupported format (application id ${applicationId}), so Seszat did not open it and changed nothing. Use a separate Seszat home, or move that database aside.`,
  });
});

// SQLite skips overflow pages during index builds, defeating filesystem read-ahead.
// Closing another descriptor here would drop SQLite's POSIX locks. Only a child opens the file.
const migrationPrefetch = Effect.fn("migrationPrefetch")(
  function* () {
    const platform = yield* HostProcess.Platform;
    if (platform !== "darwin" && platform !== "linux") return;
    const spawner = yield* Effect.serviceOption(ChildProcessSpawner.ChildProcessSpawner);
    if (Option.isNone(spawner)) return;
    const sql = yield* SqlClient.SqlClient;
    const [db] = yield* sql<{ file: string; bytes: number }>`
      SELECT file, page_count * page_size AS bytes
      FROM pragma_database_list, pragma_page_count, pragma_page_size
      WHERE name = 'main'
    `;
    const MiB = 1024 * 1024;
    if (!db?.file || db.bytes < 128 * MiB) return;
    const readCommand = (skip: number, count: number) =>
      ChildProcess.make(
        "/bin/dd",
        [`if=${db.file}`, "of=/dev/null", `bs=${MiB}`, `skip=${skip}`, `count=${count}`],
        {
          stdin: "ignore",
          stdout: "ignore",
          stderr: "ignore",
          ...(platform === "linux" ? { forceKillAfter: "2 seconds" } : {}),
        },
      );

    if (platform === "darwin") {
      const totalMemory = yield* HostProcess.TotalMemoryBytes;
      yield* spawner.value.spawn(readCommand(0, Math.floor(totalMemory() / 2 / MiB)));
      return;
    }

    // Node accounts for the process's cgroup limit. Leave room for the WAL and other allocations.
    const available = yield* HostProcess.AvailableMemoryBytes;
    const count = Math.min(
      Math.ceil(db.bytes / (4 * MiB)),
      Math.floor((available() * 0.75) / (4 * MiB)),
    );
    if (count < 1) return;
    // exitCode scopes each child to its read so a failure stops the other readers before migrations run.
    const read = Effect.fn("Migrations.readRange")(function* (skip: number) {
      const code = yield* spawner.value.exitCode(readCommand(skip, count));
      if (code !== 0) return yield* Effect.fail(code);
    });
    return Effect.forEach([0, count, 2 * count, 3 * count], read, {
      concurrency: "unbounded",
      discard: true,
    }).pipe(Effect.ignore);
  },
  Effect.catch(() => Effect.undefined),
);

const makeMigrationLoader = (throughId?: number): Migrator.Loader<never> =>
  Effect.succeed(
    migrationEntries
      .filter(([id]) => throughId === undefined || id <= throughId)
      .map(([id, name, load]) => [id, name, Effect.promise(load)] as const),
  );

const manifestNames = new Map<number, string>(migrationManifest);
export const BUILD_MIGRATION_HEAD = Math.max(...migrationManifest.map(([id]) => id));
type MigrationRow = { readonly id: number; readonly name: string };

// The migrator skips every id up to the highest recorded, whatever its name.
function migrationHistoryProblem(
  recorded: ReadonlyArray<MigrationRow>,
  throughId: number,
  refuseNewer: boolean,
) {
  const unknown = recorded.findLast(
    ({ id }) => !manifestNames.has(id) && (refuseNewer || id <= BUILD_MIGRATION_HEAD),
  );
  if (unknown) {
    return `This Seszat build does not support database migration ${unknown.id}_${unknown.name}. Its latest migration is ${BUILD_MIGRATION_HEAD}. Start the build that wrote the database or update to a release that includes this migration.`;
  }
  const latest = recorded.at(-1)?.id ?? 0;
  const names = new Map(recorded.map(({ id, name }) => [id, name]));
  const skipped = migrationManifest.flatMap(([id, name]) => {
    if (id > latest || id > throughId) return [];
    const actual = names.get(id);
    return actual === name ? [] : [`${id}_${name} (recorded: ${actual ?? "nothing"})`];
  });
  if (skipped.length === 0) return undefined;
  return `This database's migration history would skip required schema migrations: ${skipped.join(", ")}. The migrator skips every id up to the highest recorded id (${latest}), regardless of name. It was probably written by a different build. Start the build that wrote it, or report this migration history so an upgrade path can be added.`;
}

/** Refuses another format and any history this build cannot migrate. Read-only, so callers run
 * it before any statement that could write. Migrations a newer build recorded are returned for a
 * warning: this build starts and leaves their schema as is. Maintenance refuses them instead. */
export const checkMigrations = Effect.fn("checkMigrations")(function* (
  throughId = BUILD_MIGRATION_HEAD,
  options?: { readonly refuseNewer?: boolean },
) {
  const sql = yield* SqlClient.SqlClient;
  const format = yield* checkDatabaseFormat();
  if (format === "empty") return { format, latest: 0, newer: [] };
  const tables = yield* sql`
    SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'effect_sql_migrations'
  `;
  if (tables.length === 0) return { format, latest: 0, newer: [] };
  const recorded = yield* sql<MigrationRow>`
    SELECT migration_id AS id, name FROM effect_sql_migrations ORDER BY migration_id
  `;
  const reason = migrationHistoryProblem(recorded, throughId, options?.refuseNewer === true);
  if (reason !== undefined) {
    return yield* new Migrator.MigrationError({ kind: "BadState", message: reason });
  }
  const newer = recorded.flatMap(({ id, name }) =>
    id > BUILD_MIGRATION_HEAD ? [`${id}_${name}`] : [],
  );
  return { format, latest: recorded.at(-1)?.id ?? 0, newer };
});

export const isDatabaseBusy = (cause: unknown) =>
  SqlError.isSqlError(cause) && cause.reason._tag === "LockTimeoutError";

// Closing a writer can checkpoint a WAL left by a crashed server, even without a single write.
export const checkDatabaseFile = Effect.fn("checkDatabaseFile")(function* (
  filename: string,
  options?: {
    readonly writerWorker?: boolean;
    readonly sqliteClientLayer?: typeof NodeSqliteClient.layer;
    readonly refuseNewer?: boolean;
  },
) {
  const clientLayer = options?.sqliteClientLayer ?? NodeSqliteClient.layer;
  yield* checkDatabaseFormat(filename).pipe(
    Effect.andThen(
      checkMigrations(
        BUILD_MIGRATION_HEAD,
        options?.refuseNewer === undefined ? {} : { refuseNewer: options.refuseNewer },
      ),
    ),
    Effect.provide(
      clientLayer({
        ...(options?.writerWorker === undefined ? {} : { writerWorker: options.writerWorker }),
        filename,
        readonly: true,
      }),
    ),
  );
});

const run = Migrator.make({});

export interface RunMigrationsOptions {
  readonly toMigrationInclusive?: number | undefined;
}

export const runMigrations = Effect.fn("runMigrations")(function* ({
  toMigrationInclusive,
}: RunMigrationsOptions = {}) {
  const sql = yield* SqlClient.SqlClient;
  const progress = yield* Effect.serviceOption(DatabaseMigrationProgress.DatabaseMigrationProgress);
  const { format, latest: latestRecordedId } = yield* checkMigrations(toMigrationInclusive);
  if (format === "empty") {
    yield* sql.unsafe(`PRAGMA application_id = ${DATABASE_APPLICATION_ID}`);
  }
  // The desktop waits past its readiness budget until the finished line follows this one.
  if (latestRecordedId < (toMigrationInclusive ?? BUILD_MIGRATION_HEAD)) {
    yield* Effect.log(DATABASE_MIGRATIONS_STARTED_MESSAGE);
  }
  const pending = migrationEntries.filter(
    ([id]) =>
      id > latestRecordedId && (toMigrationInclusive === undefined || id <= toMigrationInclusive),
  );
  // One transaction per migration: an index build on a large database can take minutes, and a
  // restart then resumes after the last finished migration instead of rolling all of them back.
  const executedMigrations: Array<readonly [id: number, name: string]> = [];
  yield* Effect.gen(function* () {
    const prefetch =
      latestRecordedId > 0 && pending.some(([id]) => id === 4 || id === 14 || id === 18)
        ? yield* migrationPrefetch()
        : undefined;
    for (const [index, [id, name]] of pending.entries()) {
      const step = {
        current: index + 1,
        total: pending.length,
        ...(LONG_MIGRATION_IDS.has(id) || (index === 0 && prefetch) ? { long: true } : {}),
      };
      if (Option.isSome(progress)) {
        yield* Ref.set(progress.value.current, step);
      }
      if (latestRecordedId > 0) {
        yield* Effect.log(formatDatabaseMigrationProgress(step)).pipe(
          Effect.annotateLogs({
            migration: `${id}_${name}`,
            progress: `${index + 1} of ${pending.length}`,
          }),
        );
      }
      if (index === 0 && prefetch) yield* prefetch;
      executedMigrations.push(...(yield* run({ loader: makeMigrationLoader(id) })));
    }
  }).pipe(
    Effect.scoped,
    Effect.ensuring(Option.isSome(progress) ? Ref.set(progress.value.current, null) : Effect.void),
  );
  const migrations = executedMigrations.map(([id, name]) => `${id}_${name}`);
  yield* migrations.length === 0
    ? Effect.logDebug("Database schema is current")
    : Effect.log(DATABASE_MIGRATIONS_FINISHED_MESSAGE).pipe(Effect.annotateLogs({ migrations }));

  return executedMigrations;
});
