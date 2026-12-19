import * as Migrator from "effect/sql/Migrator";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as DatabaseMigrationProgress from "./DatabaseMigrationProgress.ts";
import {
  DATABASE_MIGRATION_PROGRESS_MESSAGE,
  DATABASE_MIGRATIONS_FINISHED_MESSAGE,
  DATABASE_MIGRATIONS_STARTED_MESSAGE,
} from "@seszat/shared/databaseMigrationLog";

import Migration0001 from "./Migrations/001_InitialSchema.ts";
import Migration0002 from "./Migrations/002_PerformanceIndexes.ts";
import Migration0003 from "./Migrations/003_LocalGuidance.ts";
import Migration0004 from "./Migrations/004_GuidanceProviders.ts";
import Migration0005 from "./Migrations/005_PersonalWork.ts";

// Released ids are permanent; append new migrations.
export const migrationEntries = [
  [1, "InitialSchema", Migration0001],
  [2, "PerformanceIndexes", Migration0002],
  [3, "LocalGuidance", Migration0003],
  [4, "GuidanceProviders", Migration0004],
  [5, "PersonalWork", Migration0005],
] as const;

export const migrationManifest = migrationEntries.map(([id, name]) => [id, name] as const);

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

const makeMigrationLoader = (throughId?: number) =>
  Migrator.fromRecord(
    Object.fromEntries(
      migrationEntries
        .filter(([id]) => throughId === undefined || id <= throughId)
        .map(([id, name, migration]) => [`${id}_${name}`, migration]),
    ),
  );

const readRecordedMigrations = Effect.fn("readRecordedMigrations")(function* () {
  const sql = yield* SqlClient.SqlClient;
  const tables = yield* sql`
    SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'effect_sql_migrations'
  `;
  if (tables.length === 0) return [];
  return yield* sql<{
    readonly migration_id: number;
    readonly name: string;
  }>`SELECT migration_id, name FROM effect_sql_migrations`;
});

const latestMigrationId = Math.max(...migrationEntries.map(([id]) => id));

// Mirrors the Migrator, which runs only ids above the highest recorded.
export const hasPendingMigrations = Effect.fn("hasPendingMigrations")(function* () {
  const recorded = yield* readRecordedMigrations();
  return Math.max(0, ...recorded.map((row) => row.migration_id)) < latestMigrationId;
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
  if ((yield* checkDatabaseFormat()) === "empty") {
    yield* sql.unsafe(`PRAGMA application_id = ${DATABASE_APPLICATION_ID}`);
  }
  const recorded = yield* readRecordedMigrations();
  const latestRecordedId = Math.max(0, ...recorded.map((row) => row.migration_id));
  // The desktop waits past its readiness budget until the finished line follows this one.
  if (latestRecordedId < latestMigrationId) yield* Effect.log(DATABASE_MIGRATIONS_STARTED_MESSAGE);

  // The migrator skips every id up to the highest recorded, whatever its name; refuse a history
  // that would skip this build's schema.
  const recordedNames = new Map(recorded.map((row) => [row.migration_id, row.name]));
  const skipped = migrationManifest.flatMap(([id, name]) => {
    if (
      id > latestRecordedId ||
      (toMigrationInclusive !== undefined && id > toMigrationInclusive)
    ) {
      return [];
    }
    const recordedName = recordedNames.get(id);
    return recordedName === name ? [] : [`${id}_${name} (recorded: ${recordedName ?? "nothing"})`];
  });
  if (skipped.length > 0) {
    return yield* new Migrator.MigrationError({
      kind: "BadState",
      message: `This database's migration history would skip required schema migrations: ${skipped.join(", ")}. The migrator skips every id up to the highest recorded id (${latestRecordedId}), regardless of name. It was probably written by a different build. Start the build that wrote it, or report this migration history so an upgrade path can be added.`,
    });
  }

  const pending = migrationEntries.filter(
    ([id]) =>
      id > latestRecordedId && (toMigrationInclusive === undefined || id <= toMigrationInclusive),
  );
  // One transaction per migration: an index build on a large database can take minutes, and a
  // restart then resumes after the last finished migration instead of rolling all of them back.
  const executedMigrations: Array<readonly [id: number, name: string]> = [];
  yield* Effect.gen(function* () {
    for (const [index, [id, name]] of pending.entries()) {
      if (Option.isSome(progress)) {
        yield* Ref.set(progress.value.current, { current: index + 1, total: pending.length });
      }
      if (latestRecordedId > 0) {
        yield* Effect.log(
          `${DATABASE_MIGRATION_PROGRESS_MESSAGE} (${index + 1} of ${pending.length})`,
        ).pipe(
          Effect.annotateLogs({
            migration: `${id}_${name}`,
            progress: `${index + 1} of ${pending.length}`,
          }),
        );
      }
      executedMigrations.push(...(yield* run({ loader: makeMigrationLoader(id) })));
    }
  }).pipe(
    Effect.ensuring(Option.isSome(progress) ? Ref.set(progress.value.current, null) : Effect.void),
  );
  const migrations = executedMigrations.map(([id, name]) => `${id}_${name}`);
  yield* migrations.length === 0
    ? Effect.logDebug("Database schema is current")
    : Effect.log(DATABASE_MIGRATIONS_FINISHED_MESSAGE).pipe(Effect.annotateLogs({ migrations }));

  const unknown = recorded.flatMap((row) =>
    row.migration_id > latestMigrationId ? [`${row.migration_id}:${row.name}`] : [],
  );
  if (unknown.length > 0) {
    yield* Effect.logWarning(
      "Database records migrations from a newer build; this build leaves their schema as is.",
    ).pipe(Effect.annotateLogs({ unknown }));
  }
  return executedMigrations;
});
