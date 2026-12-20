// oxlint-disable effecttsgo/node-builtin-import -- read synchronously by the preflight subprocess and at startup.
import * as NodeFS from "node:fs";
import * as NodeSqlite from "node:sqlite";

import * as Migrator from "effect/sql/Migrator";

import { BUILD_MIGRATION_HEAD, DATABASE_APPLICATION_ID } from "./Migrations.ts";

// Creating a new database can discard committed pages in a previous database's WAL.
export function missingDatabaseError(databasePath: string) {
  try {
    // SQLite keeps the WAL beside the link target, which realpath can no longer resolve.
    if (NodeFS.lstatSync(databasePath, { throwIfNoEntry: false })?.isSymbolicLink()) {
      return new Migrator.MigrationError({
        kind: "Failed",
        message: `The database link at ${databasePath} points to a missing file. Quit Seszat and preserve the -wal and -shm files beside the target. Restore the matching database or repair the link before restarting.`,
      });
    }
    const wal = NodeFS.statSync(`${databasePath}-wal`, { throwIfNoEntry: false });
    if (!wal || wal.size === 0) return;
  } catch {
    // If the WAL cannot be inspected, do not assume it is empty.
  }
  return new Migrator.MigrationError({
    // Desktop treats BadState as a version mismatch. Only restoring the file can help here.
    kind: "Failed",
    message: `The database at ${databasePath} is missing. Its write-ahead log may contain committed changes. Quit Seszat and preserve the -wal and -shm files. Restore the matching database file or a complete backup before restarting.`,
  });
}

/** Migrations the database records, read-only. A missing or new database records none; one that
 * exists but cannot be read, holds another format, or lost its main file beside a WAL is null,
 * since its history is unknown. */
function recordedMigrations(
  databasePath: string,
): ReadonlyArray<{ readonly id: number; readonly name: string }> | null {
  let db: NodeSqlite.DatabaseSync;
  try {
    db = new NodeSqlite.DatabaseSync(databasePath, { readOnly: true });
  } catch {
    return NodeFS.existsSync(databasePath) || missingDatabaseError(databasePath) ? null : [];
  }
  try {
    if (
      Number(db.prepare("PRAGMA application_id").get()?.application_id) !== DATABASE_APPLICATION_ID
    ) {
      return db.prepare("SELECT 1 FROM sqlite_schema LIMIT 1").get() === undefined ? [] : null;
    }
    const hasTable = db
      .prepare(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'effect_sql_migrations'",
      )
      .get();
    if (hasTable === undefined) return [];
    return db
      .prepare("SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id")
      .all()
      .map((row) => ({ id: Number(row.migration_id), name: String(row.name) }));
  } catch {
    return null;
  } finally {
    try {
      db.close();
    } catch {
      // A read-only handle has nothing to flush; the result above already stands.
    }
  }
}

/** Highest migration the database holds once this build's startup migrations have run. A newer
 * build may have recorded more than this build knows. Undefined when the database is unreadable. */
export function databaseMigrationHead(databasePath: string): number | undefined {
  const recorded = recordedMigrations(databasePath);
  return recorded === null
    ? undefined
    : Math.max(BUILD_MIGRATION_HEAD, ...recorded.map(({ id }) => id));
}
