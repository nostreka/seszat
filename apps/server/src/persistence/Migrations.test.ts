import { assert, describe, it } from "@effect/vitest";
import * as NodeSqliteClient from "@seszat/shared/nodeSqliteClient";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import { recreateMessageSearchTriggers } from "../orchestration-v2/messageSearchIndex.ts";
import { DATABASE_APPLICATION_ID, migrationManifest, runMigrations } from "./Migrations.ts";

const newerMigrationId = Math.max(...migrationManifest.map(([id]) => id)) + 1;

const history = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id
  `;
  return rows.map((row) => [row.migration_id, row.name] as const);
});

const applicationId = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const [row] = yield* sql<{ readonly application_id: number }>`PRAGMA application_id`;
  return row?.application_id;
});

const schemaNames = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly name: string }>`SELECT name FROM sqlite_schema ORDER BY name`;
  return rows.map((row) => row.name);
});

describe("runMigrations", () => {
  it.effect("creates and claims a new database, then rechecks it without a write lock", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      assert.deepStrictEqual(yield* runMigrations(), migrationManifest);
      assert.strictEqual(yield* applicationId, DATABASE_APPLICATION_ID);
      assert.deepStrictEqual(
        yield* sql`SELECT projection_name, schema_version, last_sequence FROM orchestration_v2_projection_metadata`,
        [{ projection_name: "thread-projections", schema_version: 6, last_sequence: 0 }],
      );

      // query_only rejects BEGIN IMMEDIATE, which CLI startup would otherwise take on the live database.
      yield* sql`PRAGMA query_only = ON`;
      assert.deepStrictEqual(yield* runMigrations(), []);
      assert.deepStrictEqual(yield* history, migrationManifest);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  // Adding a driver must preserve both the existing Codex library and retired private histories.
  it.effect("keeps pre-upgrade guidance and session revisions on Codex", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 3 });
      const entries = JSON.stringify([
        { kind: "instruction", name: "Units", purpose: "", instructions: "Use EUR" },
      ]);
      yield* sql`INSERT INTO local_guidance VALUES ('', 'office', 'current', ${entries})`;
      yield* sql`INSERT INTO codex_guidance_sessions VALUES ('retired', 'previous')`;
      yield* runMigrations();
      assert.deepStrictEqual(yield* sql`SELECT * FROM local_guidance`, [
        {
          owner: "",
          driver: "codex",
          instance_id: "office",
          revision: "current",
          entries_json: entries,
        },
      ]);
      assert.deepStrictEqual(yield* sql`SELECT * FROM guidance_sessions`, [
        { native_id: "retired", revision: "previous" },
      ]);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("refuses a database of another application or format without writing to it", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      // A Seszat or private 1.1.x database: tables, but no application id.
      yield* sql`CREATE TABLE orchestration_events (sequence INTEGER PRIMARY KEY)`;

      const exit = yield* Effect.exit(runMigrations());

      assert.isTrue(Exit.isFailure(exit));
      assert.include(String(exit), "another application or an unsupported format");
      assert.strictEqual(yield* applicationId, 0);
      assert.deepStrictEqual(yield* schemaNames, ["orchestration_events"]);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("refuses a history that recorded a different migration under a known id", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 0 });
      yield* sql`
        CREATE TABLE effect_sql_migrations (
          migration_id integer PRIMARY KEY NOT NULL,
          created_at datetime NOT NULL DEFAULT current_timestamp,
          name VARCHAR(255) NOT NULL
        )
      `;
      yield* sql`INSERT INTO effect_sql_migrations (migration_id, name) VALUES (1, 'OtherSchema')`;

      const exit = yield* Effect.exit(runMigrations());

      assert.isTrue(Exit.isFailure(exit));
      assert.include(String(exit), "1_InitialSchema (recorded: OtherSchema)");
      assert.deepStrictEqual(yield* schemaNames, ["effect_sql_migrations"]);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("still starts after a newer build recorded a later migration", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations();
      yield* sql`
        INSERT INTO effect_sql_migrations (migration_id, name)
        VALUES (${newerMigrationId}, 'NewerMigration')
      `;

      assert.deepStrictEqual(yield* runMigrations(), []);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );
});

// Search queries and rebuilds assume the triggers the code generates; a change there needs a migration.
it.effect("migrates to the message search triggers the search index code creates", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* runMigrations();
    const triggers = sql<{ readonly name: string; readonly sql: string }>`
      SELECT name, sql FROM sqlite_schema
      WHERE type = 'trigger' AND name LIKE 'orchestration_v2_message_search%'
      ORDER BY name
    `;
    const migrated = yield* triggers;
    yield* recreateMessageSearchTriggers(sql);
    assert.lengthOf(migrated, 6);
    assert.deepStrictEqual(yield* triggers, migrated);
  }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
);

// The npm launcher reads the highest migration id from these file names.
it.effect("registers every migration file", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = path.join(import.meta.dirname, "Migrations");
    const files = (yield* fs.readDirectory(dir)).flatMap((name) => {
      const match = /^(\d+)_(\w+)\.ts$/.exec(name);
      return match ? [[Number(match[1]), match[2]] as const] : [];
    });
    assert.deepStrictEqual(
      files.toSorted(([a], [b]) => a - b),
      migrationManifest,
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
