import { assert, describe, it } from "@effect/vitest";
import * as NodeSqliteClient from "@seszat/shared/nodeSqliteClient";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as Ref from "effect/Ref";
import * as Logger from "effect/Logger";
import * as Console from "effect/Console";
import * as NodeUtil from "node:util";
import type { DatabaseMigrationProgress as Progress } from "@seszat/contracts";
import {
  databaseMigrationProgress,
  DATABASE_MIGRATION_PROGRESS_MESSAGE,
} from "@seszat/shared/databaseMigrationLog";
import * as DatabaseMigrationProgress from "./DatabaseMigrationProgress.ts";

import { recreateMessageSearchTriggers } from "../orchestration-v2/messageSearchIndex.ts";
import {
  BUILD_MIGRATION_HEAD,
  DATABASE_APPLICATION_ID,
  migrationManifest,
  runMigrations,
} from "./Migrations.ts";

const laterMigrations = migrationManifest.filter(([id]) => id > 1);
const newerMigrationId = BUILD_MIGRATION_HEAD + 1;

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

  it.effect("upgrades a released database step by step and flags long steps", () =>
    Effect.gen(function* () {
      yield* runMigrations({ toMigrationInclusive: 1 });
      const current = yield* Ref.make<Progress | null>(null);
      const steps: Array<Progress | null> = [];
      const loggedSteps: Array<Progress | null> = [];
      let output = "";
      const pretty = Logger.consolePretty({ mode: "tty", colors: false });
      const logger = Logger.make((options) => {
        pretty.log(options);
        if (String(options.message).startsWith(DATABASE_MIGRATION_PROGRESS_MESSAGE)) {
          steps.push(Ref.getUnsafe(current));
          loggedSteps.push(databaseMigrationProgress(output.slice(-4_000)));
        }
      });
      assert.deepStrictEqual(
        yield* runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
          Effect.provide(Logger.layer([logger], { mergeWithExisting: false })),
          Effect.provideService(Console.Console, {
            ...globalThis.console,
            log: (...args) => {
              output += `${NodeUtil.format(...args)}\n`;
            },
          }),
        ),
        laterMigrations,
      );
      assert.deepStrictEqual(
        steps.map((step) => step && { current: step.current, total: step.total }),
        laterMigrations.map((_, index) => ({ current: index + 1, total: laterMigrations.length })),
      );
      assert.isTrue(steps.some((step) => step?.long));
      assert.deepStrictEqual(loggedSteps, steps);
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(
        yield* runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
        ),
        [],
      );
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(yield* history, migrationManifest);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("keeps the migrations that finished before a later one failed", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 26 });
      yield* sql`CREATE TABLE orchestration_v2_projection_turn_item_ordinal_buckets (thread_id TEXT)`;

      const current = yield* Ref.make<Progress | null>(null);
      const exit = yield* Effect.exit(
        runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
        ),
      );

      assert.isTrue(Exit.isFailure(exit));
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(
        yield* history,
        migrationManifest.filter(([id]) => id <= 29),
      );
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

  it.effect("permits a lower partial target", () =>
    Effect.gen(function* () {
      yield* runMigrations();
      assert.deepStrictEqual(yield* runMigrations({ toMigrationInclusive: 1 }), []);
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

  it.effect("seeks one webhook task's claimed deliveries in delivery order", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations();
      const rows = yield* sql<{ readonly detail: string }>`
        EXPLAIN QUERY PLAN
        SELECT delivery_id, task_json, request_json, state FROM scheduled_task_webhook_pending
        WHERE task_id = 'task' AND state IN ('dispatching', 'running', 'completed', 'failed')
        ORDER BY due_at, rowid LIMIT 1
      `;
      const details = rows.map((row) => row.detail);
      assert.isTrue(
        details.some(
          (detail) =>
            detail.includes("idx_webhook_pending_task_due") && detail.includes("task_id=?"),
        ),
        details.join("\n"),
      );
      assert.isFalse(
        details.some((detail) => detail.includes("TEMP B-TREE")),
        details.join("\n"),
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("keeps following the scheduled runs an older build left open", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 39 });
      for (const [id, message] of [
        ["open", "message:open"],
        ["ended", null],
      ] as const)
        yield* sql`INSERT INTO scheduled_tasks ${sql.insert({
          task_id: id,
          title: "task",
          prompt: "Run task",
          enabled: 1,
          background: 1,
          schedule_json: '{"type":"interval","everyMs":60000}',
          workspace_strategy_json: '{"type":"root"}',
          model_selection_json: '{"instanceId":"codex","model":"gpt-5"}',
          runtime_mode: "full-access",
          interaction_mode: "default",
          created_by: "user",
          creation_source: "web",
          created_at: "2026-01-01",
          updated_at: "2026-01-01",
          last_run_at: "2026-01-02",
          last_run_status: "succeeded",
          run_count: 1,
          pending_outcome_thread_id: message === null ? null : "thread:open",
          pending_outcome_message_id: message,
        })}`;
      yield* runMigrations();
      assert.deepEqual(
        (yield* sql`SELECT * FROM scheduled_task_occurrences`).map((row) => ({ ...row })),
        [
          {
            task_id: "open",
            occurrence_id: "message:open",
            at: "2026-01-02",
            thread_id: "thread:open",
            reports: 1,
            failure: null,
          },
        ],
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("seeks the provider thread that owns a native id, past malformed payloads", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 32 });
      yield* sql`
        INSERT INTO orchestration_v2_projection_provider_threads
          (provider_thread_id, thread_id, provider, status, updated_at, payload_json, driver, provider_instance_id)
        VALUES
          ('owned', 'thread-a', 'codex', 'idle', '2026-01-01', '{"nativeThreadRef":{"nativeId":"n1"}}', 'codex', 'codex'),
          ('broken', 'thread-b', 'codex', 'idle', '2026-01-01', 'not json', 'codex', 'codex')
      `;
      yield* runMigrations();
      const rows = yield* sql<{ readonly detail: string }>`
        EXPLAIN QUERY PLAN
        SELECT 1 FROM orchestration_v2_projection_provider_threads
        WHERE driver = 'codex'
          AND provider_instance_id = 'codex'
          AND thread_id IS NOT 'thread-c'
          AND (
            CASE
              WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.nativeThreadRef.nativeId')
            END
          ) = 'n1'
        LIMIT 1
      `;
      const details = rows.map((row) => row.detail).join("\n");
      assert.include(details, "orchestration_v2_projection_provider_threads_native_id_idx");
      assert.include(details, "<expr>=?");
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
