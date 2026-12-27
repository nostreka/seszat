// @effect-diagnostics nodeBuiltinImport:off
import { threadTempKey, threadTempRoot } from "../workspace/threadTempDir.ts";
import { withWorkspaceLease } from "../workspace/workspaceLease.ts";
import * as fs from "node:fs/promises";
import type { ManagedRetention } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import { threadClosedAt } from "./threadClosedAt.ts";
import { ServerConfig } from "../config.ts";
import { processUsesWorkspace, type ProcessCwdSnapshot } from "./WorkspaceMaintenanceService.ts";

type Owner = {
  thread_id: string;
  finished: string | null;
  activity: string;
  child: number;
  protected: number;
};

export const make = Effect.fn("ThreadTempRetention.make")(function* (input: {
  readonly processes: Effect.Effect<ProcessCwdSnapshot>;
  readonly terminalThreads: Effect.Effect<ReadonlySet<string>>;
}) {
  const sql = yield* SqlClient.SqlClient;
  const path = yield* Path.Path;
  const config = yield* ServerConfig;
  const root = threadTempRoot(config.baseDir, path);
  const ownerOf = (id: string, inheritClosure: boolean) => sql<Owner>`
    SELECT t.thread_id,
      CASE WHEN ${inheritClosure ? 1 : 0} AND json_extract(t.payload_json, '$.lineage.relationshipToParent') = 'subagent'
        THEN ${threadClosedAt(sql, "t.thread_id")}
        ELSE COALESCE(t.deleted_at, json_extract(t.payload_json, '$.settledAt'))
      END AS finished,
      MAX(t.updated_at, COALESCE((
        SELECT MAX(COALESCE(completed_at, requested_at))
        FROM orchestration_v2_projection_runs WHERE thread_id = t.thread_id
      ), t.updated_at)) AS activity,
      json_extract(t.payload_json, '$.lineage.parentThreadId') IS NOT NULL AS child,
      (json_extract(t.payload_json, '$.pinnedAt') IS NOT NULL
       OR EXISTS (SELECT 1 FROM json_each(t.payload_json, '$.personalStates') AS person
          WHERE json_extract(person.value, '$.pinnedAt') IS NOT NULL)
       OR EXISTS (SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = t.thread_id
          AND status IN ('queued', 'preparing', 'starting', 'running', 'waiting'))
       OR EXISTS (SELECT 1 FROM orchestration_v2_projection_provider_sessions WHERE thread_id = t.thread_id
          AND status NOT IN ('stopped', 'error'))
       OR EXISTS (SELECT 1 FROM provider_session_runtime WHERE thread_id = t.thread_id
          AND status IN ('starting', 'running'))
       OR EXISTS (SELECT 1 FROM orchestration_v2_projection_runtime_requests
          WHERE thread_id = t.thread_id AND status = 'pending')) AS protected
    FROM orchestration_v2_projection_threads AS t WHERE t.thread_id = ${id}
  `;

  return Effect.fn("ThreadTempRetention.sweep")(function* (options: {
    readonly now: number;
    readonly retention?: ManagedRetention | undefined;
    readonly threadId?: string;
    readonly apply: boolean;
  }) {
    const removed: string[] = [];
    const retained: string[] = [];
    const entries = yield* Effect.tryPromise(async () => {
      const info = await fs.lstat(root).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== "ENOENT") throw error;
        return null;
      });
      if (info === null) return [];
      if (!info.isDirectory() || info.uid !== process.getuid?.())
        throw new Error("Untrusted temp root");
      return fs.readdir(root);
    });
    const keys = new Set(entries.filter((key) => /^[0-9a-f]{12}$/.test(key)));
    if (keys.size === 0) return { removed, retained };
    // Never infer ownership from a name alone. Collisions and orphaned paths stay untouched.
    const threads = yield* sql<{
      thread_id: string;
    }>`SELECT thread_id FROM orchestration_v2_projection_threads`;
    const owners = new Map<string, string | null>();
    for (const { thread_id } of threads) {
      const key = threadTempKey(thread_id);
      if (keys.has(key)) owners.set(key, owners.has(key) ? null : thread_id);
    }
    // The default short delay only covers independently closed threads.
    const inheritClosure = options.retention?.childTempMinutes !== undefined;
    let snapshot: ProcessCwdSnapshot | undefined;
    for (const [key, id] of owners) {
      if (!id || (options.threadId && options.threadId !== id)) continue;
      const folder = path.join(root, key);
      const [owner] = yield* ownerOf(id, inheritClosure);
      const grace = owner?.child
        ? (options.retention?.childTempMinutes ?? 30) * 60_000
        : (options.retention?.tempHours ?? 2) * 3_600_000;
      const cutoff = options.now - grace;
      if (
        !owner ||
        owner.protected ||
        !owner.finished ||
        !(Math.max(Date.parse(owner.finished), Date.parse(owner.activity)) <= cutoff)
      ) {
        retained.push(id);
        continue;
      }
      snapshot ??= yield* input.processes;
      if (!snapshot.available || processUsesWorkspace(path, snapshot.cwds, folder)) {
        retained.push(id);
        continue;
      }
      const safe = yield* Effect.tryPromise(async () => {
        const parent = await fs.lstat(root);
        const first = await fs.lstat(folder);
        if (
          !parent.isDirectory() ||
          !first.isDirectory() ||
          first.uid !== process.getuid?.() ||
          (first.mode & 0o777) !== 0o700 ||
          first.dev !== parent.dev
        )
          return null;
        const pending = [folder];
        while (pending.length) {
          const target = pending.pop()!;
          const info = await fs.lstat(target);
          if (
            info.dev !== first.dev ||
            info.uid !== first.uid ||
            info.mtimeMs > cutoff ||
            (!info.isFile() && !info.isDirectory() && !info.isSymbolicLink() && !info.isSocket())
          )
            return null;
          if (!info.isDirectory()) continue;
          for (const name of await fs.readdir(target)) {
            if (name === ".git" && !options.retention?.discardLocalChanges) return null;
            pending.push(path.join(target, name));
          }
        }
        return first;
      }).pipe(Effect.orElseSucceed(() => null));
      if (!safe || !options.apply) {
        retained.push(id);
        continue;
      }
      const cleaned = yield* withWorkspaceLease(
        folder,
        Effect.gen(function* () {
          const fresh = yield* input.processes;
          const [current] = yield* ownerOf(id, inheritClosure);
          if (
            !fresh.available ||
            processUsesWorkspace(path, fresh.cwds, folder) ||
            !current ||
            current.protected ||
            current.activity !== owner.activity ||
            current.finished !== owner.finished ||
            (yield* input.terminalThreads).has(id)
          ) {
            return false;
          }
          return yield* Effect.tryPromise(async () => {
            const latest = await fs.lstat(folder);
            if (
              !(await fs.lstat(root)).isDirectory() ||
              latest.uid !== safe.uid ||
              latest.mode !== safe.mode ||
              latest.dev !== safe.dev ||
              latest.ino !== safe.ino ||
              latest.mtimeMs !== safe.mtimeMs
            )
              return false;
            await fs.rm(folder, { recursive: true });
            return true;
          }).pipe(Effect.orElseSucceed(() => false));
        }),
      );
      (cleaned ? removed : retained).push(id);
    }
    return { removed, retained };
  });
});
