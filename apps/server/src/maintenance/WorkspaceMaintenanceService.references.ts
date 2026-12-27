// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs/promises";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import type * as SqlClient from "effect/sql/SqlClient";

import {
  isManagedViewUnregistered,
  managedDirectoryIdentity,
  managedPathAbsent,
  managedViewRefState,
  type ManagedViewRecord,
  readManagedViewRecord,
} from "../conversationLocations/ManagedReferencePaths.ts";
import { makeManagedRepositoryGit } from "../conversationLocations/ManagedRepositoryGit.ts";
import type { GitVcsDriver } from "../vcs/GitVcsDriver.ts";

/**
 * Claims that outlive, or precede, the current set of attachments. A run can
 * have seen several revisions. A queued child uses the one chosen at enqueue.
 * A release within the grace period still counts, even after a restart.
 */
export const otherReferenceClaims = (sql: SqlClient.SqlClient, since: string) =>
  sql<{ cwd: string | null; thread_id: string; released_at: string | null }>`
    WITH snapshots(thread_id, revision, selection, released_at) AS (
      SELECT run.thread_id, binding.revision, NULL,
        CASE WHEN run.status IN ('queued','preparing','starting','running','waiting')
          THEN NULL ELSE run.completed_at END
      FROM orchestration_v2_projection_runs AS run
      JOIN conversation_context_runs AS binding
        ON binding.run_id = run.run_id AND binding.thread_id = run.thread_id
      WHERE run.status IN ('queued','preparing','starting','running','waiting')
        OR run.completed_at >= ${since}
      UNION ALL
      SELECT task.thread_id, json_extract(task.payload_json, '$.contextRevision'),
        json_extract(task.payload_json, '$.locationIds'),
        CASE WHEN task.status IN ('pending','starting','running','waiting','idle')
          THEN NULL ELSE task.completed_at END
      FROM orchestration_v2_projection_subagents AS task
      WHERE task.origin = 'app_owned' AND task.child_thread_id IS NULL
        AND (task.status IN ('pending','starting','running','waiting','idle')
          OR task.completed_at >= ${since})
    )
    SELECT json_extract(item.value, '$.location.cwd') AS cwd, s.thread_id, s.released_at
    FROM snapshots AS s
    JOIN conversation_context_snapshots AS snapshot
      ON snapshot.thread_id = s.thread_id AND snapshot.revision = s.revision
    CROSS JOIN json_each(snapshot.payload_json, '$.locations') AS item
    WHERE s.selection IS NULL OR json_extract(item.value, '$.location.id')
      IN (SELECT value FROM json_each(s.selection))
    UNION ALL
    SELECT location.cwd, attachment.thread_id,
      CASE WHEN location.release_pending = 0 THEN attachment.detached_at END
    FROM conversation_location_attachments AS attachment
    JOIN source_locations AS location ON location.location_id = attachment.location_id
    WHERE attachment.detached_at IS NOT NULL
      AND (attachment.detached_at >= ${since} OR location.release_pending <> 0)
    UNION ALL
    SELECT claim.value, op.thread_id, NULL
    FROM conversation_location_operations AS op
    LEFT JOIN source_locations AS source ON source.location_id =
      COALESCE(json_extract(op.payload_json, '$.change.source.locationId'),
        json_extract(op.payload_json, '$.change.sourceLocationId'))
    CROSS JOIN json_each(json_array(json_extract(op.payload_json, '$.preparation.cwd'),
      source.cwd, json_extract(op.payload_json, '$.change.source.cwd'))) AS claim
    WHERE op.status IN ('pending','preparing','applying') AND claim.value IS NOT NULL
  `;

/** Include ignored files in the byte count and repository check. Never descend through links. */
export const inspectReferenceFiles = (path: Path.Path, root: string) =>
  Effect.tryPromise(async () => {
    let logicalBytes = 0;
    let empty = true;
    let nestedRepository = false;
    const first = await NodeFS.lstat(root);
    if (!first.isDirectory() || (await NodeFS.realpath(root)) !== root)
      throw new Error("Missing or redirected reference directory.");
    const pending = [root];
    while (pending.length > 0) {
      const directory = pending.pop()!;
      const names = await NodeFS.readdir(directory);
      if (names.length > 0) empty = false;
      if (
        (directory !== root && names.some((name) => name.toLowerCase() === ".git")) ||
        (names.includes("HEAD") && names.includes("objects") && names.includes("refs"))
      )
        nestedRepository = true;
      for (let offset = 0; offset < names.length; offset += 64) {
        await Promise.all(
          names.slice(offset, offset + 64).map(async (name) => {
            const target = path.join(directory, name);
            const info = await NodeFS.lstat(target);
            if (info.dev !== first.dev) throw new Error("Unexpected mount in reference.");
            if (info.isDirectory()) pending.push(target);
            else logicalBytes += info.size;
          }),
        );
      }
    }
    return { logicalBytes, nestedRepository, empty };
  });

/** Only this installation's original detached worktree may release its private ref. */
export const verifyReference = Effect.fn("WorkspaceMaintenance.verifyReference")(function* (
  path: Path.Path,
  fs: FileSystem.FileSystem,
  git: GitVcsDriver["Service"],
  storeRoot: string,
  record: ManagedViewRecord,
  discard: boolean,
  missing: boolean,
  emptyPending: boolean,
) {
  const { cwd, store, ref, commitSha } = record;
  const current = yield* readManagedViewRecord(cwd);
  const common = path.join(store, ".git");
  if (
    !current ||
    current.pending !== record.pending ||
    current.store !== store ||
    current.commitSha !== commitSha ||
    current.createdAt !== record.createdAt ||
    path.dirname(path.dirname(store)) !== storeRoot ||
    path.basename(store) !== "repository" ||
    (yield* fs.realPath(path.dirname(cwd))) !== path.dirname(cwd) ||
    (yield* fs.realPath(common)) !== common ||
    current.directoryIdentity !== record.directoryIdentity ||
    current.gitCommonDirectoryIdentity !== record.gitCommonDirectoryIdentity ||
    (yield* managedDirectoryIdentity(common)) !== record.gitCommonDirectoryIdentity
  )
    return "The managed reference directory or repository identity changed.";

  if (record.pending && (yield* managedViewRefState(git, record)) === "changed")
    return "The pending reference's retention ref changed.";
  if (missing || emptyPending) {
    // A previous sweep can stop after Git removes the registration but before
    // update-ref. Creation can also stop before Git adds the worktree.
    if (!(yield* isManagedViewUnregistered(git, record)))
      return "The reference may still have a worktree registration.";
    if (emptyPending)
      return (yield* managedDirectoryIdentity(cwd)) === record.directoryIdentity
        ? null
        : "The pending reference directory identity changed.";
    return (yield* managedPathAbsent(cwd)) ? null : "The missing reference directory reappeared.";
  }
  if (
    (yield* fs.realPath(cwd)) !== cwd ||
    (yield* managedDirectoryIdentity(cwd)) !== record.directoryIdentity ||
    !(yield* Effect.tryPromise(() => NodeFS.lstat(path.join(cwd, ".git")))).isFile()
  )
    return "The managed reference directory identity changed.";

  const layout = yield* git.execute({
    operation: "workspace.maintenance.verify-reference",
    cwd,
    args: ["rev-parse", "--path-format=absolute", "--git-common-dir", "--absolute-git-dir", ref],
  });
  const [storage, admin, pinned] = layout.stdout.trimEnd().split("\n");
  if (
    layout.exitCode !== 0 ||
    layout.stdoutTruncated ||
    layout.stderr ||
    storage !== common ||
    !admin ||
    admin !== path.join(common, "worktrees", path.basename(cwd)) ||
    (yield* fs.realPath(admin)) !== admin ||
    pinned !== commitSha
  )
    return "The worktree registration or retention ref changed.";

  const status = yield* makeManagedRepositoryGit({ git, fs, path }).inspectView(
    store,
    cwd,
    commitSha,
  );
  if (status.state === "invalid")
    return "The detached HEAD, worktree registration, index or tracked files changed.";
  if ((!discard || record.pending) && status.state === "extra")
    return "The managed reference contains untracked or ignored files.";
  return null;
});
