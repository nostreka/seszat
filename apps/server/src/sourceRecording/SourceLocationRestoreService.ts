// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto is not provided to this service; ids are minted synchronously.
import * as NodeCrypto from "node:crypto";
import {
  CheckpointRef,
  SourceLocationRestoreError,
  type SourceLocation,
  type SourceLocationRestoreInput,
  type SourceLocationRestoreReadInput,
  type SourceLocationRestoreReadResult,
  type SourceLocationRestoreResult,
} from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { CheckpointStore } from "../checkpointing/CheckpointStore.ts";
import { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import * as WorkspaceMaintenance from "../maintenance/WorkspaceMaintenanceService.ts";
import { ProcessRunner } from "../processRunner.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { makeForgePathAccess } from "../workspace/ForgePathAccess.ts";
import { withWorkspaceLease } from "../workspace/workspaceLease.ts";
import { SourceLocationRegistry } from "./SourceLocationRegistry.ts";
import { SourceLocationStore } from "./SourceLocationStore.ts";
import { SourceRecordingService } from "./SourceRecordingService.ts";
import { gitRecordingRefPrefix } from "./GitRecordingHooks.ts";

export class SourceLocationRestoreService extends Context.Service<
  SourceLocationRestoreService,
  {
    readonly read: (
      input: SourceLocationRestoreReadInput,
    ) => Effect.Effect<SourceLocationRestoreReadResult, SourceLocationRestoreError>;
    readonly restore: (
      input: SourceLocationRestoreInput,
    ) => Effect.Effect<SourceLocationRestoreResult, SourceLocationRestoreError>;
  }
>()("@seszat/server/sourceRecording/SourceLocationRestoreService") {}

// Commits include timestamps; trees describe the files. Index and HEAD changes
// independently invalidate confirmation, even when the visible files stay identical.
const Fingerprint = Schema.fromJsonString(
  Schema.Struct({
    head: Schema.String,
    branch: Schema.NullOr(Schema.String),
    index: Schema.String,
    tree: Schema.String,
  }),
);
const encodeFingerprint = Schema.encodeSync(Fingerprint);
const decodeFingerprint = Schema.decodeEffect(Fingerprint);
const fail = (message: string) => new SourceLocationRestoreError({ message });
const isRestoreError = Schema.is(SourceLocationRestoreError);
const wrap = <A, E>(effect: Effect.Effect<A, E>) =>
  effect.pipe(Effect.mapError((cause) => (isRestoreError(cause) ? cause : fail(String(cause)))));

export const make = Effect.fn("SourceLocationRestoreService.make")(function* (options?: {
  readonly processCwds?: Effect.Effect<{
    readonly available: boolean;
    readonly cwds: ReadonlyArray<string>;
    readonly reason: string | null;
  }>;
}) {
  const store = yield* SourceLocationStore;
  const conversations = yield* ConversationLocationStore;
  const registry = yield* SourceLocationRegistry;
  const recording = yield* SourceRecordingService;
  const checkpoints = yield* CheckpointStore;
  const git = yield* GitVcsDriver;
  const sql = yield* SqlClient.SqlClient;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const runner = yield* ProcessRunner;
  const platform = yield* HostProcess.Platform;
  const processes =
    options?.processCwds ?? WorkspaceMaintenance.readHostProcessCwds(platform, runner);
  const forge = makeForgePathAccess({ fileSystem: fs, path });
  const command = Effect.fn("SourceLocationRestoreService.command")(function* (
    location: SourceLocation,
    args: ReadonlyArray<string>,
  ) {
    return (yield* git.execute({
      cwd: location.cwd,
      args,
      operation: "source.location.restore",
    })).stdout.trim();
  });
  const within = (parent: string, child: string) => {
    const relative = path.relative(parent, child);
    return (
      relative === "" ||
      (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative))
    );
  };
  const resolveOwnedPath: typeof fs.realPath = (target) =>
    fs.realPath(target).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => {
          const parent = path.dirname(target);
          if (parent === target) return Effect.succeed(target);
          return resolveOwnedPath(parent).pipe(
            Effect.map((directory) => path.join(directory, path.basename(target))),
          );
        },
      ),
    );

  const inspect = Effect.fn("SourceLocationRestoreService.inspect")(function* (
    input: SourceLocationRestoreReadInput,
  ) {
    const attachments = (yield* conversations.attachments(input.threadId, true)).filter(
      (entry) => entry.locationId === input.locationId,
    );
    if (attachments.length === 0)
      return yield* fail("This location does not belong to the conversation.");
    const thread = yield* sql`SELECT 1 FROM orchestration_v2_projection_threads
      WHERE thread_id = ${input.threadId} AND deleted_at IS NULL AND archived_at IS NULL`;
    if (thread.length === 0)
      return yield* fail("Reopen this conversation before restoring its files.");
    yield* store.reconcilePreparedBaselines({ locationId: input.locationId });
    const stored = yield* store.get(input.locationId);
    const targets = yield* store.restoreTargets(input.threadId, input.locationId);
    const unavailable = (
      availability: SourceLocationRestoreReadResult["availability"],
      reason: string,
    ) => ({
      ...input,
      availability,
      reason,
      currentSnapshot: null,
      targets,
    });
    if (stored === null || !(yield* fs.exists(stored.location.cwd)))
      return {
        location: stored?.location ?? null,
        result: unavailable("missing", "The recorded directory is no longer present."),
      };
    const location = stored.location;
    if (attachments.every((entry) => entry.role === "reference"))
      return {
        location,
        result: unavailable("reference", "Reference locations cannot be restored."),
      };
    if (location.kind === "directory")
      return {
        location,
        result: unavailable("non-git", "This folder has no supported Git snapshots."),
      };
    if (location.kind === "forge-mirror" || (yield* forge.isForgeMirror(location.cwd)))
      return { location, result: unavailable("read-only", "Forge mirrors are read-only.") };
    const valid = yield* registry.validate(location).pipe(Effect.result);
    if (valid._tag === "Failure")
      return {
        location,
        result: unavailable(
          "replaced",
          "The directory no longer matches its recorded physical identity.",
        ),
      };
    if (stored.releasePending || stored.health.state !== "ready")
      return {
        location,
        result: unavailable(
          "read-only",
          "Source recording must be ready before files can be restored.",
        ),
      };
    const prepared = yield* Effect.findFirst(attachments, (entry) => {
      if (entry.role !== "working" || entry.detachedAt !== null || entry.worktreePath === null)
        return Effect.succeed(false);
      return fs.realPath(entry.worktreePath).pipe(
        Effect.map((cwd) => cwd === location.cwd),
        Effect.orElseSucceed(() => false),
      );
    });
    if (Option.isNone(prepared) || location.gitDirectory === location.gitCommonDirectory)
      return {
        location,
        result: unavailable(
          "original",
          "Restore requires this conversation's active prepared worktree; original checkouts are protected.",
        ),
      };
    const owners = yield* sql<{ readonly cwd: string | null }>`
      SELECT source.cwd FROM source_baselines AS owner JOIN source_locations AS source ON source.location_id = owner.location_id
      WHERE owner.thread_id != ${input.threadId}
      UNION SELECT source.cwd FROM conversation_location_attachments AS owner JOIN source_locations AS source ON source.location_id = owner.location_id
      WHERE owner.thread_id != ${input.threadId}
      UNION SELECT json_extract(payload_json, '$.workspaceRoot') AS cwd FROM orchestration_v2_projection_threads WHERE thread_id != ${input.threadId}
      UNION SELECT json_extract(payload_json, '$.worktreePath') AS cwd FROM orchestration_v2_projection_threads WHERE thread_id != ${input.threadId}
      UNION SELECT workspace_path AS cwd FROM external_workspace_owners
      WHERE thread_id IS NULL OR thread_id != ${input.threadId}`;
    for (const owner of owners) {
      if (owner.cwd === null) continue;
      const cwd = yield* resolveOwnedPath(path.resolve(owner.cwd));
      if (within(location.cwd, cwd) || within(cwd, location.cwd))
        return {
          location,
          result: unavailable(
            "shared",
            "Another conversation or retained owner uses this location or an overlapping path.",
          ),
        };
    }
    const active =
      yield* sql`SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ${input.threadId}
      AND status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
      UNION ALL SELECT 1 FROM provider_session_runtime WHERE thread_id = ${input.threadId} AND status IN ('starting', 'running')
      UNION ALL SELECT 1 FROM conversation_location_operations WHERE thread_id = ${input.threadId}
        AND (status IN ('pending', 'preparing', 'applying') OR (status = 'failed' AND json_extract(payload_json, '$.revision') IS NOT NULL)) LIMIT 1`;
    if (active.length)
      return {
        location,
        result: unavailable(
          "active",
          "Stop active runs and finish location changes before restoring files.",
        ),
      };
    const activity = yield* processes;
    if (!activity.available)
      return {
        location,
        result: unavailable(
          "read-only",
          activity.reason ?? "Process ownership could not be verified.",
        ),
      };
    if (activity.cwds.some((cwd) => within(location.cwd, cwd)))
      return {
        location,
        result: unavailable(
          "active",
          "Close terminals, editors and other processes using this location before restoring files.",
        ),
      };
    return {
      location,
      result: {
        ...input,
        availability: "writable" as const,
        reason: null,
        currentSnapshot: null,
        targets,
      },
    };
  });

  const fingerprint = Effect.fn("SourceLocationRestoreService.fingerprint")(function* (
    input: SourceLocationRestoreReadInput,
    location: SourceLocation,
    key: string,
  ) {
    const event = yield* recording.checkpoint({ ...input, key });
    if (
      event.payload.type !== "checkpoint" ||
      event.payload.snapshotCommit === null ||
      event.payload.error !== null
    )
      return yield* fail("The current files could not be retained before restore.");
    const head = yield* command(location, ["rev-parse", "--verify", "HEAD"]);
    if (head !== event.payload.headCommit)
      return yield* fail("HEAD changed while capturing current files. Preview again.");
    const branchResult = yield* git.execute({
      cwd: location.cwd,
      args: ["symbolic-ref", "--quiet", "HEAD"],
      operation: "source.location.restore.branch",
      allowNonZeroExit: true,
    });
    if (branchResult.exitCode !== 0 && branchResult.exitCode !== 1)
      return yield* fail("The current branch could not be verified.");
    return {
      head,
      branch: branchResult.exitCode === 0 ? branchResult.stdout.trim() : null,
      index: yield* command(location, ["write-tree"]),
      tree: yield* command(location, [
        "rev-parse",
        "--verify",
        `${event.payload.snapshotCommit}^{tree}`,
      ]),
    };
  });

  return SourceLocationRestoreService.of({
    read: Effect.fn("SourceLocationRestoreService.read")((input) =>
      wrap(
        Effect.gen(function* () {
          const { location, result } = yield* inspect(input);
          if (result.availability !== "writable" || location === null) return result;
          const current = yield* fingerprint(
            input,
            location,
            `restore-preview:${NodeCrypto.randomUUID()}`,
          );
          return { ...result, currentSnapshot: encodeFingerprint(current) };
        }),
      ),
    ),
    restore: Effect.fn("SourceLocationRestoreService.restore")((input) =>
      wrap(
        Effect.gen(function* () {
          const source = yield* store.get(input.locationId);
          if (source === null) return yield* fail("Source location is missing.");
          return yield* withWorkspaceLease(
            path.resolve(source.location.cwd),
            Effect.gen(function* () {
              const { location, result } = yield* inspect(input);
              if (location === null || result.availability !== "writable")
                return yield* fail(result.reason ?? "This location cannot be restored.");
              const target = result.targets.find((entry) => entry.id === input.targetId);
              if (!target)
                return yield* fail(
                  "The restore target does not belong to this conversation and location.",
                );
              const expected = yield* decodeFingerprint(input.expectedCurrentSnapshot);
              const retained = yield* command(location, [
                "for-each-ref",
                "--format=%(objectname)",
                gitRecordingRefPrefix(location.id),
              ]);
              if (!retained.split("\n").includes(target.snapshotCommit))
                return yield* fail("The selected source snapshot is no longer retained.");
              const targetTree = yield* command(location, [
                "rev-parse",
                "--verify",
                `${target.snapshotCommit}^{tree}`,
              ]);
              const current = yield* fingerprint(
                input,
                location,
                `restore-check:${NodeCrypto.randomUUID()}`,
              );
              const headTree = yield* command(location, [
                "rev-parse",
                "--verify",
                `${current.head}^{tree}`,
              ]);
              if (
                current.head === expected.head &&
                current.branch === expected.branch &&
                current.tree === targetTree &&
                current.index === headTree
              )
                return {
                  threadId: input.threadId,
                  locationId: input.locationId,
                  targetId: input.targetId,
                  status: "already-restored" as const,
                };
              if (encodeFingerprint(current) !== input.expectedCurrentSnapshot)
                return yield* fail(
                  "Files, staging or HEAD changed since the preview. Review the current files before confirming again.",
                );
              const beforeKey = `restore-before:${input.commandId}:${input.targetId}:${input.expectedCurrentSnapshot}`;
              const before = yield* fingerprint(input, location, beforeKey);
              if (encodeFingerprint(before) !== input.expectedCurrentSnapshot)
                return yield* fail(
                  "The preserved pre-restore state does not match the confirmed preview.",
                );
              // A thread-owned baseline makes the preserved files selectable for undo.
              // Null-run checkpoint events remain private evidence, not cross-thread targets.
              const baseline = yield* recording.prepare({
                threadId: input.threadId,
                runId: null,
                cwd: location.cwd,
                baselineKey: beforeKey,
                targetRef: null,
              });
              if (
                baseline.threadId !== input.threadId ||
                baseline.locationId !== location.id ||
                baseline.runId !== null ||
                baseline.snapshotCommit === null ||
                baseline.headCommit !== expected.head ||
                (yield* command(location, [
                  "rev-parse",
                  "--verify",
                  `${baseline.snapshotCommit}^{tree}`,
                ])) !== expected.tree
              )
                return yield* fail(
                  "The preserved restore baseline does not match the confirmed files.",
                );
              const checked = yield* inspect(input);
              if (checked.result.availability !== "writable")
                return yield* fail(checked.result.reason ?? "Location ownership changed.");
              yield* forge.assertWritable(location.cwd);
              yield* registry.validate(location);
              const confirmed = yield* fingerprint(
                input,
                location,
                `restore-final-check:${NodeCrypto.randomUUID()}`,
              );
              if (encodeFingerprint(confirmed) !== input.expectedCurrentSnapshot)
                return yield* fail("The files changed during restore preparation. Preview again.");
              const restored = yield* checkpoints.restoreCheckpoint({
                cwd: location.cwd,
                checkpointRef: CheckpointRef.make(target.snapshotCommit),
                fallbackToHead: false,
              });
              if (!restored)
                return yield* fail("The selected source snapshot could not be restored.");
              const after = yield* fingerprint(
                input,
                location,
                `restore-after:${input.commandId}:${NodeCrypto.randomUUID()}`,
              );
              if (
                after.head !== current.head ||
                after.branch !== current.branch ||
                after.tree !== targetTree ||
                after.index !== headTree
              )
                return yield* fail(
                  "The restored files changed before verification. Inspect the location before retrying.",
                );
              return {
                threadId: input.threadId,
                locationId: input.locationId,
                targetId: input.targetId,
                status: "restored" as const,
              };
            }),
          );
        }),
      ),
    ),
  });
});

export const layer = Layer.effect(SourceLocationRestoreService, make());
