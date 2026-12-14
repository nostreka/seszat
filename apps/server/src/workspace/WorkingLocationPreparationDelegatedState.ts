// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto has no incremental digest.
import * as NodeCrypto from "node:crypto";
import {
  CommandId,
  LocationId,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type { ServerConfig } from "../config.ts";
import type { SourceLocationStore } from "../sourceRecording/SourceLocationStore.ts";
import type { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import type { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { hasWorktreeSubmodules } from "../vcs/worktreeRemoval.ts";

export const DelegatedWorkspacePreparationState = Schema.Struct({
  operationId: CommandId,
  parentThreadId: ThreadId,
  sourceLocationId: LocationId,
  repositoryRoot: TrimmedNonEmptyString,
  projectId: Schema.NullOr(ProjectId),
  baseRef: TrimmedNonEmptyString,
  remoteName: Schema.NullOr(TrimmedNonEmptyString),
  generatedBranch: Schema.Boolean,
  cwd: Schema.NullOr(TrimmedNonEmptyString),
  branch: Schema.NullOr(TrimmedNonEmptyString),
  baseCommit: Schema.NullOr(TrimmedNonEmptyString),
  targetRef: Schema.optional(TrimmedNonEmptyString),
  worktreeClaimed: Schema.Boolean,
  locationId: Schema.NullOr(LocationId),
  baselineId: Schema.NullOr(TrimmedNonEmptyString),
  setupCompleted: Schema.Boolean,
});
export type DelegatedWorkspacePreparationState = typeof DelegatedWorkspacePreparationState.Type;

const StateJson = Schema.fromJsonString(DelegatedWorkspacePreparationState);
const decodeState = Schema.decodeEffect(StateJson);
const encodeState = Schema.encodeEffect(StateJson);

const sha256 = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");

/** Matches SourceRecordingService's deterministic baseline ID formula. */
export const expectedDelegatedBaselineId = (input: {
  readonly parentThreadId: ThreadId;
  readonly operationId: CommandId;
  readonly locationId: LocationId;
}): string => sha256(`${input.parentThreadId}\n${input.operationId}\n${input.locationId}`);

export interface DelegatedWorkspacePreparationStore {
  readonly read: (
    operationId: CommandId,
  ) => Effect.Effect<DelegatedWorkspacePreparationState | null, Error>;
  readonly save: (state: DelegatedWorkspacePreparationState) => Effect.Effect<void, Error>;
  readonly clear: (operationId: CommandId) => Effect.Effect<void, Error>;
}

export function makeDelegatedWorkspacePreparationStore(deps: {
  readonly config: ServerConfig["Service"];
  readonly fs: FileSystem.FileSystem;
  readonly path: Path.Path;
}): DelegatedWorkspacePreparationStore {
  const { config, fs, path } = deps;
  const directory = path.join(config.stateDir, "delegated-workspace-preparations");
  const filePathFor = (operationId: CommandId) =>
    path.join(directory, `${sha256(operationId)}.json`);

  return {
    read: Effect.fn("DelegatedWorkspacePreparationStore.read")(function* (operationId: CommandId) {
      const filePath = filePathFor(operationId);
      const raw = yield* fs.readFileString(filePath).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "NotFound",
          () => Effect.succeed(null),
        ),
        Effect.mapError(
          (cause) => new Error(`Failed to read delegated workspace state: ${String(cause)}`),
        ),
      );
      if (raw === null) return null;
      return yield* decodeState(raw).pipe(
        Effect.mapError(
          (cause) => new Error(`Failed to decode delegated workspace state: ${String(cause)}`),
        ),
      );
    }),
    save: Effect.fn("DelegatedWorkspacePreparationStore.save")(function* (
      state: DelegatedWorkspacePreparationState,
    ) {
      const filePath = filePathFor(state.operationId);
      const encoded = yield* encodeState(state).pipe(
        Effect.mapError(
          (cause) => new Error(`Failed to encode delegated workspace state: ${String(cause)}`),
        ),
      );
      yield* fs
        .makeDirectory(directory, { recursive: true })
        .pipe(
          Effect.mapError(
            (cause) => new Error(`Failed to prepare state directory: ${String(cause)}`),
          ),
        );
      const tempPath = `${filePath}.${NodeCrypto.randomUUID()}.tmp`;
      yield* fs.writeFileString(tempPath, encoded).pipe(
        Effect.andThen(fs.rename(tempPath, filePath)),
        Effect.onError(() => fs.remove(tempPath, { force: true }).pipe(Effect.ignore)),
        Effect.mapError(
          (cause) => new Error(`Failed to persist delegated workspace state: ${String(cause)}`),
        ),
      );
    }),
    clear: Effect.fn("DelegatedWorkspacePreparationStore.clear")(function* (
      operationId: CommandId,
    ) {
      yield* fs.remove(filePathFor(operationId), { force: true }).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "NotFound",
          () => Effect.void,
        ),
        Effect.mapError(
          (cause) => new Error(`Failed to clear delegated workspace state: ${String(cause)}`),
        ),
      );
    }),
  };
}

export type CleanupDelegatedWorkspaceResult =
  | { readonly status: "missing" }
  | { readonly status: "cleared-unclaimed" }
  | { readonly status: "removed" }
  | { readonly status: "protected"; readonly reason: string };

export const cleanupUnfinishedDelegatedWorkspace = Effect.fn(
  "WorkingLocationPreparation.cleanupUnfinishedDelegatedWorkspace",
)(function* (
  deps: {
    readonly config: ServerConfig["Service"];
    readonly fs: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly git: GitVcsDriver["Service"];
    readonly sql: SqlClient.SqlClient;
    readonly sourceStore: SourceLocationStore["Service"];
    readonly recording: SourceRecordingService["Service"];
    readonly stateStore: DelegatedWorkspacePreparationStore;
  },
  input: {
    readonly operationId: CommandId;
    readonly parentThreadId: ThreadId;
  },
): Effect.fn.Return<CleanupDelegatedWorkspaceResult, Error> {
  const { config, fs, path, git, sql, sourceStore, recording, stateStore } = deps;
  const record = yield* stateStore.read(input.operationId);
  if (record === null) return { status: "missing" };
  if (record.parentThreadId !== input.parentThreadId || record.operationId !== input.operationId) {
    return {
      status: "protected",
      reason: "Delegated workspace preparation belongs to another parent thread.",
    };
  }
  if (!record.worktreeClaimed || record.cwd === null) {
    yield* stateStore.clear(input.operationId);
    return { status: "cleared-unclaimed" };
  }

  const within = (parent: string, child: string) => {
    const relative = path.relative(parent, child);
    return (
      relative === "" ||
      (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative))
    );
  };
  const resolveOwnedPath: (target: string) => Effect.Effect<string, Error> = (target) =>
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
      Effect.mapError((cause) => new Error(`Failed to resolve path ${target}: ${String(cause)}`)),
    );

  const preparedRoot = yield* resolveOwnedPath(path.resolve(config.worktreesDir, "prepared"));
  const targetCwd = yield* resolveOwnedPath(path.resolve(record.cwd));
  if (
    path.dirname(targetCwd) !== preparedRoot ||
    path.basename(targetCwd) !== path.basename(record.cwd)
  ) {
    yield* Effect.logWarning(
      "Refusing to clean up delegated workspace outside prepared worktrees directory.",
      { operationId: input.operationId, cwd: record.cwd },
    );
    yield* stateStore.clear(input.operationId);
    return {
      status: "protected",
      reason: "Workspace path is outside prepared worktrees directory.",
    };
  }

  const sources = yield* sourceStore
    .findByCwd(targetCwd)
    .pipe(Effect.mapError((cause) => new Error(String(cause))));
  const locationId = sources[0]?.location.id ?? null;
  if (sources.length > 1 || (record.locationId !== null && record.locationId !== locationId)) {
    yield* stateStore.clear(input.operationId);
    return { status: "protected", reason: "The prepared location has changed." };
  }
  const baselineId =
    record.baselineId ??
    (locationId === null ? null : expectedDelegatedBaselineId({ ...input, locationId }));

  // Resolve each distinct owner path once, even with thousands of runs at that path.
  const owners = yield* sql<{ readonly cwd: string | null }>`
    SELECT source.cwd FROM conversation_location_attachments AS attachment
      JOIN source_locations AS source ON source.location_id = attachment.location_id
    UNION SELECT source.cwd FROM source_baselines AS baseline
      JOIN source_locations AS source ON source.location_id = baseline.location_id
      WHERE baseline.baseline_id IS NOT ${baselineId} OR baseline.location_id IS NOT ${locationId}
        OR baseline.thread_id != ${input.parentThreadId} OR baseline.run_id IS NOT NULL
    UNION SELECT json_extract(payload_json, '$.workspaceRoot') FROM orchestration_v2_projection_threads
    UNION SELECT json_extract(payload_json, '$.worktreePath') FROM orchestration_v2_projection_threads
    UNION SELECT workspace_path FROM external_workspace_owners
  `.pipe(Effect.mapError((cause) => new Error(String(cause))));
  for (const row of owners) {
    if (row.cwd === null) continue;
    const owned = yield* resolveOwnedPath(path.resolve(row.cwd));
    if (within(targetCwd, owned) || within(owned, targetCwd)) {
      yield* stateStore.clear(input.operationId);
      return { status: "protected", reason: "Workspace has another owner." };
    }
  }

  const exists = yield* fs
    .exists(targetCwd)
    .pipe(Effect.mapError((cause) => new Error(String(cause))));
  const repoExists = yield* fs
    .exists(record.repositoryRoot)
    .pipe(Effect.mapError((cause) => new Error(String(cause))));
  if (!repoExists) {
    yield* Effect.logWarning(
      "Cannot verify delegated workspace repository during cleanup; leaving directory intact.",
      { operationId: input.operationId, repositoryRoot: record.repositoryRoot },
    );
    yield* stateStore.clear(input.operationId);
    return { status: "protected", reason: "Source repository is no longer available." };
  }

  const listing = yield* git
    .execute({
      operation: "WorkingLocationPreparation.cleanup.listWorktrees",
      cwd: record.repositoryRoot,
      args: ["worktree", "list", "--porcelain", "-z"],
    })
    .pipe(Effect.mapError((cause) => new Error(String(cause))));
  if (listing.stdoutTruncated) {
    return yield* Effect.fail(new Error("Git worktree list output was truncated."));
  }
  const records = listing.stdout.split("\0\0").map((block) => block.split("\0"));
  let registeredPath: string | null = null;
  for (const block of records) {
    const worktreeLine = block.find((line) => line.startsWith("worktree "));
    if (worktreeLine === undefined) continue;
    const candidatePath = worktreeLine.slice("worktree ".length);
    if (candidatePath.length === 0) continue;
    const resolvedCandidate = yield* resolveOwnedPath(path.resolve(candidatePath));
    if (resolvedCandidate === targetCwd) {
      if (record.branch === null || !block.includes(`branch refs/heads/${record.branch}`)) {
        yield* stateStore.clear(input.operationId);
        return { status: "protected", reason: "Workspace is no longer on the prepared branch." };
      }
      registeredPath = candidatePath;
      break;
    }
  }

  if (exists) {
    if (record.baseCommit === null || registeredPath === null) {
      yield* Effect.logWarning(
        "Refusing to remove delegated workspace that lacks verified Git registration or base commit.",
        { operationId: input.operationId, cwd: targetCwd },
      );
      yield* stateStore.clear(input.operationId);
      return {
        status: "protected",
        reason: "Workspace registration or base commit could not be verified.",
      };
    }

    const actualCommonDir = yield* git
      .execute({
        operation: "WorkingLocationPreparation.cleanup.commonDir",
        cwd: targetCwd,
        args: ["rev-parse", "--path-format=absolute", "--git-common-dir"],
      })
      .pipe(Effect.mapError((cause) => new Error(String(cause))));
    const expectedCommonDir = yield* git
      .execute({
        operation: "WorkingLocationPreparation.cleanup.expectedCommonDir",
        cwd: record.repositoryRoot,
        args: ["rev-parse", "--path-format=absolute", "--git-common-dir"],
      })
      .pipe(Effect.mapError((cause) => new Error(String(cause))));
    const resolvedActualCommon = yield* resolveOwnedPath(actualCommonDir.stdout.trim());
    const resolvedExpectedCommon = yield* resolveOwnedPath(expectedCommonDir.stdout.trim());
    if (resolvedActualCommon !== resolvedExpectedCommon) {
      yield* stateStore.clear(input.operationId);
      return { status: "protected", reason: "Workspace belongs to a different repository." };
    }

    const head = yield* git
      .execute({
        operation: "WorkingLocationPreparation.cleanup.head",
        cwd: targetCwd,
        args: ["rev-parse", "HEAD^{commit}"],
        allowNonZeroExit: true,
      })
      .pipe(Effect.mapError((cause) => new Error(String(cause))));
    if (head.exitCode !== 0 || head.stdoutTruncated || head.stdout.trim() !== record.baseCommit) {
      yield* Effect.logWarning(
        "Refusing to clean up delegated workspace whose HEAD moved from its base commit.",
        { operationId: input.operationId, cwd: targetCwd },
      );
      yield* stateStore.clear(input.operationId);
      return { status: "protected", reason: "Workspace HEAD has been modified." };
    }

    const status = yield* git
      .execute({
        operation: "WorkingLocationPreparation.cleanup.status",
        cwd: targetCwd,
        args: [
          "status",
          "--porcelain=v1",
          "-z",
          "--untracked-files=all",
          "--ignored=matching",
          "--ignore-submodules=none",
        ],
        allowNonZeroExit: true,
      })
      .pipe(Effect.mapError((cause) => new Error(String(cause))));
    if (status.exitCode !== 0 || status.stdoutTruncated || status.stdout.length > 0) {
      yield* Effect.logWarning(
        "Refusing to clean up delegated workspace with modified, untracked, or ignored files.",
        { operationId: input.operationId, cwd: targetCwd },
      );
      yield* stateStore.clear(input.operationId);
      return {
        status: "protected",
        reason: "Workspace contains modified, untracked, or ignored files.",
      };
    }

    const adminDir = yield* git
      .execute({
        operation: "WorkingLocationPreparation.cleanup.adminDir",
        cwd: targetCwd,
        args: ["rev-parse", "--absolute-git-dir"],
      })
      .pipe(Effect.mapError((cause) => new Error(String(cause))));
    const submodules = yield* hasWorktreeSubmodules({
      operation: "WorkingLocationPreparation.cleanup.submodules",
      worktreePath: targetCwd,
      adminDir: adminDir.stdout.trim(),
      execute: git.execute,
    }).pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
      Effect.mapError((cause) => new Error(String(cause))),
    );
    if (submodules) {
      yield* stateStore.clear(input.operationId);
      return { status: "protected", reason: "Workspace contains Git submodules." };
    }
  }

  if (locationId !== null) {
    const released = yield* recording
      .releasePreparedLocation({
        locationId,
        baselineId,
        threadId: input.parentThreadId,
      })
      .pipe(Effect.mapError((cause) => new Error(String(cause))));
    if (!released) {
      yield* stateStore.clear(input.operationId);
      return { status: "protected", reason: "Workspace acquired an owner before cleanup." };
    }
  }

  if (registeredPath !== null) {
    yield* git
      .removeWorktree({
        cwd: record.repositoryRoot,
        path: registeredPath,
        force: false,
      })
      .pipe(Effect.mapError((cause) => new Error(String(cause))));
  }

  if (record.generatedBranch && record.branch !== null && record.baseCommit !== null) {
    const branchUsedElsewhere = records.some(
      (block) =>
        block.includes(`branch refs/heads/${record.branch}`) &&
        (registeredPath === null || !block.includes(`worktree ${registeredPath}`)),
    );
    if (!branchUsedElsewhere) {
      // Compare-and-delete atomically so a concurrent commit on the branch is never lost.
      yield* git
        .execute({
          operation: "WorkingLocationPreparation.cleanup.deleteGeneratedBranch",
          cwd: record.repositoryRoot,
          args: ["update-ref", "-d", `refs/heads/${record.branch}`, record.baseCommit],
          allowNonZeroExit: true,
        })
        .pipe(Effect.ignoreCause({ log: true }));
    }
  }

  yield* stateStore.clear(input.operationId);
  return { status: "removed" };
});
