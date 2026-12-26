// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto has no incremental digest.
import * as NodeCrypto from "node:crypto";
import type { ProjectId, RunId, SourceBaseline, ThreadId } from "@seszat/contracts";
import {
  buildTemporaryWorktreeBranchName,
  flattenTemporaryWorktreeBranchName,
  isTemporaryWorktreeBranch,
  WORKTREE_BRANCH_PREFIX,
} from "@seszat/shared/git";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import { ServerConfig } from "../config.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import { parseRemoteNames, parseRemoteRefWithRemoteNames } from "../git/remoteRefs.ts";
import { WorkspaceStorageReservations } from "../maintenance/WorkspaceStorageReservations.ts";
import {
  ProjectSetupScriptRunner,
  type ProjectSetupScriptRunnerInput,
  type ProjectSetupScriptRunnerResult,
} from "../project/ProjectSetupScriptRunner.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { GitVcsDriver, type CreateWorktreeProgress } from "../vcs/GitVcsDriver.ts";
import { makeForgePathAccess } from "./ForgePathAccess.ts";
import { worktreeDisk, worktreeMinimumFreeBytes } from "./worktreeDisk.ts";

export interface WorkingLocationPreparationInput {
  /** Durable caller command/attachment identity; reuse it after interruption. */
  readonly operationId: string;
  readonly threadId: ThreadId;
  readonly runId?: RunId | null;
  readonly source:
    | { readonly type: "reference" | "directory"; readonly path: string }
    | {
        readonly type: "worktree";
        readonly repositoryRoot: string;
        readonly baseRef: string;
        readonly branch?: string | undefined;
        readonly remoteName?: string | undefined;
        /** Forge branches always use their remote. An explicit local commit can be pinned offline. */
        readonly startFromOrigin?: boolean | undefined;
        /** An already captured immutable base. */
        readonly pinnedCommit?: string | undefined;
        /** The corresponding review target, resolved before checkout. */
        readonly pinnedTargetRef?: string | undefined;
        readonly knownPath?: string | undefined;
      };
  readonly project?: ProjectSetupScriptRunnerInput["project"];
  readonly projectId?: ProjectId;
  /**
   * False prepares only the source and reserves no storage for setup. A launch, which runs
   * setup after publishing the resolved workspace to the thread, holds its own reservation.
   */
  readonly runSetup?: boolean;
  /** Skip setup when resuming an already-registered worktree whose setup already completed. */
  readonly skipSetupIfExisting?: boolean;
  /** Persist the selected path/ref before creation or setup writes. */
  readonly onResolved?: (
    location: Pick<PreparedWorkingLocation, "cwd" | "worktreePath" | "branch" | "baseCommit"> & {
      readonly createsBranch?: boolean;
      readonly targetRef?: string;
    },
  ) => Effect.Effect<void, Error>;
  /** Persist the captured initial baseline before setup starts. */
  readonly onBaselineCaptured?: (baseline: SourceBaseline) => Effect.Effect<void, Error>;
  readonly onProgress?: (
    phase: "fetch" | "checkout" | "setup",
    cwd?: string,
  ) => Effect.Effect<void, Error>;
  /** The driver has claimed this directory; failed launches may clean it up. */
  readonly onWorktreeClaimed?: (path: string) => Effect.Effect<void>;
  readonly onWorktreeProgress?: CreateWorktreeProgress;
}

export interface PreparedWorkingLocation {
  readonly cwd: string;
  readonly worktreePath: string | null;
  readonly branch: string | null;
  readonly baseCommit: string | null;
  readonly baseline: SourceBaseline | null;
  readonly created: boolean;
  readonly setupScript: ProjectSetupScriptRunnerResult | null;
}

export class WorkingLocationPreparationError extends Schema.TaggedError<WorkingLocationPreparationError>()(
  "WorkingLocationPreparationError",
  {
    message: Schema.String,
    reason: Schema.optional(Schema.Literal("ref_not_found")),
    cause: Schema.optional(Schema.Defect()),
  },
) {}

const isPreparationError = Schema.is(WorkingLocationPreparationError);

export class WorkingLocationPreparation extends Context.Service<
  WorkingLocationPreparation,
  {
    readonly prepare: (
      input: WorkingLocationPreparationInput,
    ) => Effect.Effect<PreparedWorkingLocation, WorkingLocationPreparationError>;
  }
>()("@seszat/server/workspace/WorkingLocationPreparation") {}

export const layer = Layer.effect(
  WorkingLocationPreparation,
  Effect.gen(function* () {
    const git = yield* GitVcsDriver;
    const workflow = yield* GitWorkflow.GitWorkflowService;
    const sources = yield* SourceRecordingService;
    const setup = yield* ProjectSetupScriptRunner;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig;
    const reservations = yield* WorkspaceStorageReservations;
    const access = makeForgePathAccess({ fileSystem: fs, path });
    const stdout = (cwd: string, args: ReadonlyArray<string>) =>
      git
        .execute({
          operation: "WorkingLocationPreparation",
          cwd,
          args,
        })
        .pipe(
          Effect.flatMap((result) =>
            result.stdoutTruncated
              ? Effect.fail(
                  new WorkingLocationPreparationError({
                    message: "Git preparation output was truncated.",
                  }),
                )
              : Effect.succeed(result.stdout.trim()),
          ),
        );
    const fail = (message: string) => new WorkingLocationPreparationError({ message });
    const reserveSetup = (operationId: string, directory: string) =>
      reservations
        .reserve({ operationId, directory })
        .pipe(
          Effect.mapError(
            (cause) => new WorkingLocationPreparationError({ message: cause.message, cause }),
          ),
        );
    const fallbackBase = Effect.fn("WorkingLocationPreparation.fallbackBase")(function* (
      cwd: string,
      remoteName: string | null,
    ) {
      if (remoteName !== null) {
        const defaultBranch = yield* workflow.resolveDefaultBranchName(cwd, remoteName);
        if (defaultBranch !== null) {
          const fetched = yield* workflow
            .fetchWorktreeBaseCommit({
              cwd,
              refName: defaultBranch,
              remote: { remoteName, branchName: defaultBranch },
            })
            .pipe(
              Effect.map((base) => ({ fetchFailed: false, base })),
              Effect.orElseSucceed(() => ({ fetchFailed: true, base: null })),
            );
          const trackingRef = `refs/remotes/${remoteName}/${defaultBranch}`;
          if (fetched.base !== null)
            return {
              startRef: fetched.base.commitSha,
              baseRefName: `refs/remotes/${fetched.base.remoteRefName}`,
            };
          // A successful fetch reporting no branch makes its tracking ref obsolete.
          if (fetched.fetchFailed && (yield* workflow.hasCommit({ cwd, refName: trackingRef })))
            return { startRef: trackingRef, baseRefName: trackingRef };
        }
      }
      const currentBranch = yield* workflow.currentBranch(cwd);
      if (currentBranch !== null) return { startRef: currentBranch, baseRefName: currentBranch };
      return (yield* workflow.hasCommit({ cwd, refName: "HEAD" }))
        ? { startRef: "HEAD", baseRefName: "HEAD" }
        : null;
    });

    return WorkingLocationPreparation.of({
      prepare: Effect.fn("WorkingLocationPreparation.prepare")(
        function* (input) {
          const source = input.source;
          if (source.type === "reference") {
            const cwd = yield* fs.realPath(source.path);
            return {
              cwd,
              worktreePath: null,
              branch: null,
              baseCommit: null,
              baseline: null,
              created: false,
              setupScript: null,
            };
          }
          let cwd: string;
          let branch: string | null = null;
          let baseCommit: string | null = null;
          let targetRef: string | null = null;
          let created = false;
          if (source.type === "worktree") {
            const root = yield* fs.realPath(source.repositoryRoot);
            // The branch a pull request targets: the remote name of a tracked base.
            let baseRefName = source.baseRef;
            const key = NodeCrypto.createHash("sha256")
              .update(`${root}\n${input.operationId}`)
              .digest("hex")
              .slice(0, 24);
            cwd = source.knownPath ?? path.join(config.worktreesDir, "prepared", key);
            yield* access.assertWritable(cwd);
            branch = source.branch ?? buildTemporaryWorktreeBranchName(() => key);
            if (isTemporaryWorktreeBranch(branch)) {
              const prefixRef = yield* git.execute({
                operation: "WorkingLocationPreparation.branchNamespace",
                cwd: root,
                args: ["show-ref", "--verify", "--quiet", `refs/heads/${WORKTREE_BRANCH_PREFIX}`],
                allowNonZeroExit: true,
              });
              if (prefixRef.exitCode === 0) branch = flattenTemporaryWorktreeBranchName(branch);
            }
            // Git's registration plus physical common-dir identity prevents a reused
            // path or an unrelated checkout from being mistaken for this operation.
            const listing = yield* stdout(root, ["worktree", "list", "--porcelain", "-z"]);
            const records = listing.split("\0\0").map((block) => block.split("\0"));
            const canonicalCwd = (yield* fs.exists(cwd)) ? yield* fs.realPath(cwd) : cwd;
            const existing = records.find(
              (record) =>
                record.includes(`worktree ${cwd}`) || record.includes(`worktree ${canonicalCwd}`),
            );
            if (existing) {
              const existingPath = existing
                .find((line) => line.startsWith("worktree "))
                ?.slice("worktree ".length);
              if (existingPath !== undefined && existingPath.length > 0) cwd = existingPath;
              const [actualRoot, expectedRoot] = yield* Effect.all(
                [
                  stdout(cwd, ["rev-parse", "--path-format=absolute", "--git-common-dir"]),
                  stdout(root, ["rev-parse", "--path-format=absolute", "--git-common-dir"]),
                ],
                { concurrency: 2 },
              );
              if ((yield* fs.realPath(actualRoot)) !== (yield* fs.realPath(expectedRoot)))
                return yield* fail(`Prepared worktree ${cwd} belongs to a different repository.`);
              const actualBranch = existing
                .find((line) => line.startsWith("branch refs/heads/"))
                ?.slice("branch refs/heads/".length);
              if (source.branch !== undefined && actualBranch !== branch)
                return yield* fail(`Prepared worktree ${cwd} has an unexpected branch.`);
              branch = actualBranch ?? null;
              const headCommit = yield* stdout(cwd, ["rev-parse", "HEAD^{commit}"]);
              if (source.pinnedCommit !== undefined && headCommit !== source.pinnedCommit)
                return yield* fail(`Prepared worktree ${cwd} is at an unexpected commit.`);
              baseCommit = source.pinnedCommit ?? headCommit;
              if (source.pinnedCommit !== undefined) {
                targetRef = source.pinnedTargetRef ?? source.pinnedCommit;
              } else if (source.remoteName !== undefined) {
                const remoteNames = parseRemoteNames(yield* stdout(root, ["remote"]));
                const remoteRef = parseRemoteRefWithRemoteNames(source.baseRef, remoteNames);
                targetRef =
                  remoteRef !== null
                    ? `${remoteRef.remoteName}/${remoteRef.branchName}`
                    : `${source.remoteName}/${source.baseRef}`;
              } else {
                targetRef = source.baseRef;
              }
            } else {
              if (yield* fs.exists(cwd))
                return yield* fail(`Prepared worktree ${cwd} is missing its Git registration.`);
              if (input.runSetup !== false) {
                yield* reserveSetup(input.operationId, path.dirname(cwd));
              } else {
                const disk = yield* worktreeDisk(path.dirname(cwd), path);
                if (disk) {
                  const minimum = worktreeMinimumFreeBytes(disk.totalBytes);
                  if (disk.freeBytes < minimum) {
                    return yield* fail(
                      `Preparing a worktree requires ${(minimum / 1024 ** 3).toFixed(1)} GiB free on this volume. Free some space and try again.`,
                    );
                  }
                }
              }
              const looksLikeObjectId = /^[0-9a-f]{4,64}$/i.test(source.baseRef);
              const localCommit =
                source.pinnedCommit === undefined &&
                source.remoteName === undefined &&
                source.startFromOrigin === false &&
                looksLikeObjectId
                  ? yield* git
                      .resolveCommit({ cwd: root, revision: source.baseRef })
                      .pipe(Effect.orElseSucceed(() => null))
                  : null;
              if (source.pinnedCommit !== undefined) {
                if (!/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(source.pinnedCommit))
                  return yield* fail("A prepared base must be a full commit SHA.");
                baseCommit = yield* stdout(root, ["rev-parse", `${source.pinnedCommit}^{commit}`]);
                targetRef = source.pinnedTargetRef ?? source.pinnedCommit;
                baseRefName = targetRef;
              } else if (localCommit?.commitSha.startsWith(source.baseRef.toLowerCase())) {
                baseCommit = localCommit.commitSha;
                targetRef = source.baseRef;
              } else if (source.remoteName !== undefined || (yield* access.isForgeMirror(root))) {
                yield* input.onProgress?.("fetch") ?? Effect.void;
                const remoteNames = parseRemoteNames(yield* stdout(root, ["remote"]));
                const remoteRef = parseRemoteRefWithRemoteNames(source.baseRef, remoteNames);
                // A local base branch may track a differently named remote branch
                // (`stable` tracking `upstream/release`). Its configured tracking
                // names what to fetch even when the remote-tracking ref is absent.
                let trackedRemote: string | undefined;
                let trackedMerge: string | undefined;
                if (remoteRef === null) {
                  const escapedBaseRef = source.baseRef.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
                  const branchConfig = yield* git.execute({
                    operation: "WorkingLocationPreparation.trackedBranch",
                    cwd: root,
                    args: [
                      "config",
                      "--get-regexp",
                      `^branch\\.${escapedBaseRef}\\.(remote|merge)$`,
                    ],
                    allowNonZeroExit: true,
                  });
                  if (branchConfig.exitCode === 0) {
                    const remotePrefix = `branch.${source.baseRef}.remote `;
                    const mergePrefix = `branch.${source.baseRef}.merge `;
                    for (const line of branchConfig.stdout.split("\n")) {
                      if (line.startsWith(remotePrefix)) {
                        const value = line.slice(remotePrefix.length).trim();
                        if (value !== "") trackedRemote = value;
                      } else if (line.startsWith(mergePrefix)) {
                        const value = line.slice(mergePrefix.length).trim();
                        if (value !== "") trackedMerge = value;
                      }
                    }
                  }
                }
                const trackedRef =
                  trackedRemote !== undefined &&
                  trackedRemote !== "." &&
                  remoteNames.includes(trackedRemote) &&
                  trackedMerge !== undefined
                    ? {
                        remoteName: trackedRemote,
                        branchName: trackedMerge.replace(/^refs\/heads\//, ""),
                      }
                    : undefined;
                const remoteName =
                  source.remoteName ??
                  remoteRef?.remoteName ??
                  trackedRef?.remoteName ??
                  (yield* git.resolvePrimaryRemoteName(root));
                const remoteBranch =
                  remoteRef?.branchName ?? trackedRef?.branchName ?? source.baseRef;
                yield* git.fetchRemoteTrackingBranch({ cwd: root, remoteName, remoteBranch });
                targetRef = `${remoteName}/${remoteBranch}`;
                const resolvedRemoteBase = yield* git.resolveRemoteTrackingCommit({
                  cwd: root,
                  refName: targetRef,
                  fallbackRemoteName: remoteName,
                });
                baseCommit = resolvedRemoteBase.commitSha;
                baseRefName = `refs/remotes/${resolvedRemoteBase.remoteRefName}`;
              } else {
                let startRef = source.baseRef === "-" ? "@{-1}" : source.baseRef;
                const remote =
                  source.startFromOrigin !== false
                    ? yield* workflow.resolveWorktreeBaseRemote({
                        cwd: root,
                        refName: source.baseRef,
                      })
                    : null;
                if (remote !== null) {
                  yield* input.onProgress?.("fetch") ?? Effect.void;
                  const fetched = yield* workflow.fetchWorktreeBaseCommit({
                    cwd: root,
                    refName: source.baseRef,
                    remote,
                  });
                  if (fetched !== null) {
                    baseCommit = fetched.commitSha;
                    baseRefName = `refs/remotes/${fetched.remoteRefName}`;
                  }
                }
                // Appending ^{commit} changes a :/ search pattern instead of peeling its result.
                // A missing commit ID fails below; only a missing branch falls back to the default.
                if (
                  baseCommit === null &&
                  !looksLikeObjectId &&
                  !startRef.startsWith(":") &&
                  !(yield* workflow.hasCommit({ cwd: root, refName: startRef }))
                ) {
                  const remoteName =
                    remote?.remoteName ??
                    (yield* workflow
                      .resolvePrimaryRemoteName(root)
                      .pipe(Effect.orElseSucceed(() => null)));
                  const fallback = yield* fallbackBase(root, remoteName).pipe(
                    Effect.orElseSucceed(() => null),
                  );
                  if (fallback === null)
                    return yield* new WorkingLocationPreparationError({
                      message: `Base ref "${source.baseRef}" does not resolve to a commit.`,
                      reason: "ref_not_found",
                    });
                  startRef = fallback.startRef;
                  baseRefName = fallback.baseRefName;
                }
                baseCommit ??= yield* stdout(root, [
                  "rev-parse",
                  "--verify",
                  startRef.startsWith(":") ? startRef : `${startRef}^{commit}`,
                ]).pipe(
                  Effect.mapError(
                    (cause) =>
                      new WorkingLocationPreparationError({
                        message: `Base ref "${source.baseRef}" does not resolve to a commit.`,
                        reason: "ref_not_found",
                        cause,
                      }),
                  ),
                );
                targetRef = baseRefName;
              }
              yield* input.onProgress?.("checkout") ?? Effect.void;
              const branchRef = yield* git.execute({
                operation: "WorkingLocationPreparation.branch",
                cwd: root,
                args: ["show-ref", "--verify", `refs/heads/${branch}`],
                allowNonZeroExit: true,
              });
              const branchExists = branchRef.exitCode === 0;
              if (branchExists) {
                const branchCommit =
                  branchRef.stdout.trim().split(/\s+/)[0] ||
                  (yield* stdout(root, ["rev-parse", `${branch}^{commit}`]));
                if (branchCommit !== baseCommit)
                  return yield* fail(`Branch ${branch} already exists at a different commit.`);
              }
              yield* (
                input.onResolved?.({
                  cwd,
                  worktreePath: cwd,
                  branch,
                  baseCommit,
                  targetRef,
                  createsBranch: !branchExists,
                }) ?? Effect.void
              );
              const worktree = yield* git.createWorktree(
                {
                  cwd: root,
                  refName: branchExists ? branch : baseCommit,
                  ...(branchExists ? {} : { newRefName: branch }),
                  baseRefName,
                  path: cwd,
                },
                input.onWorktreeClaimed === undefined && input.onWorktreeProgress === undefined
                  ? undefined
                  : {
                      progress: {
                        ...input.onWorktreeProgress,
                        ...(input.onWorktreeClaimed === undefined
                          ? {}
                          : { onWorktreeClaimed: input.onWorktreeClaimed }),
                      },
                    },
              );
              cwd = worktree.worktree.path;
              branch = worktree.worktree.refName;
              created = true;
            }
          } else {
            cwd = yield* fs.realPath(source.path);
            yield* access.assertWritable(cwd);
          }
          if (!created)
            yield* (
              input.onResolved?.({
                cwd,
                worktreePath: source.type === "worktree" ? cwd : null,
                branch,
                baseCommit,
                ...(targetRef === null ? {} : { targetRef }),
              }) ?? Effect.void
            );
          // Captures adopted dirty/untracked input before any bootstrap writes.
          const baseline = yield* sources.prepare({
            threadId: input.threadId,
            runId: input.runId ?? null,
            cwd,
            baselineKey: input.operationId,
            ...(targetRef === null ? {} : { targetRef }),
            ...(source.type === "worktree" && source.pinnedCommit !== undefined
              ? { pinnedTargetCommit: source.pinnedCommit }
              : {}),
          });
          yield* input.onBaselineCaptured?.(baseline) ?? Effect.void;
          const runSetup =
            input.runSetup !== false && !(input.skipSetupIfExisting === true && !created);
          if (runSetup) yield* input.onProgress?.("setup", cwd) ?? Effect.void;
          const setupScript = !runSetup
            ? null
            : yield* setup.runForThread({
                threadId: input.threadId,
                worktreePath: cwd,
                projectCwd: input.project?.workspaceRoot ?? cwd,
                ...(input.project ? { project: input.project } : {}),
                ...(input.projectId ? { projectId: input.projectId } : {}),
                waitForCompletion: true,
                // A new worktree already holds this; an existing folder needs it only for a script.
                beforeRun: reservations
                  .reserve({ operationId: input.operationId, directory: cwd })
                  .pipe(Scope.provide(yield* Effect.scope)),
              });
          return {
            cwd,
            worktreePath: source.type === "worktree" ? cwd : null,
            branch: branch ?? baseline.branch,
            baseCommit: baseCommit ?? baseline.baseCommit,
            baseline,
            created,
            setupScript,
          };
        },
        // Storage stays reserved until setup has ended, however it ends.
        Effect.scoped,
        Effect.mapError((cause) =>
          isPreparationError(cause)
            ? cause
            : new WorkingLocationPreparationError({
                message: `Working location preparation failed: ${cause instanceof Error ? cause.message : String(cause)}`,
                ...("reason" in cause && cause.reason === "ref_not_found"
                  ? { reason: "ref_not_found" as const }
                  : {}),
                cause,
              }),
        ),
      ),
    });
  }),
);
