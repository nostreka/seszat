import { publicT3McpInstructions } from "@seszat/contracts/t3McpNaming";
import { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import { WorkspaceStorageReservations } from "../maintenance/WorkspaceStorageReservations.ts";
import { WorkingLocationPreparation } from "../workspace/WorkingLocationPreparation.ts";
import {
  type SourceRecordingError,
  SourceRecordingService,
} from "../sourceRecording/SourceRecordingService.ts";
import {
  CommandId,
  type GitCommandError,
  type TaskFolderError,
  MessageId,
  type ProjectId,
  type RunId,
  WorktreeMcpFailure,
  type WorktreeMcpContinuationStatus,
  type WorktreeMcpHandoffInput,
  type WorktreeMcpHandoffResult,
  type WorktreeMcpSetupScriptStatus,
  type WorktreeMcpStatusResult,
  type VcsListRefsInput,
  type VcsListRefsResult,
} from "@seszat/contracts";
import { resolveProjectSettings } from "@seszat/shared/projectSettings";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Scope from "effect/Scope";
import type * as PlatformError from "effect/PlatformError";

import * as GitWorkflowService from "../git/GitWorkflowService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsStatusBroadcaster from "../vcs/VcsStatusBroadcaster.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import type { McpInvocationScope, McpThreadInvocationScope } from "./McpInvocationContext.ts";
import { dispatchFailure, unavailable } from "./threadAccess.ts";

export class WorktreeMcpService extends Context.Service<
  WorktreeMcpService,
  {
    readonly handoff: (
      scope: McpInvocationScope,
      input: WorktreeMcpHandoffInput,
      activeRunId: RunId | null,
    ) => Effect.Effect<WorktreeMcpHandoffResult, WorktreeMcpFailure>;
    readonly status: (
      scope: McpInvocationScope,
    ) => Effect.Effect<WorktreeMcpStatusResult, WorktreeMcpFailure>;
    readonly listRefs: (
      input: Omit<VcsListRefsInput, "cwd"> & {
        readonly worktreePath: string | null;
        readonly workspaceRoot: string;
      },
    ) => Effect.Effect<VcsListRefsResult, GitCommandError | PlatformError.PlatformError>;
  }
>()("@seszat/server/mcp/WorktreeMcpService") {}

/** The checkout a handoff moves the thread into. */
interface HandoffWorktree {
  readonly path: string;
  readonly branch: string;
  /** False when preparation found the checkout already there: it is not this handoff's to remove. */
  readonly created: boolean;
  readonly taskFolder: string | null;
  readonly startedFromOrigin: boolean;
  /** Null when the task folder still needs setup. */
  readonly setup: {
    readonly status: WorktreeMcpSetupScriptStatus;
    readonly waitsForFullAccess: boolean;
  } | null;
}

function failure(code: WorktreeMcpFailure["code"], message: string): WorktreeMcpFailure {
  return new WorktreeMcpFailure({ code, message });
}

function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  if (typeof error === "object" && error !== null && "message" in error) {
    return String((error as { message: unknown }).message);
  }
  return String(error);
}

const asOperationFailed = (prefix: string) =>
  Effect.mapError((error: unknown) =>
    failure("operation_failed", `${prefix}: ${errorMessage(error)}`),
  );

const make = Effect.gen(function* () {
  const sources = yield* SourceRecordingService;
  const random = yield* SecureRandom.SecureRandom;
  const fileSystem = yield* FileSystem.FileSystem;
  const threadManagement = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const gitWorkflow = yield* GitWorkflowService.GitWorkflowService;
  const preparation = yield* WorkingLocationPreparation;
  const reservations = yield* WorkspaceStorageReservations;
  const setupScriptRunner = yield* ProjectSetupScriptRunner.ProjectSetupScriptRunner;
  const conversationLocations = yield* ConversationLocationStore;
  const vcsStatusBroadcaster = yield* VcsStatusBroadcaster.VcsStatusBroadcaster;
  const taskFolders = yield* TaskFolders.TaskFolders;
  // The administrator's limit, fixed for the server's life as it is where turns start.
  const maxRuntimeMode = serverSettings.managedPolicy?.limits?.maxRuntimeMode;

  // Serialize handoffs per thread to avoid creating two worktrees and orphaning one.
  const handoffThreadsInFlight = new Set<string>();

  const requireThreadScope = (scope: McpInvocationScope) =>
    scope.thread === undefined
      ? Effect.fail(
          failure(
            "thread_credential_required",
            "Worktree handoff and status act as the calling Seszat thread, so they need an agent running inside Seszat.",
          ),
        )
      : Effect.succeed(scope as McpThreadInvocationScope);

  const requireCapability = (scope: McpInvocationScope) =>
    scope.capabilities.has("worktree")
      ? Effect.void
      : Effect.fail(
          failure("capability_denied", "This MCP credential does not grant worktree capabilities."),
        );

  const loadThread = (scope: McpThreadInvocationScope) =>
    threadManagement.getThreadRecords(scope.thread.threadId, []).pipe(
      Effect.mapError((error) =>
        error._tag === "OrchestratorProjectionError"
          ? failure("thread_not_found", `Thread '${scope.thread.threadId}' was not found.`)
          : failure(
              "operation_failed",
              `Unable to read thread ${scope.thread.threadId}: ${errorMessage(error)}`,
            ),
      ),
      Effect.filterOrFail(
        (projection) => projection.thread.deletedAt === null,
        () => failure("thread_not_found", `Thread '${scope.thread.threadId}' was not found.`),
      ),
    );

  /** A repository-free conversation has no project checkout to cut a worktree from. */
  const requireProjectId = (
    scope: McpThreadInvocationScope,
    thread: { readonly projectId: ProjectId | null },
  ): Effect.Effect<ProjectId, WorktreeMcpFailure> =>
    thread.projectId === null
      ? Effect.fail(
          failure(
            "invalid_request",
            `Thread '${scope.thread.threadId}' is not bound to a project, so it has no repository checkout to work from.`,
          ),
        )
      : Effect.succeed(thread.projectId);

  const loadProject = (scope: McpThreadInvocationScope, projectId: ProjectId) =>
    projects.getById(projectId).pipe(
      asOperationFailed(`Unable to read project ${projectId}`),
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(
              failure(
                "project_not_found",
                `Project '${projectId}' was not found for thread '${scope.thread.threadId}'.`,
              ),
            ),
          onSome: Effect.succeed,
        }),
      ),
    );

  const readDefaultStartFromOrigin = (projectId: ProjectId) =>
    serverSettings.getSettings.pipe(
      Effect.map(
        (settings) =>
          resolveProjectSettings(settings, projectId).settings.newWorktreesStartFromOrigin,
      ),
      asOperationFailed("Unable to read server settings"),
    );

  const handoffIds = (scope: McpThreadInvocationScope) =>
    random.uuidV4().pipe(
      Effect.map((uuid) => {
        const part = (kind: string, operation: string) =>
          [kind, "mcp", encodeURIComponent(scope.thread.providerSessionId), operation, uuid].join(
            ":",
          );
        return {
          commandId: CommandId.make(part("command", "worktree-handoff")),
          continuationMessageId: MessageId.make(part("message", "worktree-continuation")),
        };
      }),
      Effect.orDie,
    );

  const requireLegacyContext = (scope: McpThreadInvocationScope) =>
    conversationLocations.current(scope.thread.threadId).pipe(
      asOperationFailed("Unable to read conversation locations"),
      Effect.flatMap((current) =>
        current === null
          ? Effect.void
          : Effect.fail(
              failure(
                "invalid_request",
                publicT3McpInstructions(
                  "This conversation uses attached locations. Use t3_location_change with prepare to add a working location; legacy handoff cannot rotate its execution directory.",
                ),
              ),
            ),
      ),
    );

  const performHandoff = Effect.fn("WorktreeMcpService.performHandoff")(function* (
    scope: McpThreadInvocationScope,
    input: WorktreeMcpHandoffInput,
    resumeRunId: RunId | null,
  ) {
    const alreadyInWorktree = (worktreePath: string) =>
      failure(
        "already_in_worktree",
        `Thread '${scope.thread.threadId}' is already attached to worktree '${worktreePath}'.`,
      );

    const projection = yield* loadThread(scope);
    yield* requireLegacyContext(scope);
    if (projection.thread.worktreePath !== null) {
      return yield* alreadyInWorktree(projection.thread.worktreePath);
    }
    if (projection.thread.archivedAt !== null) {
      return yield* failure(
        "invalid_request",
        `Thread '${scope.thread.threadId}' is archived and cannot be handed off to a worktree.`,
      );
    }

    const projectId = yield* requireProjectId(scope, projection.thread);
    const project = yield* loadProject(scope, projectId);
    const projectCwd = project.workspaceRoot;
    // The agent asks, so its thread's modes decide what of the project's own code runs for it:
    // as they are when each piece is about to run, since the fetch in between can take a while.
    const projectCommandsNow = loadThread(scope).pipe(
      Effect.map(({ thread }) =>
        TaskFolders.projectCommandsForAgent(thread.linkOrigin, thread, maxRuntimeMode),
      ),
      // A thread that cannot be read might be below Full access.
      Effect.orElseSucceed((): TaskFolders.ProjectCommands => "agent-below-full-access"),
    );
    // The repository's hooks are its own code: below Full access, Git starts none of them.
    const withRepositoryHooksNow = Effect.provideServiceEffect(
      GitVcsDriver.RepositoryHooks,
      projectCommandsNow.pipe(
        Effect.map((policy): GitVcsDriver.RepositoryHooksPolicy =>
          policy === "permitted" ? { _tag: "all" } : { _tag: "none" },
        ),
      ),
    );

    // A project that tracks repositories moves into a task folder: its own folder, which need
    // not be a repository, and a worktree of each tracked one. The agent cannot pick repositories.
    const taskPlan = yield* taskFolders
      .plan({ projectId: project.id, uncapped: true })
      .pipe(asOperationFailed("Unable to read the project's repositories"));
    yield* TaskFolders.requireSomeRepository(taskPlan).pipe(
      Effect.mapError((error) => failure("invalid_request", error.detail)),
    );
    const projectIsRepository = taskPlan === null || taskPlan.projectIsRepository;
    const localStatus = yield* gitWorkflow
      .localStatus({ cwd: projectCwd })
      .pipe(asOperationFailed("Unable to read git status"));
    if (projectIsRepository && !localStatus.isRepo) {
      return yield* failure(
        "invalid_request",
        `Project workspace '${projectCwd}' is not a git repository.`,
      );
    }

    const localBranchNames = projectIsRepository
      ? yield* gitWorkflow
          .listLocalBranchNames(projectCwd)
          .pipe(asOperationFailed("Unable to list branches"))
      : [];
    if (localBranchNames.includes(input.branch)) {
      const existingRef = yield* gitWorkflow
        .listRefs({ cwd: projectCwd, query: input.branch, refKind: "local" })
        .pipe(
          Effect.map((result) =>
            result.refs.find((ref) => ref.name === input.branch && ref.isRemote !== true),
          ),
          Effect.orElseSucceed(() => undefined),
        );
      const checkoutPath = existingRef?.worktreePath ?? null;
      return yield* failure(
        "invalid_request",
        `Branch '${input.branch}' already exists${
          checkoutPath === null ? "" : ` and is checked out at '${checkoutPath}'`
        }. Choose a different branch name, or delete the existing branch${
          checkoutPath === null ? "" : " and its worktree"
        } first.`,
      );
    }

    let baseRef = input.baseRef;
    if (baseRef === undefined && !projectIsRepository) {
      // Each repository starts from its own default branch.
      baseRef = "HEAD";
    } else if (baseRef === undefined) {
      if (localStatus.refName === null) {
        return yield* failure(
          "invalid_request",
          "Could not determine the current branch of the project workspace (detached HEAD?). Pass baseRef explicitly.",
        );
      }
      baseRef = localStatus.refName;
    }
    const resolvedBaseRef = baseRef;
    const ids = yield* handoffIds(scope);

    const startFromOrigin =
      input.startFromOrigin ?? (yield* readDefaultStartFromOrigin(project.id));
    const setupRequested = input.runSetupScript ?? true;
    // The saved setup script is the project's code too: below Full access it waits for a person.
    const setupWaitsForFullAccess = projectCommandsNow.pipe(
      Effect.map((commands) => setupRequested && commands === "agent-below-full-access"),
    );

    // A single checkout goes through preparation, which pins Forge sources to their remote and
    // runs the project's setup before the thread moves.
    const prepareCheckout: Effect.Effect<HandoffWorktree, WorktreeMcpFailure> = Effect.gen(
      function* () {
        const setupWaits = yield* setupWaitsForFullAccess;
        const prepared = yield* preparation
          .prepare({
            operationId: ids.commandId,
            threadId: scope.thread.threadId,
            runSetup: setupRequested && !setupWaits,
            source: {
              type: "worktree",
              repositoryRoot: projectCwd,
              baseRef: resolvedBaseRef,
              startFromOrigin,
              branch: input.branch,
            },
            project: {
              id: project.id,
              workspaceRoot: project.workspaceRoot,
              scripts: project.scripts,
            },
          })
          .pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.failCause(cause as Cause.Cause<never>)
                : Effect.fail(
                    failure(
                      "operation_failed",
                      `Unable to prepare the worktree: ${errorMessage(Cause.squash(cause))}`,
                    ),
                  ),
            ),
          );
        // The legacy wire name is retained; preparation already awaited its exit.
        const preparedSetup = prepared.setupScript;
        const setupScript: WorktreeMcpSetupScriptStatus =
          !setupRequested || setupWaits || preparedSetup?.status === "skipped-for-link"
            ? { status: "skipped" }
            : preparedSetup?.status === "started" || preparedSetup?.status === "completed"
              ? {
                  status: "started",
                  scriptName: preparedSetup.scriptName,
                  terminalId: preparedSetup.terminalId,
                }
              : { status: "no-script" };
        return {
          path: prepared.cwd,
          branch: prepared.branch ?? input.branch,
          created: prepared.created,
          taskFolder: null,
          startedFromOrigin:
            prepared.baseline?.targetRef?.replace(/^refs\/remotes\//, "").startsWith("origin/") ??
            false,
          setup: { status: setupScript, waitsForFullAccess: setupWaits },
        };
      },
    );
    // Set when a repository the project only contains could not get its worktree.
    let leftOutDetail: string | undefined;

    const createTaskFolder = Effect.fn("WorktreeMcpService.createTaskFolder")(function* (
      plan: TaskFolders.TaskFolderPlan,
    ): Effect.fn.Return<HandoffWorktree, WorktreeMcpFailure, Scope.Scope> {
      let worktreeBaseRef = resolvedBaseRef;
      let baseRefName = resolvedBaseRef;
      let startedFromOrigin = false;
      if (setupRequested && !(yield* setupWaitsForFullAccess))
        yield* reservations
          .reserve({
            operationId: ids.commandId,
            directory: (yield* taskFolders.parentDirectory) ?? undefined,
          })
          .pipe(asOperationFailed("Unable to create the worktree"));
      if (startFromOrigin && plan.projectIsRepository) {
        const resolvedRemoteBase = yield* gitWorkflow
          .fetchWorktreeBaseCommit({ cwd: projectCwd, refName: resolvedBaseRef })
          .pipe(
            withRepositoryHooksNow,
            asOperationFailed(`Unable to fetch the remote base of '${resolvedBaseRef}'`),
          );
        if (resolvedRemoteBase !== null) {
          worktreeBaseRef = resolvedRemoteBase.commitSha;
          baseRefName = `refs/remotes/${resolvedRemoteBase.remoteRefName}`;
          startedFromOrigin = true;
        }
      }
      const created = yield* taskFolders
        .create({
          plan,
          branch: input.branch,
          projectStart: { refName: worktreeBaseRef, baseRefName },
          baseBranch: input.baseRef,
          startFromOrigin,
          projectCommands: projectCommandsNow,
        })
        .pipe(withRepositoryHooksNow, asOperationFailed("Unable to create the worktree"));
      leftOutDetail = TaskFolders.leftOutRepositoriesDetail(created.skippedRepositories);
      return {
        path: created.taskFolder.projectPath,
        branch: created.branch,
        created: true,
        taskFolder: created.taskFolder.root,
        // A layout command is handed the branch name, not the fetched commit.
        startedFromOrigin:
          !created.laidOutByProject && (startedFromOrigin || created.repositoriesStartedFromOrigin),
        setup: null,
      };
    });

    // Mask interruption after worktree creation through setup; binding can detach and interrupt the caller.
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const worktree = yield* restore(
          taskPlan === null ? prepareCheckout : createTaskFolder(taskPlan),
        );
        const worktreePath = worktree.path;
        const branch = worktree.branch;
        const createdTaskFolder = worktree.taskFolder;

        const removeCreatedWorktree = Effect.suspend(
          (): Effect.Effect<unknown, GitCommandError | TaskFolderError | SourceRecordingError> =>
            createdTaskFolder === null
              ? sources.beforeRemove({ path: worktreePath }).pipe(
                  Effect.andThen(
                    gitWorkflow.removeWorktree({
                      cwd: projectCwd,
                      path: worktreePath,
                      force: true,
                    }),
                  ),
                  Effect.andThen(
                    Effect.suspend(() =>
                      gitWorkflow.deleteLocalBranch({
                        cwd: projectCwd,
                        refName: branch,
                        force: true,
                      }),
                    ),
                  ),
                )
              : sources.beforeRemove({ path: createdTaskFolder }).pipe(
                  Effect.andThen(
                    taskFolders.remove({
                      root: createdTaskFolder,
                      force: true,
                      forget: true,
                      projectCommands: projectCommandsNow,
                      deleteBranch: branch,
                    }),
                  ),
                ),
        ).pipe(withRepositoryHooksNow, Effect.ignoreCause({ log: true }));

        const runSetup = Effect.gen(function* () {
          const waitsForFullAccess = yield* setupWaitsForFullAccess;
          if (!setupRequested || waitsForFullAccess) {
            return { status: { status: "skipped" } as const, waitsForFullAccess };
          }
          const status = yield* setupScriptRunner
            .runForThread({
              threadId: scope.thread.threadId,
              projectId: project.id,
              projectCwd,
              worktreePath,
              waitForCompletion: true,
              project: {
                id: project.id,
                workspaceRoot: project.workspaceRoot,
                scripts: project.scripts,
              },
            })
            .pipe(
              Effect.map((result): WorktreeMcpSetupScriptStatus =>
                result.status === "started" || result.status === "completed"
                  ? {
                      status: "started",
                      scriptName: result.scriptName,
                      terminalId: result.terminalId,
                    }
                  : result.status === "skipped-for-link"
                    ? { status: "skipped" }
                    : { status: "no-script" },
              ),
              Effect.catchCause((cause) =>
                Cause.hasInterruptsOnly(cause)
                  ? Effect.failCause(cause as Cause.Cause<never>)
                  : Effect.fail(
                      failure(
                        "operation_failed",
                        `Unable to prepare the worktree: ${errorMessage(Cause.squash(cause))}`,
                      ),
                    ),
              ),
            );
          return { status, waitsForFullAccess };
        });

        const setupAndBind = Effect.gen(function* () {
          const setup = worktree.setup ?? (yield* runSetup);
          yield* requireLegacyContext(scope);
          // A concurrent UI binding may have landed during git work; do not orphan a second worktree.
          const recheck = yield* loadThread(scope);
          if (recheck.thread.worktreePath !== null) {
            return yield* alreadyInWorktree(recheck.thread.worktreePath);
          }
          if (recheck.thread.archivedAt !== null) {
            return yield* failure(
              "invalid_request",
              `Thread '${scope.thread.threadId}' was archived while the worktree was being created; the handoff was rolled back.`,
            );
          }
          const bound = yield* threadManagement
            .dispatch({
              type: "thread.metadata.update",
              commandId: ids.commandId,
              threadId: scope.thread.threadId,
              branch,
              worktreePath,
              // The continuation derives its cwd from workspaceRoot, so it moves in the same command.
              workspaceRoot: worktreePath,
              expectedWorktreePath: null,
              // Binding detaches the session and ends the caller; a later send could lose the race.
              ...(input.continuationPrompt !== undefined
                ? {
                    continuation: {
                      messageId: ids.continuationMessageId,
                      text: input.continuationPrompt,
                    },
                  }
                : resumeRunId === null
                  ? {}
                  : { continuation: { messageId: ids.continuationMessageId, resumeRunId } }),
            })
            .pipe(
              Effect.catchCause((cause) => {
                if (Cause.hasInterruptsOnly(cause)) {
                  return Effect.failCause(cause as Cause.Cause<never>);
                }
                const error = Cause.findErrorOption(cause);
                const reason = Option.isSome(error)
                  ? dispatchFailure(error.value).message
                  : unavailable().message;
                return Effect.fail(
                  failure(
                    "operation_failed",
                    `Unable to re-point the thread at the worktree: ${reason}`,
                  ),
                );
              }),
            );
          return { bound, setup };
        }).pipe(
          // Do not remove on interruption alone; the thread binding may already have committed.
          Effect.onError((cause) =>
            Cause.hasInterruptsOnly(cause) || !worktree.created
              ? Effect.void
              : removeCreatedWorktree,
          ),
        );

        const { bound, setup } = yield* setupAndBind;
        const continuationRun = bound.storedEvents.find(
          ({ event }) =>
            event.type === "run.created" &&
            event.payload.userMessageId === ids.continuationMessageId,
        )?.event;
        const continuation: WorktreeMcpContinuationStatus =
          continuationRun?.type === "run.created"
            ? {
                status: "scheduled",
                delivery: continuationRun.payload.status === "queued" ? "queued" : "started",
              }
            : { status: "skipped" };

        yield* vcsStatusBroadcaster
          .refreshStatus(worktreePath)
          .pipe(Effect.ignoreCause({ log: true }), Effect.forkDetach);

        const result: WorktreeMcpHandoffResult = {
          worktreePath,
          branch,
          baseRef: resolvedBaseRef,
          startedFromOrigin: worktree.startedFromOrigin,
          setupScript: setup.status,
          continuation,
          note: `${
            continuation.status === "scheduled"
              ? "Handoff recorded. Changing the workspace ends this provider turn. The follow-up runs in the worktree and picks up the conversation. The worktree stays after the thread is deleted."
              : "Handoff recorded. The next message runs in the worktree. The worktree stays after the thread is deleted."
          }${
            setup.waitsForFullAccess
              ? " Project setup scripts do not run for a handoff from a thread below Full access."
              : ""
          }${leftOutDetail === undefined ? "" : ` ${leftOutDetail}`}`,
        };
        return result;
      }),
    );
  }, Effect.scoped);

  const handoff: WorktreeMcpService["Service"]["handoff"] = Effect.fn("WorktreeMcpService.handoff")(
    function* (callerScope, input, activeRunId) {
      yield* requireCapability(callerScope);
      const scope = yield* requireThreadScope(callerScope);
      // Acquire and register cleanup atomically so cancellation cannot strand the guard until restart.
      return yield* Effect.uninterruptibleMask((restore) =>
        Effect.suspend(() => {
          if (handoffThreadsInFlight.has(scope.thread.threadId)) {
            return Effect.fail(
              failure(
                "handoff_in_progress",
                `A worktree handoff is already in progress for thread '${scope.thread.threadId}'.`,
              ),
            );
          }
          handoffThreadsInFlight.add(scope.thread.threadId);
          return restore(performHandoff(scope, input, activeRunId)).pipe(
            Effect.ensuring(
              Effect.sync(() => handoffThreadsInFlight.delete(scope.thread.threadId)),
            ),
          );
        }),
      );
    },
  );

  const status: WorktreeMcpService["Service"]["status"] = Effect.fn("WorktreeMcpService.status")(
    function* (callerScope) {
      yield* requireCapability(callerScope);
      const scope = yield* requireThreadScope(callerScope);
      const projection = yield* loadThread(scope);
      const project = yield* loadProject(scope, yield* requireProjectId(scope, projection.thread));

      const defaultStartFromOrigin = yield* readDefaultStartFromOrigin(project.id);
      const { worktreePath, branch: recordedBranch } = projection.thread;
      // The record follows HEAD only while a client watches it or at turn end; ask Git instead.
      const checkedOutBranch =
        worktreePath === null
          ? null
          : yield* gitWorkflow.currentBranch(worktreePath).pipe(Effect.orElseSucceed(() => null));
      if (
        worktreePath !== null &&
        checkedOutBranch !== null &&
        checkedOutBranch !== recordedBranch
      ) {
        // Publishing the branch lets WorktreeBranchSync update every thread on this worktree.
        yield* vcsStatusBroadcaster.refreshAfterCheckout(worktreePath);
      }

      const result: WorktreeMcpStatusResult = {
        attached: worktreePath !== null,
        worktreePath,
        branch: checkedOutBranch ?? recordedBranch,
        projectWorkspaceRoot: project.workspaceRoot,
        defaultStartFromOrigin,
      };
      return result;
    },
  );

  const listRefs: WorktreeMcpService["Service"]["listRefs"] = Effect.fn(
    "WorktreeMcpService.listRefs",
  )(function* ({ worktreePath, workspaceRoot, ...refs }) {
    // Storage cleanup removes a worktree but keeps its path on the thread.
    const cwd =
      worktreePath !== null && (yield* fileSystem.exists(worktreePath))
        ? worktreePath
        : workspaceRoot;
    return yield* gitWorkflow.listRefs({ ...refs, cwd });
  });

  return WorktreeMcpService.of({ handoff, status, listRefs });
});

export const layer: Layer.Layer<
  WorktreeMcpService,
  never,
  | SourceRecordingService
  | SecureRandom.SecureRandom
  | FileSystem.FileSystem
  | ThreadManagementService.ThreadManagementService
  | ProjectService.ProjectService
  | ServerSettings.ServerSettingsService
  | GitWorkflowService.GitWorkflowService
  | WorkingLocationPreparation
  | WorkspaceStorageReservations
  | ProjectSetupScriptRunner.ProjectSetupScriptRunner
  | ConversationLocationStore
  | VcsStatusBroadcaster.VcsStatusBroadcaster
  | TaskFolders.TaskFolders
> = Layer.effect(WorktreeMcpService, make);
