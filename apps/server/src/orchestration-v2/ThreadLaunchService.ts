import { AutomaticWorkAdmission } from "../maintenance/AutomaticWorkAdmission.ts";
import {
  type WorkspaceStorageReservationError,
  WorkspaceStorageReservations,
} from "../maintenance/WorkspaceStorageReservations.ts";
import { WorkingLocationPreparation } from "../workspace/WorkingLocationPreparation.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { SourceLocationRegistry } from "../sourceRecording/SourceLocationRegistry.ts";
import { GitVcsDriver, type CreateWorktreeProgress } from "../vcs/GitVcsDriver.ts";
import { parseRemoteNames, parseRemoteRefWithRemoteNames } from "../git/remoteRefs.ts";
import type { ResolvedTarget } from "../pullRequest/pullRequestTarget.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import { parseGitCloneProgressLine } from "../project/gitCloneProgress.ts";
import { resolveProjectSettings } from "@seszat/shared/projectSettings";
import {
  type ApplicationBinding,
  CommandId,
  ConversationLocationError,
  TASK_FOLDER_DEFAULT_REPOSITORIES_MAX,
  WORKTREE_SETUP_STAGE_ORDER,
  type ChatAttachment,
  type MessageId,
  type NewThreadModelSelection,
  type OrchestrationV2Actor,
  type OrchestrationV2CreationSource,
  type OrchestrationV2DelegatedFrom,
  type OrchestrationV2WorkflowOrigin,
  type OrchestrationV2LinkOrigin,
  type OrchestrationV2LinkedSender,
  type OrchestrationV2ProviderThreadNativeMetadata,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadLaunchInput,
  type ProviderDriverKind,
  type ProviderInteractionMode,
  type ThreadToolOverrides,
  ProjectId,
  type RunId,
  type RuntimeMode,
  type ScheduledTaskId,
  type GitCommandError,
  type GitManagerServiceError,
  TaskFolderError,
  TextGenerationError,
  ThreadId,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import {
  buildTemporaryWorktreeBranchName,
  formatGeneratedBranchName,
  isTemporaryWorktreeBranch,
} from "@seszat/shared/git";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import { applicationBindingsEqual } from "./ApplicationAgents.ts";
import { ModelRoutingService } from "./ModelRoutingService.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as EventSink from "./EventSink.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as Orchestrator from "./Orchestrator.ts";
import { makeProviderFailure } from "@seszat/provider-core/server/failure";
import {
  ProjectCommandExecutor,
  layer as projectCommandExecutorLayer,
} from "./ProjectCommandExecutor.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import { randomUuidV4 } from "@seszat/provider-core/server/randomUuid";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { isWithinRoot } from "../workspace/KnownWorkspaces.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";

// The agent waits for its branch name; a rate-limited provider would hold it for minutes.
const BRANCH_NAME_TIMEOUT = "20 seconds";

export type ThreadLaunchWorkspaceStrategy =
  | { readonly type: "root"; readonly branch?: string | undefined }
  | {
      readonly type: "existing_worktree";
      readonly worktreePath: string;
      readonly branch?: string | undefined;
    }
  | {
      readonly type: "worktree";
      readonly baseRef: string;
      readonly branch?: string | undefined;
      readonly startFromOrigin?: boolean | undefined;
      readonly repositories?: ReadonlyArray<{ readonly path: string }> | undefined;
      readonly discoveredOptional?: boolean | undefined;
    };

export interface ThreadLaunchInitialMessage {
  readonly messageId?: MessageId;
  readonly scheduledTaskId?: ScheduledTaskId;
  readonly senderThreadId?: ThreadId;
  readonly linkedSender?: OrchestrationV2LinkedSender;
  readonly text: string;
  readonly attachments: ReadonlyArray<ChatAttachment>;
  readonly context?: import("@seszat/contracts").OrchestrationMessageContext | undefined;
  /** Ask the first run for a result as data matching this JSON Schema. */
  readonly outputSchema?: Readonly<Record<string, Schema.Json>> | undefined;
}

export interface ThreadLaunchInput {
  readonly background?: boolean;
  readonly commandId: CommandId;
  readonly threadId?: ThreadId;
  readonly reuseExistingThread?: boolean;
  readonly projectCheckStartedAt?: string;
  readonly projectId: ProjectId | null;
  readonly title: string;
  readonly reviewPullRequest?: ResolvedTarget;
  readonly generateTitle?: boolean;
  /** The caller chose `title`, so a first message keeps it. */
  readonly titleRenamed?: boolean;
  readonly modelSelection: NewThreadModelSelection;
  /** Check concrete picks as given. Scheduled runs also respect account limits. */
  readonly admission?: "client" | "scheduled";
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
  readonly applicationAgent?: ApplicationBinding;
  readonly toolOverrides?: ThreadToolOverrides;
  readonly workspaceStrategy: ThreadLaunchWorkspaceStrategy;
  /**
   * With the root strategy, the thread stays in `projectId` but works in its own Scratch
   * folder with an empty location context, never in the shared project folder.
   */
  readonly neutralWorkspace?: boolean;
  readonly attachLocation?: (threadId: ThreadId) => Effect.Effect<void, ConversationLocationError>;
  readonly initialMessage?: ThreadLaunchInitialMessage;
  readonly importedNativeThread?: {
    readonly ref: {
      readonly driver: ProviderDriverKind;
      readonly nativeId: string;
      readonly strength: "strong";
    };
    readonly metadata?: OrchestrationV2ProviderThreadNativeMetadata;
  };
  readonly createdBy: OrchestrationV2Actor;
  readonly creationSource: OrchestrationV2CreationSource;
  /** The person other than the environment owner who owns the new thread and wrote its message. */
  readonly personSubject?: string;
  /** People the new thread stays shared with, from the thread that launched it. */
  readonly sharedWith?: ReadonlyArray<string>;
  /** The linked environment this launch is for, if one asked for it. */
  readonly linkOrigin?: OrchestrationV2LinkOrigin;
  /** The parent there, when that environment's agent delegated this as a task. */
  readonly delegatedFrom?: OrchestrationV2DelegatedFrom;
  /** The workflow run this thread is an agent step of. */
  readonly workflowRun?: OrchestrationV2WorkflowOrigin;
}

type PreparationInput = Pick<
  ThreadLaunchInput,
  | "commandId"
  | "projectId"
  | "workspaceStrategy"
  | "initialMessage"
  | "createdBy"
  | "linkOrigin"
  | "projectCheckStartedAt"
> & {
  readonly projectId: ProjectId;
  readonly reusedWorktree?: { readonly baseRef: string };
  /** The Forge remote a mirror-backed launch fetches and pins its branch from. */
  readonly forgeRemote?: string;
  /** A Scratch root recorded on the thread before the preparation created it. */
  readonly recordedWorkspaceRoot?: string;
  /** Set when an agent asked for this run, with the thread it asked from if it has one. */
  readonly askedByAgent?: { readonly threadId: ThreadId | undefined };
};

export interface ThreadLaunchPreparationInput {
  readonly commandId: CommandId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
}

export interface ThreadLaunchResult {
  readonly threadId: ThreadId;
  readonly projection: OrchestrationV2ThreadProjection;
  /** The launch's last write (the initial message, else the thread claim) was accepted before this call. */
  readonly resumed: boolean;
  readonly sequence?: number;
}

const isConversationLocationError = Schema.is(ConversationLocationError);

export class ThreadLaunchError extends Schema.TaggedError<ThreadLaunchError>()(
  "ThreadLaunchError",
  {
    operation: Schema.Literals([
      "resolve-project",
      "select-model",
      "read-receipt",
      "generate-metadata",
      "provision-worktree",
      "run-setup-script",
      "create-thread",
      "update-thread",
      "dispatch-message",
      "release-run",
      "fail-run",
    ]),
    commandId: CommandId,
    projectId: Schema.NullOr(ProjectId),
    threadId: Schema.optional(ThreadId),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    if (isConversationLocationError(this.cause)) return this.cause.message;
    return `Thread launch ${this.commandId} failed during ${this.operation}.`;
  }
}

export class ThreadLaunchBaseRefError extends Schema.TaggedError<ThreadLaunchBaseRefError>()(
  "ThreadLaunchBaseRefError",
  {
    projectId: ProjectId,
    projectTitle: Schema.String,
    workspaceRoot: Schema.String,
    baseRef: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `Base ref "${this.baseRef}" does not resolve to a commit in project "${this.projectTitle}" (${this.workspaceRoot}).`;
  }
}

export class ThreadLaunchBaseRefRequiredError extends Schema.TaggedError<ThreadLaunchBaseRefRequiredError>()(
  "ThreadLaunchBaseRefRequiredError",
  {},
) {
  override get message(): string {
    return "Select a base branch before sending in New worktree mode.";
  }
}

export class ThreadLaunchBranchExistsError extends Schema.TaggedError<ThreadLaunchBranchExistsError>()(
  "ThreadLaunchBranchExistsError",
  {
    projectId: ProjectId,
    projectTitle: Schema.String,
    branch: Schema.String,
  },
) {
  override get message(): string {
    return `Branch "${this.branch}" already exists in project "${this.projectTitle}".`;
  }
}

export class ThreadLaunchBranchConflictError extends Schema.TaggedError<ThreadLaunchBranchConflictError>()(
  "ThreadLaunchBranchConflictError",
  {
    projectId: ProjectId,
    projectTitle: Schema.String,
    branch: Schema.String,
    conflictingBranch: Schema.String,
  },
) {
  override get message(): string {
    return `Branch "${this.branch}" cannot be created in project "${this.projectTitle}": branch "${this.conflictingBranch}" exists.`;
  }
}

export class ThreadLaunchNotRepositoryError extends Schema.TaggedError<ThreadLaunchNotRepositoryError>()(
  "ThreadLaunchNotRepositoryError",
  {
    projectId: ProjectId,
    projectTitle: Schema.String,
    workspaceRoot: Schema.String,
  },
) {
  override get message(): string {
    return `Project "${this.projectTitle}" (${this.workspaceRoot}) is not a Git repository.`;
  }
}

export class ThreadLaunchRepositoryUnusableError extends Schema.TaggedError<ThreadLaunchRepositoryUnusableError>()(
  "ThreadLaunchRepositoryUnusableError",
  {
    projectId: ProjectId,
    projectTitle: Schema.String,
    workspaceRoot: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Git cannot use the repository of project "${this.projectTitle}" (${this.workspaceRoot}), so it cannot get a worktree. Check the repository's Git configuration, such as a core.worktree that points outside the project folder.`;
  }
}

export class ThreadLaunchService extends Context.Service<
  ThreadLaunchService,
  {
    readonly launch: (
      input: ThreadLaunchInput,
    ) => Effect.Effect<
      ThreadLaunchResult,
      ThreadLaunchError | ThreadManagement.ThreadManagementProviderInstanceDisabledError
    >;
    /** Check a new worktree's base ref and branch name before creation for early errors; launch otherwise accepts and reports these failures inside the thread. */
    readonly checkWorktreeBase: (
      input: Pick<ThreadLaunchInput, "projectId" | "workspaceStrategy"> & {
        /** Skips the check when this launch was already accepted, so its retry replays. */
        readonly commandId?: CommandId;
      },
    ) => Effect.Effect<
      void,
      | ThreadLaunchBaseRefError
      | ThreadLaunchBranchExistsError
      | ThreadLaunchBranchConflictError
      | ThreadLaunchNotRepositoryError
      | ThreadLaunchRepositoryUnusableError
      | TaskFolderError
    >;
    /** True only when the project's folder is known not to be a Git repository. */
    readonly isNonGitProject: (projectId: ProjectId) => Effect.Effect<boolean>;
    readonly prepareWorktreeForAttachment: (
      input: PreparationInput,
      threadId: ThreadId,
      attach: (cwd: string) => Effect.Effect<void, ConversationLocationError>,
    ) => Effect.Effect<void, ThreadLaunchError>;
    /**
     * The repositories a worktree child gets in a project with several: those of the task folder
     * at `parentWorktreePath`, else every one, since an agent cannot choose them. Fails when that
     * leaves none of them.
     */
    readonly childWorktreeRepositories: (input: {
      readonly projectId: ProjectId;
      readonly parentWorktreePath: string | null;
    }) => Effect.Effect<ReadonlyArray<{ readonly path: string }> | undefined, TaskFolderError>;
    /**
     * A person's worktree request runs in the folder when the project is a plain folder with no
     * repository to check out; agents keep the not-a-repository error from `checkWorktreeBase`.
     */
    readonly resolveClientWorkspaceStrategy: (
      input: Pick<OrchestrationV2ThreadLaunchInput, "projectId" | "workspaceStrategy"> &
        Partial<
          Pick<OrchestrationV2ThreadLaunchInput, "commandId" | "reuseExistingThread" | "threadId">
        >,
    ) => Effect.Effect<ThreadLaunchWorkspaceStrategy, ThreadLaunchBaseRefRequiredError>;
    readonly retryPreparation: (
      input: ThreadLaunchPreparationInput,
    ) => Effect.Effect<
      Orchestrator.OrchestratorV2DispatchResult,
      | Orchestrator.OrchestratorV2Error
      | ThreadManagement.ThreadManagementProviderInstanceDisabledError
    >;
    readonly prepareRun: (input: ThreadLaunchPreparationInput) => Effect.Effect<void>;
  }
>()("@seszat/server/orchestration-v2/ThreadLaunchService") {}

const isThreadLaunchError = Schema.is(ThreadLaunchError);

function failureDetail(error: unknown): string {
  if (isThreadLaunchError(error)) {
    const cause = error.cause;
    const detail = cause instanceof Error ? cause.message : String(cause);
    return `Workspace preparation failed during ${error.operation.replaceAll("-", " ")}: ${detail}`;
  }
  return `Workspace preparation failed: ${error instanceof Error ? error.message : String(error)}`;
}

const make = Effect.gen(function* () {
  const locations = yield* SourceLocationRegistry;
  const sources = yield* SourceRecordingService;
  const gitCore = yield* GitVcsDriver;
  const projects = yield* ProjectService.ProjectService;
  const setupTracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
  const cloneTracker = yield* ProjectCloneTracker.ProjectCloneTracker;
  const git = yield* GitWorkflow.GitWorkflowService;
  const preparation = yield* WorkingLocationPreparation;
  const checkpointStore = yield* CheckpointStore.CheckpointStore;
  const setupScripts = yield* ProjectSetupScriptRunner.ProjectSetupScriptRunner;
  const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
  const routing = yield* ModelRoutingService;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const textGeneration = yield* TextGeneration.TextGeneration;
  const receipts = yield* CommandReceiptStore.CommandReceiptStoreV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projectCommands = yield* ProjectCommandExecutor;
  const fs = yield* FileSystem.FileSystem;
  const admission = yield* AutomaticWorkAdmission;
  const reservations = yield* WorkspaceStorageReservations;
  const terminals = yield* TerminalManager.TerminalManager;
  const eventSink = yield* EventSink.EventSinkV2;
  const managedFolders = yield* ManagedProjectFolders.ManagedProjectFolders;
  const taskFolders = yield* TaskFolders.TaskFolders;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // A project-folder launch that names no branch records the folder's checkout, as the composer does.
  const launchBranch = (strategy: ThreadLaunchWorkspaceStrategy, workspaceRoot: string) =>
    strategy.type === "root" && strategy.branch === undefined
      ? git.currentBranch(workspaceRoot).pipe(Effect.orElseSucceed(() => null))
      : Effect.succeed(strategy.branch ?? null);
  const staticWorktreeBranch = Effect.fn("ThreadLaunchService.staticWorktreeBranch")(function* (
    projectId: ProjectId,
  ) {
    const settings = yield* serverSettings.getSettings.pipe(
      Effect.map((settings) => resolveProjectSettings(settings, projectId).settings),
      Effect.orElseSucceed(() => null),
    );
    if (settings?.branchNamingMode !== "static") return undefined;
    const uuid = yield* randomUuidV4;
    return formatGeneratedBranchName(
      buildTemporaryWorktreeBranchName(() => uuid.replaceAll("-", "")).slice(-8),
      { mode: "static", prefix: settings.branchNamePrefix, instructions: "" },
    );
  });
  const preparationScope = yield* Scope.make("sequential");
  const scheduledLaunches = yield* Ref.make<ReadonlySet<CommandId>>(new Set());
  yield* Effect.addFinalizer(() => Scope.close(preparationScope, Exit.void));

  const mapError =
    (
      input: Pick<ThreadLaunchInput, "commandId" | "projectId">,
      operation: ThreadLaunchError["operation"],
      threadId?: ThreadId,
    ) =>
    (cause: unknown) =>
      new ThreadLaunchError({
        operation,
        commandId: input.commandId,
        projectId: input.projectId,
        ...(threadId === undefined ? {} : { threadId }),
        cause,
      });

  // The administrator's limit, fixed for the server's life as it is where turns start.
  const maxRuntimeMode = serverSettings.managedPolicy?.limits?.maxRuntimeMode;
  /**
   * Whether the project's own code may run for this preparation. An agent has it run only from a
   * thread in Full access: the thread it asked from, or the one being prepared when it named
   * none, whose modes whoever asked could not set above their own. Asked again before each piece
   * of the project's code, since fetching and checking out in between can take minutes.
   */
  const projectCommandsFor = Effect.fn("ThreadLaunchService.projectCommandsFor")(function* (
    input: PreparationInput,
    threadId: ThreadId,
  ) {
    if (input.askedByAgent === undefined)
      return TaskFolders.projectCommandsForLink(input.linkOrigin);
    const live = (id: ThreadId) =>
      threads.getThreadShell(id).pipe(
        Effect.map((shell) => (shell === null || shell.deletedAt !== null ? null : shell)),
        Effect.orElseSucceed(() => null),
      );
    const asker = yield* live(input.askedByAgent.threadId ?? threadId);
    // A thread that cannot be read might be below Full access, the one that asked included.
    return TaskFolders.projectCommandsForAgent(
      input.linkOrigin,
      asker ?? { runtimeMode: "approval-required", interactionMode: "default" },
      maxRuntimeMode,
    );
  });

  // Who sent a run's message asked for the run; preparing it again asks for the same run.
  const askedByAgent = (
    thread: Pick<OrchestrationV2ThreadProjection["thread"], "createdBy">,
    message: OrchestrationV2ThreadProjection["messages"][number] | undefined,
  ): Pick<PreparationInput, "askedByAgent"> =>
    (message?.createdBy ?? thread.createdBy) === "agent"
      ? { askedByAgent: { threadId: message?.senderThreadId } }
      : {};

  const recordBranchRenameFailure = Effect.fn("ThreadLaunchService.recordBranchRenameFailure")(
    function* (threadId: ThreadId, runId: RunId, branch: string, cause: Cause.Cause<unknown>) {
      const error = Cause.squash(cause);
      const now = yield* DateTime.now;
      yield* eventSink.write({
        events: [
          {
            id: yield* ids.allocate.event({ threadId }),
            type: "turn-item.updated",
            threadId,
            runId,
            occurredAt: now,
            payload: {
              id: ids.derive.runSignalTurnItem({ runId, signal: "branch-rename" }),
              threadId,
              runId,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              // EventSink allocates the real position, after the run's existing items.
              ordinal: 0,
              status: "completed",
              title: "Branch not renamed",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
              type: "system_notice",
              message: `Could not rename the worktree branch, so it stays ${branch}. ${error instanceof Error ? error.message : String(error)}`,
            },
          },
        ],
      });
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("Could not record the branch rename failure", { cause }),
    ),
  );

  const readReceipt = (input: ThreadLaunchInput, commandId: CommandId) =>
    receipts
      .getByCommandId(commandId)
      .pipe(Effect.mapError(mapError(input, "read-receipt", input.threadId)));

  const initialMessageCommandId = (commandId: CommandId) =>
    CommandId.make(`${commandId}:initial-message`);

  const validateReusableThread = Effect.fn("ThreadLaunchService.validateReusableThread")(function* (
    input: ThreadLaunchInput,
    threadId: ThreadId,
  ) {
    const projection = yield* threads
      .getThreadRecords(threadId, ["runs"])
      .pipe(Effect.mapError(mapError(input, "update-thread", threadId)));
    if (
      projection.thread.projectId !== input.projectId ||
      projection.thread.archivedAt !== null ||
      projection.thread.deletedAt !== null ||
      !applicationBindingsEqual(projection.thread.applicationAgent, input.applicationAgent) ||
      (yield* threads
        .getMessageCount(threadId)
        .pipe(Effect.mapError(mapError(input, "update-thread", threadId)))) > 0 ||
      projection.runs.length > 0
    ) {
      return yield* mapError(
        input,
        "update-thread",
        threadId,
      )("Only an empty active thread in the target project can change workspace during launch.");
    }
  });

  const checkWorktreeBase: ThreadLaunchService["Service"]["checkWorktreeBase"] = Effect.fn(
    "ThreadLaunchService.checkWorktreeBase",
  )(function* (input) {
    const strategy = input.workspaceStrategy;
    if (strategy.type !== "worktree" || input.projectId === null) return;
    const commandId = input.commandId;
    const [isScratch, receipt, projectOption] = yield* Effect.all(
      [
        managedFolders.isScratchProject(input.projectId),
        commandId === undefined
          ? Effect.succeedNone
          : receipts.getByCommandId(commandId).pipe(Effect.orElseSucceed(() => Option.none())),
        projects.getById(input.projectId).pipe(Effect.orElseSucceed(() => Option.none())),
      ],
      { concurrency: "unbounded" },
    );
    // launch() turns a Scratch worktree request into a root launch.
    if (isScratch) return;
    if (Option.isSome(receipt) && receipt.value.status === "accepted") return;
    const project = Option.getOrUndefined(projectOption);
    if (project === undefined) return;
    const cwd = project.workspaceRoot;
    const taskPlan = yield* taskFolders.plan({
      projectId: project.id,
      repositories: strategy.repositories,
    });
    // Each repository of a plain project folder starts from its own default branch.
    if (taskPlan !== null && !taskPlan.projectIsRepository) return;
    const { baseRef, branch } = strategy;
    // Errors keep their order below: missing repository, then base ref, then branch exists or conflicts.
    const [repositoryRoot, hasBaseCommit, localBranches] = yield* Effect.all(
      [
        git.repositoryRoot(cwd).pipe(Effect.orElseSucceed(() => undefined)),
        // `:/text` is a commit search, which cannot be asked for a commit type.
        baseRef.startsWith(":")
          ? Effect.succeed(true)
          : // `git worktree add` reads `-` as the previous checkout.
            git
              .hasCommit({ cwd, refName: baseRef === "-" ? "@{-1}" : baseRef })
              .pipe(Effect.orElseSucceed(() => true)),
        branch !== undefined
          ? git
              .listLocalBranchNames(cwd)
              .pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []))
          : Effect.succeed<ReadonlyArray<string>>([]),
      ],
      { concurrency: "unbounded" },
    );
    if (repositoryRoot === null) {
      // The registry reports a repository Git cannot read as none; ask Git whether it is one.
      const unusable = yield* checkpointStore.isGitRepository(cwd).pipe(Effect.flip, Effect.option);
      const attributes = { projectId: project.id, projectTitle: project.title, workspaceRoot: cwd };
      return yield* Option.isSome(unusable)
        ? new ThreadLaunchRepositoryUnusableError({ ...attributes, cause: unusable.value })
        : new ThreadLaunchNotRepositoryError(attributes);
    }
    const resolvesIn = Effect.fnUntraced(function* (repository: string) {
      if (strategy.startFromOrigin === true) {
        const remote = yield* git.resolveWorktreeBaseRemote({ cwd: repository, refName: baseRef });
        // The remote may have deleted the branch; ask it rather than trusting the name.
        if (
          remote !== null &&
          (yield* git.fetchWorktreeBaseCommit({ cwd: repository, refName: baseRef, remote })) !==
            null
        )
          return true;
      }
      // git worktree add accepts remote-tracking branches; let Git decide when any matching ref exists.
      if (yield* git.hasRefNamed({ cwd: repository, refName: baseRef })) return true;
      return !(yield* git.hasCommit({ cwd: repository, refName: "HEAD" }));
    });
    let baseResolves =
      hasBaseCommit || (yield* resolvesIn(cwd).pipe(Effect.orElseSucceed(() => true)));
    // A selected repository with the base starts there; the project folder falls back to its default branch.
    for (const repository of taskPlan?.repositories ?? []) {
      if (baseResolves) break;
      baseResolves = yield* git
        .hasCommit({ cwd: repository.path, refName: baseRef === "-" ? "@{-1}" : baseRef })
        .pipe(
          Effect.flatMap((hasCommit) =>
            hasCommit ? Effect.succeed(true) : resolvesIn(repository.path),
          ),
          Effect.orElseSucceed(() => true),
        );
    }
    if (!baseResolves)
      return yield* new ThreadLaunchBaseRefError({
        projectId: project.id,
        projectTitle: project.title,
        workspaceRoot: project.workspaceRoot,
        baseRef,
      });
    if (branch === undefined) return;
    if (localBranches.includes(branch))
      return yield* new ThreadLaunchBranchExistsError({
        projectId: project.id,
        projectTitle: project.title,
        branch,
      });
    // Provisioning flattens temporary names that collide, so only explicit names are refused.
    if (isTemporaryWorktreeBranch(branch)) return;
    const conflictingBranch = localBranches.find(
      (existing) => existing.startsWith(`${branch}/`) || branch.startsWith(`${existing}/`),
    );
    if (conflictingBranch !== undefined)
      return yield* new ThreadLaunchBranchConflictError({
        projectId: project.id,
        projectTitle: project.title,
        branch,
        conflictingBranch,
      });
  });

  const isNonGitProject: ThreadLaunchService["Service"]["isNonGitProject"] = Effect.fn(
    "ThreadLaunchService.isNonGitProject",
  )(function* (projectId) {
    const project = yield* projects
      .getById(projectId)
      .pipe(Effect.orElseSucceed(() => Option.none()));
    if (Option.isNone(project)) return false;
    // Unlike `git.repositoryRoot`, this fails on a repository Git cannot read, which is not "no repository".
    return yield* checkpointStore.isGitRepository(project.value.workspaceRoot).pipe(
      Effect.map((isRepository) => !isRepository),
      Effect.orElseSucceed(() => false),
    );
  });

  /**
   * A recorded worktree strategy can outlive the ref it names: tasks saved before
   * the base followed the repo's default branch kept `"main"`, and a base branch
   * can be deleted after it was recorded. Re-base on the remote's default branch,
   * then on the checked-out commit, instead of failing every launch.
   */
  const worktreeFallbackBase = Effect.fn("ThreadLaunchService.worktreeFallbackBase")(function* (
    cwd: string,
    remoteName: string | null,
  ) {
    if (remoteName !== null) {
      const defaultBranch = yield* git.resolveDefaultBranchName(cwd, remoteName);
      if (defaultBranch !== null) {
        // Fetch freshens the default branch the way the recorded base would have been.
        const remoteBase = yield* git
          .fetchWorktreeBaseCommit({
            cwd,
            refName: defaultBranch,
            remote: { remoteName, branchName: defaultBranch },
          })
          .pipe(
            Effect.map((base) => ({ fetchFailed: false as const, base })),
            Effect.orElseSucceed(() => ({ fetchFailed: true as const, base: null })),
          );
        if (remoteBase.base !== null) {
          return {
            startRef: remoteBase.base.commitSha,
            baseRefName: `refs/remotes/${remoteBase.base.remoteRefName}`,
          };
        }
        // A completed fetch that found no branch means the branch is gone and its
        // tracking ref is stale; only a failed fetch can fall back to it.
        if (remoteBase.fetchFailed) {
          const trackingRef = `refs/remotes/${remoteName}/${defaultBranch}`;
          if (yield* git.hasCommit({ cwd, refName: trackingRef })) {
            return { startRef: trackingRef, baseRefName: trackingRef };
          }
        }
      }
    }
    const currentBranch = yield* git.currentBranch(cwd);
    if (currentBranch !== null) {
      return { startRef: currentBranch, baseRefName: currentBranch };
    }
    return (yield* git.hasCommit({ cwd, refName: "HEAD" }))
      ? { startRef: "HEAD", baseRefName: "HEAD" }
      : null;
  });

  const worktreeIsShared = Effect.fn("ThreadLaunchService.worktreeIsShared")(function* (
    root: string,
    owner: ThreadId,
  ) {
    const realPath = (target: string) =>
      fileSystem.realPath(target).pipe(Effect.orElseSucceed(() => path.resolve(target)));
    const checkoutRoot = yield* realPath(root);
    const bindings = yield* projections.getThreadWorktreePaths({ includeArchived: true });
    for (const binding of bindings) {
      if (binding.threadId === owner) continue;
      if (isWithinRoot(path, yield* realPath(binding.worktreePath), checkoutRoot)) return true;
    }
    return false;
  });

  const prepareInBackground = Effect.fn("ThreadLaunchService.prepareInBackground")(function* (
    input: PreparationInput,
    threadId: ThreadId,
    runId: RunId | null,
    releaseWorkspace: Effect.Effect<void>,
    attachWorktree?: (cwd: string) => Effect.Effect<void, ConversationLocationError>,
  ) {
    const automatic =
      input.createdBy !== "user" || input.initialMessage?.scheduledTaskId !== undefined;
    const projectCommandsNow = projectCommandsFor(input, threadId);
    const reservesStorage =
      input.workspaceStrategy.type === "worktree" && (yield* projectCommandsNow) === "permitted";
    let storageShortage: WorkspaceStorageReservationError | null = null;
    // A project that tracks repositories moves into a task folder: its own folder, which need
    // not be a repository, and a worktree of each tracked one.
    const planTaskFolder =
      input.workspaceStrategy.type === "worktree"
        ? taskFolders.plan({
            projectId: input.projectId,
            repositories: input.workspaceStrategy.repositories,
            // Nobody is there to choose repositories for a scheduled run.
            uncapped: input.initialMessage?.scheduledTaskId !== undefined,
            discoveredOptional: input.workspaceStrategy.discoveredOptional,
          })
        : Effect.succeed(null);
    let plannedTaskFolder = planTaskFolder;
    if (automatic || reservesStorage) {
      let waiting = false;
      while (true) {
        let reason = automatic ? yield* admission.blockedReason : null;
        if (reason === null && reservesStorage) {
          // Task folders can go to another volume. A plan that fails is reported where it is used.
          plannedTaskFolder = yield* Effect.cached(planTaskFolder);
          const plan = yield* plannedTaskFolder.pipe(Effect.orElseSucceed(() => null));
          const directory =
            plan === null ? undefined : ((yield* taskFolders.parentDirectory) ?? undefined);
          const refused = yield* reservations
            .reserve({ operationId: input.commandId, directory })
            .pipe(
              Effect.as(null),
              Effect.catch((error) => Effect.succeed(error)),
            );
          // A person's launch waits its turn, but one that cannot fit fails instead of hanging.
          if (refused !== null && !automatic && !refused.waitsForOthers) storageShortage = refused;
          else reason = refused?.message ?? null;
        }
        if (reason === null && !waiting) break;
        if (runId !== null)
          yield* threads
            .dispatch({
              type: "prepared-run.progress",
              commandId: CommandId.make(`${input.commandId}:resources:${reason ?? "ready"}`),
              threadId,
              runId,
              phase: "worktree",
              ...(reason === null ? {} : { resourceWaitReason: reason }),
            })
            .pipe(Effect.mapError(mapError(input, "update-thread", threadId)));
        if (reason === null) break;
        waiting = true;
        yield* Effect.sleep("30 seconds");
      }
    }
    const project = yield* projects.getById(input.projectId).pipe(
      Effect.mapError(mapError(input, "resolve-project", threadId)),
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(mapError(input, "resolve-project", threadId)("Project no longer exists.")),
          onSome: Effect.succeed,
        }),
      ),
    );

    const reused = input.reusedWorktree;
    const tracked = input.workspaceStrategy.type === "worktree" || reused !== undefined;
    let createdWorktreePath: string | null = null;
    let createdBranch: string | null = null;
    let createdTaskFolder: string | null = null;
    let setupTerminalId: string | null = null;
    let workspaceRecorded = false;
    let workspaceReleased = false;
    // Stop background renames before forgetting worktrees; completed renames record them again.
    let branchRename: Fiber.Fiber<unknown> | null = null;
    let stopBranchName: Effect.Effect<void> = Effect.void;
    if (input.workspaceStrategy.type === "worktree") {
      yield* setupTracker.begin({
        threadId,
        branch: input.workspaceStrategy.branch ?? null,
        baseRef: input.workspaceStrategy.baseRef,
        stages: WORKTREE_SETUP_STAGE_ORDER,
        ...(input.projectCheckStartedAt && { projectCheckStartedAt: input.projectCheckStartedAt }),
        fiber: yield* Effect.fiber,
      });
    } else if (reused !== undefined) {
      yield* setupTracker.begin({
        threadId,
        branch: input.workspaceStrategy.branch ?? null,
        baseRef: reused.baseRef,
        stages: ["setup-script", "agent"],
        fiber: yield* Effect.fiber,
      });
    }
    yield* Effect.gen(function* () {
      if (storageShortage !== null)
        return yield* mapError(input, "provision-worktree", threadId)(storageShortage);
      const initialMessage = input.initialMessage;
      const generateBranchNameFor = Effect.fn("ThreadLaunchService.generateBranchNameFor")(
        function* (cwd: string, message: ThreadLaunchInitialMessage) {
          const settings = resolveProjectSettings(
            yield* serverSettings.getSettings,
            input.projectId,
          ).settings;
          const modelSelection =
            settings.sourceControlWriterModelSelection === null
              ? settings.textGenerationModelSelection
              : ServerSettings.resolveSourceControlWriterModelSelection(
                  settings,
                  yield* providerRegistry.getProviders,
                  input.projectId,
                );
          return yield* textGeneration
            .generateBranchName({
              naming: {
                mode: settings.branchNamingMode,
                prefix: settings.branchNamePrefix,
                instructions: settings.branchNameInstructions,
              },
              cwd,
              message: message.text,
              attachments: message.attachments,
              ...(message.context ? { context: message.context } : {}),
              modelSelection,
              projectId: input.projectId,
            })
            .pipe(
              Effect.timeoutOrElse({
                duration: BRANCH_NAME_TIMEOUT,
                orElse: () =>
                  Effect.fail(
                    new TextGenerationError({
                      operation: "generateBranchName",
                      detail: `Timed out after ${BRANCH_NAME_TIMEOUT}.`,
                    }),
                  ),
              }),
              Effect.map((result) => ({
                branch: result.branch,
                exactName: settings.branchNamingMode === "custom",
              })),
            );
        },
      );

      // The server owns worktree naming: without an explicit branch, provision
      // under a temporary `t3/<hash>` name so the worktree never waits on
      // name generation, then rename in the background below. Static naming
      // needs no generated name, so its branch is final from the start.
      const strategy = input.workspaceStrategy;
      if (runId !== null && strategy.type === "worktree") {
        yield* threads
          .dispatch({
            type: "prepared-run.progress",
            commandId: CommandId.make(`${input.commandId}:progress:worktree`),
            threadId,
            runId,
            phase: "worktree",
          })
          .pipe(Effect.mapError(mapError(input, "update-thread", threadId)));
      }
      const taskPlan = yield* plannedTaskFolder.pipe(
        Effect.mapError(mapError(input, "provision-worktree", threadId)),
      );
      const generatedTemporaryBranch =
        strategy.type === "worktree" && strategy.branch === undefined;
      let requestedBranch = generatedTemporaryBranch
        ? yield* staticWorktreeBranch(input.projectId)
        : strategy.branch;
      // Preparation names a single checkout's temporary branch; a task folder's is named here.
      if (taskPlan !== null && requestedBranch === undefined) {
        const uuid = yield* randomUuidV4;
        requestedBranch = buildTemporaryWorktreeBranchName(() => uuid.replaceAll("-", ""));
      }
      // A generated name nested under an existing branch cannot be created, so flatten it.
      if (
        generatedTemporaryBranch &&
        requestedBranch !== undefined &&
        (taskPlan === null || taskPlan.projectIsRepository)
      ) {
        const parts = requestedBranch.split("/");
        for (let depth = 1; depth < parts.length; depth++) {
          if (
            yield* git
              .hasCommit({
                cwd: project.workspaceRoot,
                refName: `refs/heads/${parts.slice(0, depth).join("/")}`,
              })
              .pipe(Effect.mapError(mapError(input, "provision-worktree", threadId)))
          ) {
            requestedBranch = requestedBranch.replaceAll("/", "-");
            break;
          }
        }
      }
      // The agent waits for this LLM call; start it now so it overlaps fetch, checkout and setup.
      const branchName =
        reused === undefined &&
        initialMessage !== undefined &&
        strategy.type === "worktree" &&
        (requestedBranch === undefined || isTemporaryWorktreeBranch(requestedBranch))
          ? yield* generateBranchNameFor(project.workspaceRoot, initialMessage).pipe(
              Effect.forkIn(preparationScope),
            )
          : null;
      if (branchName !== null) stopBranchName = Fiber.interrupt(branchName);
      const scratchRoot = yield* managedFolders.scratchRoot;
      if (
        input.recordedWorkspaceRoot !== undefined &&
        Option.isSome(scratchRoot) &&
        project.workspaceRoot === scratchRoot.value
      ) {
        yield* fs
          .makeDirectory(input.recordedWorkspaceRoot, { recursive: true })
          .pipe(Effect.mapError(mapError(input, "provision-worktree", threadId)));
      }
      let submoduleProgressReportedAt = Number.NEGATIVE_INFINITY;
      const worktreeProgress: CreateWorktreeProgress = {
        onCheckoutProgress: (progress) =>
          setupTracker.stage(threadId, "checkout", { percent: progress.percent }),
        onSubmodulesStarted: () =>
          setupTracker
            .stageStatus(threadId, "checkout", "done")
            .pipe(Effect.andThen(setupTracker.stageStatus(threadId, "submodules", "running"))),
        onSubmodulesDisabled: ({ source }) =>
          setupTracker.stageStatus(threadId, "submodules", "skipped", `disabled in ${source}`),
        onSubmoduleLine: (line) => {
          // Paths may contain quotes; git closes the path with "': ".
          const submodulePath = /^\s*Submodule path '(.+)': /.exec(line)?.[1];
          if (submodulePath !== undefined) {
            return setupTracker.stage(threadId, "submodules", { detail: submodulePath });
          }
          if (parseGitCloneProgressLine(line) === null) return Effect.void;
          // Git redraws on every percent; hold the websocket to one update a second.
          return Effect.flatMap(Clock.currentTimeMillis, (now) => {
            if (now - submoduleProgressReportedAt < 1000) return Effect.void;
            submoduleProgressReportedAt = now;
            return setupTracker.stage(threadId, "submodules", {
              detail: line.trim().replace(/\s+/g, " "),
            });
          });
        },
        onSubmodulesFinished: ({ ok, detail }) =>
          setupTracker.stageStatus(
            threadId,
            "submodules",
            ok ? "done" : "warning",
            ok ? undefined : (detail ?? "submodule checkout failed"),
          ),
      };

      // A single checkout or folder is prepared as a working location: Forge sources are pinned
      // to their remote and Scratch folders are created where the thread recorded them.
      const prepareLocation = Effect.gen(function* () {
        let resolvedBranch: string | null = null;
        const prepared = yield* preparation
          .prepare({
            operationId: input.commandId,
            threadId,
            source:
              strategy.type === "worktree"
                ? {
                    type: "worktree",
                    repositoryRoot: project.workspaceRoot,
                    baseRef: strategy.baseRef,
                    startFromOrigin: strategy.startFromOrigin === true,
                    branch: requestedBranch,
                    remoteName: input.forgeRemote,
                  }
                : {
                    type: "directory",
                    path:
                      strategy.type === "existing_worktree"
                        ? strategy.worktreePath
                        : (input.recordedWorkspaceRoot ?? project.workspaceRoot),
                  },
            runSetup: false,
            onResolved: (location) =>
              Effect.sync(() => {
                resolvedBranch = location.branch;
              }),
            onWorktreeClaimed: (path) =>
              Effect.sync(() => {
                createdWorktreePath = path;
                // Only a branch the server named is ours to delete when the launch is abandoned.
                if (generatedTemporaryBranch) createdBranch = resolvedBranch;
              }),
            onWorktreeProgress: worktreeProgress,
            // Per-phase callback inside the launch span.
            onProgress: Effect.fnUntraced(function* (phase) {
              if (phase === "fetch") yield* setupTracker.stageStatus(threadId, "fetch", "running");
              if (phase === "checkout") {
                yield* setupTracker.stageStatus(threadId, "fetch", "done");
                yield* setupTracker.stageStatus(threadId, "checkout", "running");
              }
            }),
          })
          .pipe(
            Effect.mapError((cause) =>
              mapError(
                input,
                "provision-worktree",
                threadId,
              )(
                cause.reason === "ref_not_found" && strategy.type === "worktree"
                  ? new ThreadLaunchBaseRefError({
                      projectId: project.id,
                      projectTitle: project.title,
                      workspaceRoot: project.workspaceRoot,
                      baseRef: strategy.baseRef,
                      cause,
                    })
                  : cause,
              ),
            ),
          );
        if (prepared.created) createdWorktreePath = prepared.cwd;
        // Only a branch the server named is ours to delete when the launch is abandoned.
        if (prepared.created && generatedTemporaryBranch) createdBranch = prepared.branch;
        return {
          cwd: prepared.cwd,
          branch: prepared.branch ?? requestedBranch ?? null,
          worktreePath:
            strategy.type === "existing_worktree" ? strategy.worktreePath : prepared.worktreePath,
        };
      });

      // Set when a repository the project only contains could not get its worktree.
      let leftOutDetail: string | undefined;
      const provisionTaskFolder = Effect.fn("ThreadLaunchService.provisionTaskFolder")(function* (
        plan: TaskFolders.TaskFolderPlan,
        baseRef: string,
        startFromOrigin: boolean,
        branch: string,
      ) {
        let startRef = baseRef;
        let baseRefName = baseRef;
        // A plain project folder has no branch of its own to fetch or start from.
        const remote =
          startFromOrigin && plan.projectIsRepository
            ? yield* git
                .resolveWorktreeBaseRemote({ cwd: project.workspaceRoot, refName: baseRef })
                .pipe(Effect.mapError(mapError(input, "provision-worktree", threadId)))
            : null;
        yield* setupTracker.stageStatus(threadId, "fetch", remote === null ? "skipped" : "running");
        let fetchedBase = false;
        if (remote !== null) {
          const remoteBase = yield* git
            .fetchWorktreeBaseCommit({ cwd: project.workspaceRoot, refName: baseRef, remote })
            .pipe(Effect.mapError(mapError(input, "provision-worktree", threadId)));
          if (remoteBase !== null) {
            startRef = remoteBase.commitSha;
            baseRefName = `refs/remotes/${remoteBase.remoteRefName}`;
            fetchedBase = true;
          }
          yield* setupTracker.stageStatus(threadId, "fetch", "done");
        }
        const recordedBaseResolves =
          !plan.projectIsRepository ||
          fetchedBase ||
          startRef.startsWith(":") ||
          (yield* git
            .hasCommit({
              cwd: project.workspaceRoot,
              refName: startRef === "-" ? "@{-1}" : startRef,
            })
            .pipe(Effect.mapError(mapError(input, "provision-worktree", threadId))));
        if (!recordedBaseResolves) {
          const remoteName =
            remote?.remoteName ??
            (yield* git
              .resolvePrimaryRemoteName(project.workspaceRoot)
              .pipe(Effect.orElseSucceed(() => null)));
          const fallback = yield* worktreeFallbackBase(project.workspaceRoot, remoteName).pipe(
            Effect.orElseSucceed(() => null),
          );
          if (fallback !== null) {
            startRef = fallback.startRef;
            baseRefName = fallback.baseRefName;
            yield* setupTracker.update(threadId, (snapshot) => ({
              ...snapshot,
              baseRef: baseRefName,
            }));
          }
        }
        yield* setupTracker.stageStatus(threadId, "checkout", "running");
        const created = yield* taskFolders
          .create({
            plan,
            branch,
            projectStart: { refName: startRef, baseRefName },
            baseBranch: baseRef,
            startFromOrigin,
            projectCommands: projectCommandsNow,
            projectProgress: worktreeProgress,
            onClaimed: (taskFolder, claimedBranch) =>
              Effect.sync(() => {
                createdTaskFolder = taskFolder.root;
                createdWorktreePath = taskFolder.projectPath;
                // A task folder never checks out an existing branch: the one it claims is new.
                createdBranch = claimedBranch;
              }),
            onRepository: ({ name, done, total }) =>
              setupTracker.stage(threadId, "checkout", {
                detail: `${name} (${done} of ${total})`,
              }),
          })
          .pipe(Effect.mapError(mapError(input, "provision-worktree", threadId)));
        leftOutDetail = TaskFolders.leftOutRepositoriesDetail(created.skippedRepositories);
        return {
          cwd: created.taskFolder.projectPath,
          branch: created.branch,
          worktreePath: created.taskFolder.projectPath,
        };
      });

      const location =
        strategy.type === "worktree" && taskPlan !== null && requestedBranch !== undefined
          ? yield* provisionTaskFolder(
              taskPlan,
              strategy.baseRef,
              strategy.startFromOrigin === true,
              requestedBranch,
            )
          : yield* prepareLocation;
      const branch = location.branch;
      const worktreePath = location.worktreePath;
      yield* setupTracker.update(threadId, (snapshot) => ({
        ...snapshot,
        worktreePath,
        branch,
        // A checkout without submodules emits no submodule callbacks.
        stages: snapshot.stages.map((stage) =>
          stage.id === "submodules" && stage.status === "pending"
            ? { ...stage, status: "skipped", detail: "none" }
            : stage,
        ),
      }));
      yield* leftOutDetail === undefined
        ? setupTracker.stageStatus(threadId, "checkout", "done")
        : setupTracker.stageStatus(threadId, "checkout", "warning", leftOutDetail);
      // Do not rewrite reused worktrees; that could undo the original branch rename.
      if (reused === undefined && attachWorktree === undefined) {
        // An existing worktree launched without a branch records its checkout's. Kept out of
        // `branch` so a checkout on a temporary branch is not renamed below.
        const recordedBranch =
          branch ??
          (worktreePath === null
            ? null
            : yield* git.currentBranch(worktreePath).pipe(Effect.orElseSucceed(() => null)));
        yield* threads
          .dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make(`${input.commandId}:workspace`),
            threadId,
            branch: recordedBranch,
            worktreePath,
            workspaceRoot: location.cwd,
          })
          .pipe(
            Effect.mapError(mapError(input, "update-thread", threadId)),
            Effect.tap(() =>
              Effect.sync(() => {
                workspaceRecorded = true;
              }),
            ),
            Effect.uninterruptible,
          );
      } else if (reused !== undefined) {
        workspaceRecorded = true;
      }

      if (
        reused === undefined &&
        worktreePath !== null &&
        branch !== null &&
        initialMessage !== undefined &&
        (generatedTemporaryBranch || isTemporaryWorktreeBranch(branch))
      ) {
        const oldBranch = branch;
        const worktreeCwd = worktreePath;
        const generatedName =
          branchName === null
            ? generateBranchNameFor(worktreeCwd, initialMessage)
            : Fiber.join(branchName);
        branchRename = yield* generatedName.pipe(
          Effect.flatMap(({ branch: newBranch, exactName }) =>
            Effect.suspend(
              (): Effect.Effect<
                { readonly branch: string },
                GitManagerServiceError | TaskFolderError
              > =>
                createdTaskFolder === null
                  ? git.renameBranch({
                      cwd: worktreeCwd,
                      oldBranch,
                      newBranch,
                      ...(exactName ? { exactName: true } : {}),
                    })
                  : taskFolders.renameBranch({
                      root: createdTaskFolder,
                      oldBranch,
                      newBranch,
                      ...(exactName ? { exactName: true } : {}),
                    }),
            ).pipe(
              // A cancel must see the renamed branch, or its cleanup deletes the old name.
              Effect.tap((renamed) =>
                Effect.sync(() => {
                  createdBranch = renamed.branch;
                }),
              ),
              Effect.uninterruptible,
            ),
          ),
          Effect.flatMap((renamed) =>
            Effect.gen(function* () {
              if (attachWorktree !== undefined) return;
              yield* threads
                .dispatch({
                  type: "thread.metadata.update",
                  commandId: CommandId.make(`${input.commandId}:branch-rename`),
                  threadId,
                  branch: renamed.branch,
                  worktreePath: worktreeCwd,
                  workspaceRoot: worktreeCwd,
                  expectedBranch: oldBranch,
                  expectedWorktreePath: worktreeCwd,
                })
                .pipe(
                  Effect.catchCause((cause) =>
                    Effect.logWarning("Parent thread worktree branch update failed", {
                      threadId,
                      cause,
                    }),
                  ),
                );
              // Update parents first so children inherit names; reread each pass for newly updated descendants.
              const visited = new Set([threadId]);
              while (true) {
                const snapshot = yield* threads.getShellSnapshot({ worktreePath: worktreeCwd });
                const sharing = [...snapshot.threads, ...snapshot.archivedThreads].filter(
                  (thread) => !visited.has(thread.id) && thread.branch === oldBranch,
                );
                if (sharing.length === 0) break;
                for (const thread of sharing) {
                  visited.add(thread.id);
                  yield* threads
                    .dispatch({
                      type: "thread.metadata.update",
                      commandId: CommandId.make(`${input.commandId}:branch-rename:${thread.id}`),
                      threadId: thread.id,
                      branch: renamed.branch,
                      expectedBranch: oldBranch,
                      expectedWorktreePath: worktreeCwd,
                    })
                    .pipe(
                      Effect.catchCause((cause) =>
                        Effect.logWarning("Shared thread worktree branch update failed", {
                          threadId: thread.id,
                          cause,
                        }),
                      ),
                    );
                }
              }
            }),
          ),
          Effect.catchCause((cause) =>
            Effect.logWarning("Thread worktree branch rename failed", {
              commandId: input.commandId,
              threadId,
              oldBranch,
              cause,
            }).pipe(
              Effect.andThen(
                runId === null || Cause.hasInterruptsOnly(cause)
                  ? Effect.void
                  : recordBranchRenameFailure(threadId, runId, oldBranch, cause),
              ),
            ),
          ),
          Effect.forkIn(preparationScope),
        );
      } else {
        yield* stopBranchName;
      }

      const cwd = location.cwd;
      if (runId !== null) {
        yield* threads
          .dispatch({
            type: "prepared-run.progress",
            commandId: CommandId.make(`${input.commandId}:progress:setup`),
            threadId,
            runId,
            phase: "setup",
          })
          .pipe(Effect.mapError(mapError(input, "update-thread", threadId)));
      }
      yield* setupTracker.stageStatus(threadId, "setup-script", "running");
      const setup =
        (yield* projectCommandsNow) !== "permitted"
          ? ({ status: "no-script" } as const)
          : yield* setupScripts
              .runForThread({
                threadId,
                waitForCompletion: true,
                beforeRun: reservations
                  .reserve({ operationId: input.commandId, directory: cwd })
                  .pipe(Scope.provide(yield* Effect.scope)),
                projectId: project.id,
                projectCwd: project.workspaceRoot,
                worktreePath: cwd,
                canWriteCommand: projectCommandsNow.pipe(
                  Effect.map((policy) => policy === "permitted"),
                ),
                ...(tracked
                  ? {
                      observeCompletion: {
                        onOutputLine: (line: string) =>
                          setupTracker.appendTail(threadId, "setup-script", line),
                      },
                    }
                  : {}),
                project: {
                  id: project.id,
                  workspaceRoot: project.workspaceRoot,
                  scripts: project.scripts,
                },
              })
              .pipe(Effect.mapError(mapError(input, "run-setup-script", threadId)));

      if (setup.status === "completed" || setup.status === "started") {
        yield* setupTracker.update(threadId, (snapshot) => ({
          ...snapshot,
          setupScript: {
            name: setup.scriptName,
            command: setup.scriptCommand,
            terminalId: setup.terminalId,
          },
        }));
        // A composer may have scanned the worktree before the script linked its skills.
        if (setup.status === "completed") yield* providerRegistry.rescanWorkspace(cwd);
        yield* setupTracker.stageStatus(threadId, "setup-script", "done");
      } else {
        yield* setupTracker.stageStatus(threadId, "setup-script", "skipped");
      }
      // The agent must start on the branch name the thread will show.
      if (branchRename !== null) yield* Fiber.join(branchRename);
      yield* setupTracker.markUncancellable(threadId);
      yield* setupTracker.stageStatus(threadId, "agent", "running");
      yield* Effect.gen(function* () {
        if (attachWorktree !== undefined) {
          workspaceRecorded = true;
          yield* attachWorktree(cwd).pipe(
            Effect.mapError(mapError(input, "provision-worktree", threadId)),
          );
        }
        if (runId !== null) {
          yield* threads
            .dispatch({
              type: "prepared-run.release",
              commandId: CommandId.make(`${input.commandId}:release`),
              threadId,
              runId,
            })
            .pipe(Effect.mapError(mapError(input, "release-run", threadId)));
        }
        workspaceReleased = true;
        yield* releaseWorkspace;
      }).pipe(Effect.uninterruptible);
      yield* setupTracker.stageStatus(threadId, "agent", "done");
      yield* setupTracker.finish(threadId, "done");
    }).pipe(
      Effect.onError((cause) =>
        Effect.gen(function* () {
          const cancelled = Cause.hasInterruptsOnly(cause);
          // Not yet handed to a rename, so nothing will use the name.
          if (branchRename === null) yield* stopBranchName;
          yield* setupTracker.finish(
            threadId,
            cancelled ? "cancelled" : "failed",
            cancelled ? null : failureDetail(Cause.squash(cause)),
          );
          if (cancelled && setupTerminalId)
            yield* terminals
              .close({ threadId, terminalId: setupTerminalId, deleteHistory: true })
              .pipe(Effect.ignore);
          if (
            tracked &&
            createdWorktreePath &&
            ((cancelled && !workspaceReleased) || !workspaceRecorded)
          ) {
            if (branchRename !== null) yield* Fiber.interrupt(branchRename);
            yield* stopBranchName;
            const removedPath = createdWorktreePath;
            const removedBranch = createdBranch;
            const removedTaskFolder = createdTaskFolder;
            const remove = Effect.suspend(
              (): Effect.Effect<void, GitCommandError | TaskFolderError> =>
                removedTaskFolder === null
                  ? git
                      .removeWorktree({
                        cwd: project.workspaceRoot,
                        path: removedPath,
                        force: true,
                      })
                      .pipe(
                        Effect.andThen(
                          removedBranch === null
                            ? Effect.void
                            : git
                                .deleteLocalBranch({
                                  cwd: project.workspaceRoot,
                                  refName: removedBranch,
                                  force: true,
                                })
                                .pipe(Effect.ignoreCause({ log: true })),
                        ),
                      )
                  : taskFolders
                      .remove({
                        root: removedTaskFolder,
                        force: true,
                        forget: true,
                        projectCommands: projectCommandsNow,
                        deleteBranch: removedBranch ?? undefined,
                      })
                      .pipe(
                        Effect.flatMap(({ kept }) =>
                          kept.length === 0
                            ? Effect.void
                            : Effect.fail(
                                new TaskFolderError({
                                  operation: "remove",
                                  detail: `Kept ${kept.map((entry) => entry.path).join(", ")}.`,
                                }),
                              ),
                        ),
                      ),
            );
            yield* Effect.gen(function* () {
              // An explicit launch can bind a repository inside a task folder during setup.
              if (yield* worktreeIsShared(removedTaskFolder ?? removedPath, threadId)) return;
              // Keep the binding if removal fails so a retry can find the checkout.
              yield* sources.beforeRemove({ path: removedTaskFolder ?? removedPath });
              yield* remove;
              yield* threads
                .dispatch({
                  type: "thread.metadata.update",
                  commandId: CommandId.make(`${input.commandId}:cancel-workspace`),
                  threadId,
                  expectedWorktreePath: workspaceRecorded ? removedPath : null,
                  worktreePath: null,
                  workspaceRoot: null,
                  branch: null,
                })
                .pipe(Effect.ignore);
            }).pipe(
              Effect.catchCause((removeCause) =>
                Effect.logWarning("Failed to remove an abandoned thread worktree", {
                  commandId: input.commandId,
                  threadId,
                  path: removedPath,
                  cause: removeCause,
                }),
              ),
            );
          }
        }),
      ),
    );
  }, Effect.scoped);

  const failPreparedRun = (
    input: Pick<PreparationInput, "commandId">,
    threadId: ThreadId,
    runId: RunId | null,
    cause: unknown,
    retryPersistence = true,
  ) => {
    if (runId === null) {
      return Effect.logWarning("Thread workspace preparation failed", {
        commandId: input.commandId,
        threadId,
        cause,
      });
    }
    const persistFailure = threads.dispatch({
      type: "prepared-run.fail",
      commandId: CommandId.make(`${input.commandId}:fail`),
      threadId,
      runId,
      failure: makeProviderFailure({
        cause,
        message: failureDetail(cause),
        class: "validation_error",
        retryable: false,
      }),
    });
    const runIsPreparing = threads.getThreadRecords(threadId, ["runs"], { runIds: [runId] }).pipe(
      Effect.map((current) =>
        current.runs.some((run) => run.id === runId && run.status === "preparing"),
      ),
      // The read can fail in the same outage, which says nothing about the run.
      Effect.catchCause(() => Effect.succeed(true)),
    );
    return persistFailure.pipe(
      Effect.catchCause((persistCause) =>
        Effect.gen(function* () {
          yield* Effect.logWarning("Failed to persist thread workspace preparation failure", {
            commandId: input.commandId,
            threadId,
            cause,
            persistCause,
          });
          if (
            !retryPersistence ||
            Cause.hasInterruptsOnly(persistCause) ||
            !(yield* runIsPreparing)
          )
            return;
          // A full disk rejects this write as well, and nothing else moves the run out of
          // "preparing", so it would hold the thread's queue until a restart. Retry until
          // storage recovers or the run settles another way.
          yield* persistFailure.pipe(
            // Storage failures can be defects; retry both failure channels.
            Effect.catchCauseIf(
              (retryCause) => !Cause.hasInterruptsOnly(retryCause),
              (retryCause) =>
                runIsPreparing.pipe(
                  Effect.flatMap((preparing) =>
                    preparing ? Effect.fail(retryCause) : Effect.void,
                  ),
                ),
            ),
            // oxlint-disable-next-line t3code/no-unbounded-retry -- nothing else moves the run out of preparing; ends when storage recovers, the run settles another way, or the fiber is interrupted
            Effect.retry(
              Schedule.exponential("1 second").pipe(
                Schedule.modifyDelay(({ duration }) =>
                  Effect.succeed(Duration.min(duration, Duration.seconds(30))),
                ),
              ),
            ),
            Effect.ignoreCause,
            // Callers reach this from finalizers; shutdown must still be able to stop it.
            Effect.interruptible,
          );
        }),
      ),
    );
  };

  const reservePreparation = (commandId: CommandId) =>
    Ref.modify(scheduledLaunches, (scheduled) => {
      if (scheduled.has(commandId)) return [false, scheduled] as const;
      const next = new Set(scheduled);
      next.add(commandId);
      return [true, next] as const;
    });

  const releasePreparation = (commandId: CommandId) =>
    Ref.update(scheduledLaunches, (scheduled) => {
      const next = new Set(scheduled);
      next.delete(commandId);
      return next;
    });

  const schedulePreparation = Effect.fn("ThreadLaunchService.schedulePreparation")(function* (
    input: PreparationInput,
    threadId: ThreadId,
    runId: RunId | null,
    reservation: CommandId = input.commandId,
  ) {
    // Hold before forking, so a message sent once the launch returns sees the pending worktree.
    const holdsWorkspace =
      input.workspaceStrategy.type === "worktree" || input.reusedWorktree !== undefined;
    const releaseWorkspace = holdsWorkspace
      ? yield* setupTracker.holdWorkspace(threadId)
      : Effect.void;
    const preparation = Effect.gen(function* () {
      const prepare = prepareInBackground(input, threadId, runId, releaseWorkspace);
      if (
        runId === null ||
        (input.workspaceStrategy.type !== "worktree" && input.reusedWorktree === undefined)
      ) {
        return yield* prepare;
      }
      const afterSequence = yield* threads.getThreadEventSequence(threadId);
      const projection = yield* threads.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
      if (projection.runs.find((run) => run.id === runId)?.status !== "preparing") return;
      const interruption = threads
        .streamStoredEventsFrom({ threadId, afterSequence, eventType: "run.updated" })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" &&
              stored.event.payload.id === runId &&
              (stored.event.payload.status === "interrupted" ||
                stored.event.payload.status === "cancelled"),
          ),
          Stream.runHead,
          Effect.flatMap((event) => (Option.isSome(event) ? Effect.interrupt : Effect.never)),
        );
      yield* Effect.raceFirst(prepare, interruption);
    });
    yield* preparation.pipe(
      Effect.onError((cause) =>
        Effect.andThen(
          // No run carries this failure, so the next message must not start in the checkout.
          runId === null && holdsWorkspace && !Cause.hasInterruptsOnly(cause)
            ? setupTracker.failWorkspace(threadId, failureDetail(Cause.squash(cause)))
            : Effect.void,
          failPreparedRun(
            input,
            threadId,
            runId,
            Cause.hasInterruptsOnly(cause) ? "Worktree setup cancelled." : Cause.squash(cause),
          ),
        ),
      ),
      Effect.ignoreCause,
      Effect.ensuring(Effect.andThen(releaseWorkspace, releasePreparation(reservation))),
      Effect.forkIn(preparationScope),
    );
  });

  const launch: ThreadLaunchService["Service"]["launch"] = Effect.fn("ThreadLaunchService.launch")(
    function* (request: ThreadLaunchInput & { readonly forgeRemote?: string }) {
      // Scratch has no Git repository. Normalize before folder allocation so
      // durable preparation and retries use the thread's own Scratch folder.
      let input: ThreadLaunchInput & { readonly forgeRemote?: string } =
        request.projectId !== null &&
        request.workspaceStrategy.type === "worktree" &&
        (yield* managedFolders.isScratchProject(request.projectId))
          ? { ...request, workspaceStrategy: { type: "root" } }
          : request;
      if (
        input.projectId === null &&
        (input.workspaceStrategy.type !== "root" ||
          input.workspaceStrategy.branch != null ||
          input.attachLocation ||
          input.reuseExistingThread)
      ) {
        return yield* mapError(
          input,
          "resolve-project",
        )("A new conversation without a repository starts in its own folder.");
      }
      if (input.projectId !== null)
        yield* ProjectCloneTracker.rejectCommandsDuringClone(cloneTracker, {
          type: "thread.create",
          projectId: input.projectId,
        }).pipe(Effect.mapError(mapError(input, "resolve-project")));
      const project =
        input.projectId === null
          ? null
          : yield* projects.getById(input.projectId).pipe(
              Effect.mapError(mapError(input, "resolve-project")),
              Effect.flatMap(
                Option.match({
                  onNone: () =>
                    Effect.fail(mapError(input, "resolve-project")("Project not found.")),
                  onSome: Effect.succeed,
                }),
              ),
            );
      if (input.reuseExistingThread === true && input.threadId === undefined) {
        return yield* mapError(
          input,
          "update-thread",
        )("Reusing an existing thread requires a thread id.");
      }

      const launchReceipt = yield* readReceipt(input, input.commandId);
      const choice = input.modelSelection;
      const recordedId = Option.isSome(launchReceipt) ? launchReceipt.value.threadId : undefined;
      const recorded =
        recordedId == null
          ? null
          : yield* threads
              .getThreadShell(recordedId)
              .pipe(Effect.mapError(mapError(input, "read-receipt", recordedId)));
      if (
        Option.isSome(launchReceipt) &&
        launchReceipt.value.status === "accepted" &&
        recorded !== null &&
        !applicationBindingsEqual(recorded.applicationAgent, input.applicationAgent)
      ) {
        return yield* mapError(
          input,
          input.reuseExistingThread === true ? "update-thread" : "create-thread",
          recordedId,
        )("Thread application binding does not match.");
      }
      // A retry replays the accepted selection, even after a policy or budget change.
      const modelSelection =
        recorded?.modelSelection ??
        (input.admission || "complexity" in choice
          ? yield* Effect.gen(function* () {
              const settings = yield* serverSettings.getSettings.pipe(
                Effect.mapError(mapError(input, "select-model")),
              );
              const job = {
                settings: resolveProjectSettings(settings, input.projectId, project).settings,
                projectId: input.projectId,
                applicationAgent: input.applicationAgent !== undefined,
                runtimeMode: input.runtimeMode,
                context: {
                  repositoryFree: input.projectId === null && input.applicationAgent === undefined,
                  locationContext: !!input.attachLocation,
                  ...(input.admission === "scheduled"
                    ? { budgetCheckAt: yield* Clock.currentTimeMillis }
                    : {}),
                },
              };
              const selection =
                "complexity" in choice
                  ? routing
                      .independent({ ...job, ...choice })
                      .pipe(Effect.map((decision) => decision.selection))
                  : routing.checkThreadModel({ ...job, pin: choice });
              return yield* selection.pipe(
                Effect.mapError((error) => mapError(input, "select-model")(error.message)),
              );
            }).pipe(Effect.interruptible)
          : choice);
      yield* threads.assertProviderInstanceEnabled({
        applicationAgent: input.applicationAgent !== undefined,
        projectId: input.projectId,
        commandId: input.commandId,
        instanceId: modelSelection.instanceId,
      });
      if (
        project !== null &&
        input.workspaceStrategy.type === "root" &&
        input.importedNativeThread === undefined &&
        (yield* locations
          .isForgeMirror(project.workspaceRoot)
          .pipe(Effect.mapError(mapError(input, "resolve-project"))))
      ) {
        const target = yield* Effect.gen(function* () {
          const requestedBranch =
            input.workspaceStrategy.type === "root" ? input.workspaceStrategy.branch : undefined;
          const remotes = yield* gitCore.execute({
            cwd: project.workspaceRoot,
            operation: "ThreadLaunchService.forgeRemotes",
            args: ["remote"],
          });
          if (remotes.stdoutTruncated) {
            return yield* Effect.fail(
              "Git remote discovery was truncated; cannot choose a Forge worktree target.",
            );
          }
          const explicitRemote =
            requestedBranch === undefined
              ? null
              : parseRemoteRefWithRemoteNames(requestedBranch, parseRemoteNames(remotes.stdout));
          const remoteName =
            explicitRemote?.remoteName ??
            (yield* gitCore.resolvePrimaryRemoteName(project.workspaceRoot));
          const baseRef =
            explicitRemote?.branchName ??
            requestedBranch ??
            (yield* gitCore.resolveDefaultBranchName(project.workspaceRoot, remoteName));
          if (baseRef === null) {
            return yield* Effect.fail(
              "The Forge remote default branch is unknown. Choose New worktree and select a remote base branch.",
            );
          }
          return { remoteName, baseRef };
        }).pipe(Effect.mapError(mapError(input, "provision-worktree")));
        input = {
          ...input,
          workspaceStrategy: { type: "worktree", baseRef: target.baseRef },
          forgeRemote: target.remoteName,
        };
      }
      return yield* Effect.gen(function* () {
        // Recover ids from accepted launch receipts before allocating; retries have no client id and new ids collide with receipts.
        const reusableLaunchReceipt =
          input.threadId === undefined &&
          Option.isSome(launchReceipt) &&
          launchReceipt.value.status === "accepted" &&
          launchReceipt.value.commandType === "thread.create"
            ? launchReceipt.value
            : undefined;
        const candidateThreadId =
          input.threadId ??
          reusableLaunchReceipt?.threadId ??
          (yield* ids.allocate
            .thread({ projectId: input.projectId })
            .pipe(Effect.mapError(mapError(input, "create-thread"))));

        if (reusableLaunchReceipt !== undefined) {
          const shell = yield* threads
            .getThreadShell(candidateThreadId)
            .pipe(Effect.mapError(mapError(input, "create-thread", candidateThreadId)));
          if (shell === null) {
            return yield* mapError(input, "create-thread", candidateThreadId)("Thread not found.");
          }
          if (shell.projectId !== input.projectId) {
            return yield* mapError(
              input,
              "resolve-project",
              candidateThreadId,
            )("Project identity changed.");
          }
          if (!applicationBindingsEqual(shell.applicationAgent, input.applicationAgent)) {
            return yield* mapError(
              input,
              "create-thread",
              candidateThreadId,
            )("Thread application binding does not match.");
          }
        }

        if (input.reuseExistingThread === true && Option.isNone(launchReceipt)) {
          yield* validateReusableThread(input, candidateThreadId);
        }

        if (input.reuseExistingThread === true && Option.isNone(launchReceipt)) {
          yield* validateReusableThread(input, candidateThreadId);
        }

        const recordedThread = Option.isSome(launchReceipt)
          ? yield* threads
              .getThreadShell(candidateThreadId)
              .pipe(Effect.mapError(mapError(input, "create-thread", candidateThreadId)))
          : null;
        const neutral =
          input.neutralWorkspace === true &&
          input.workspaceStrategy.type === "root" &&
          input.reuseExistingThread !== true;
        const scratchFolder =
          project !== null &&
          input.workspaceStrategy.type === "root" &&
          Option.isNone(launchReceipt)
            ? yield* Effect.gen(function* () {
                const folder = yield* managedFolders.folderForThread({
                  projectId: neutral
                    ? (yield* managedFolders.ensureScratchProject).projectId
                    : input.projectId,
                  threadId: candidateThreadId,
                  text: input.initialMessage?.text ?? input.title,
                  ownerSubject: input.personSubject,
                });
                if (neutral && Option.isNone(folder))
                  return yield* Effect.fail("Scratch is unavailable for this conversation.");
                return folder;
              }).pipe(Effect.mapError(mapError(input, "provision-worktree", candidateThreadId)))
            : Option.none<string>();
        const workspaceStrategy = input.workspaceStrategy;
        const initialBranch =
          recordedThread !== null
            ? recordedThread.branch
            : Option.isSome(scratchFolder)
              ? (workspaceStrategy.branch ?? null)
              : project === null
                ? null
                : yield* Effect.interruptible(
                    launchBranch(workspaceStrategy, project.workspaceRoot),
                  );
        const initialWorktreePath =
          recordedThread !== null
            ? recordedThread.worktreePath
            : workspaceStrategy.type === "existing_worktree"
              ? workspaceStrategy.worktreePath
              : null;
        const workspaceRoot =
          recordedThread !== null
            ? recordedThread.workspaceRoot
            : Option.getOrElse(
                scratchFolder,
                () =>
                  initialWorktreePath ??
                  (workspaceStrategy.type === "worktree" ? null : (project?.workspaceRoot ?? null)),
              );
        const initialMessage =
          input.initialMessage === undefined
            ? undefined
            : {
                messageId:
                  input.initialMessage.messageId ??
                  (yield* ids.allocate
                    .message({ threadId: candidateThreadId, ordinal: 1 })
                    .pipe(Effect.mapError(mapError(input, "dispatch-message", candidateThreadId)))),
                text: input.initialMessage.text,
                ...(input.initialMessage.scheduledTaskId === undefined
                  ? {}
                  : { scheduledTaskId: input.initialMessage.scheduledTaskId }),
                ...(input.background ? { background: true } : {}),
                ...(input.initialMessage.senderThreadId === undefined
                  ? {}
                  : { senderThreadId: input.initialMessage.senderThreadId }),
                ...(input.initialMessage.linkedSender === undefined
                  ? {}
                  : { linkedSender: input.initialMessage.linkedSender }),
                attachments: input.initialMessage.attachments,
                ...(input.initialMessage.context ? { context: input.initialMessage.context } : {}),
                ...(input.initialMessage.outputSchema === undefined
                  ? {}
                  : { outputSchema: input.initialMessage.outputSchema }),
                ...(input.generateTitle === true ? { titleSeed: input.title } : {}),
              };
        const claimDispatch =
          input.reuseExistingThread === true
            ? threads.dispatch({
                type: "thread.metadata.update",
                commandId: input.commandId,
                threadId: candidateThreadId,
                expectedEmpty: true,
                branch: initialBranch,
                worktreePath: initialWorktreePath,
                workspaceRoot,
              })
            : threads.dispatch({
                type: "thread.create",
                commandId: input.commandId,
                threadId: candidateThreadId,
                projectId: input.projectId,
                title: input.title,
                ...(input.titleRenamed === true ? { titleRenamed: true } : {}),
                modelSelection,
                ...("complexity" in choice && input.applicationAgent === undefined
                  ? { autoModelTier: choice.complexity }
                  : {}),
                runtimeMode: input.runtimeMode,
                interactionMode: input.interactionMode,
                branch: initialBranch,
                worktreePath: initialWorktreePath,
                workspaceRoot,
                ...(input.reviewPullRequest === undefined
                  ? {}
                  : { reviewPullRequest: input.reviewPullRequest }),
                ...(input.applicationAgent === undefined
                  ? {}
                  : { applicationAgent: input.applicationAgent }),
                ...(input.toolOverrides === undefined
                  ? {}
                  : { toolOverrides: input.toolOverrides }),
                ...(input.importedNativeThread === undefined
                  ? {}
                  : { importedNativeThread: input.importedNativeThread }),
                ...(input.personSubject === undefined
                  ? {}
                  : { personSubject: input.personSubject }),
                ...(input.sharedWith === undefined ? {} : { sharedWith: input.sharedWith }),
                ...(neutral ? { neutralContext: true as const } : {}),
                ...(input.linkOrigin === undefined ? {} : { linkOrigin: input.linkOrigin }),
                ...(input.delegatedFrom === undefined
                  ? {}
                  : { delegatedFrom: input.delegatedFrom }),
                ...(input.workflowRun === undefined ? {} : { workflowRun: input.workflowRun }),
                createdBy: input.createdBy,
                creationSource: input.creationSource,
                ...(initialMessage === undefined || input.attachLocation !== undefined
                  ? {}
                  : {
                      initialMessage:
                        project === null
                          ? initialMessage
                          : { ...initialMessage, workspaceStrategy },
                    }),
              });
        const claimed = yield* claimDispatch.pipe(
          Effect.mapError(
            mapError(
              input,
              input.reuseExistingThread === true ? "update-thread" : "create-thread",
              candidateThreadId,
            ),
          ),
        );
        const threadId =
          claimed.storedEvents.find((stored) => stored.event.type.startsWith("thread."))?.event
            .threadId ?? candidateThreadId;
        const committedThread = yield* threads
          .getThreadShell(threadId)
          .pipe(Effect.mapError(mapError(input, "resolve-project", threadId)));
        if (committedThread?.projectId !== input.projectId) {
          return yield* mapError(input, "resolve-project", threadId)("Project identity changed.");
        }
        if (!applicationBindingsEqual(committedThread.applicationAgent, input.applicationAgent)) {
          return yield* mapError(
            input,
            input.reuseExistingThread === true ? "update-thread" : "create-thread",
            threadId,
          )("Thread application binding does not match.");
        }
        let runId: RunId | null = null;
        let messageSequence: number | undefined;
        let messageWasAlreadyAccepted = false;
        if (input.attachLocation && initialMessage === undefined) {
          yield* input
            .attachLocation(threadId)
            .pipe(
              Effect.interruptible,
              Effect.mapError(mapError(input, "provision-worktree", threadId)),
            );
        }
        if (initialMessage !== undefined) {
          // A new thread's claim carries its first message. A reused thread, or a replayed
          // claim that carried none, takes it in a command of its own.
          let accepted = claimed;
          if (!claimed.storedEvents.some((stored) => stored.event.type === "run.created")) {
            const messageCommandId = initialMessageCommandId(input.commandId);
            const messageReceipt = yield* readReceipt(input, messageCommandId);
            messageWasAlreadyAccepted = Option.isSome(messageReceipt);
            if (!messageWasAlreadyAccepted && input.attachLocation) {
              yield* input
                .attachLocation(threadId)
                .pipe(
                  Effect.interruptible,
                  Effect.mapError(mapError(input, "provision-worktree", threadId)),
                );
            }
            accepted = yield* threads
              .dispatch({
                ...initialMessage,
                type: "message.dispatch",
                commandId: messageCommandId,
                threadId,
                modelSelection:
                  input.reuseExistingThread === true
                    ? modelSelection
                    : committedThread.modelSelection,
                dispatchMode:
                  project === null
                    ? { type: "start_immediately" }
                    : { type: "defer_start", workspaceStrategy },
                ...(input.personSubject === undefined
                  ? {}
                  : { personSubject: input.personSubject }),
                createdBy: input.createdBy,
                creationSource: input.creationSource,
              })
              .pipe(
                // An agent's launch can land on a thread that a replay, or a concurrent
                // launch with the same key, created with broader modes. The orchestrator
                // refuses the message under the thread's lock; the user's own clients
                // launch into their own drafts, whatever modes those hold.
                input.createdBy === "agent"
                  ? Effect.provideService(DispatchModeLimit, {
                      runtimeMode: input.runtimeMode,
                      interactionMode: input.interactionMode,
                    })
                  : (effect) => effect,
                Effect.mapError(mapError(input, "dispatch-message", threadId)),
              );
          }
          // A concurrent retry can read no receipt and still replay the dispatch.
          messageWasAlreadyAccepted ||= accepted.replayed === true;
          messageSequence = accepted.sequence;
          const runCreated = accepted.storedEvents.find(
            (stored) => stored.event.type === "run.created",
          );
          runId = runCreated?.event.type === "run.created" ? runCreated.event.payload.id : null;
          if (runId === null) {
            return yield* mapError(
              input,
              "dispatch-message",
              threadId,
            )("Initial message was accepted without a durable run.");
          }
        }

        // Fork preparation before the full projection read; it is only part of the reply.
        // An empty launch has no run to resume: its retry prepares the worktree again
        // while the thread has none, as an interrupted or cancelled setup leaves it.
        const resumesEmptyWorktree =
          runId === null &&
          Option.isSome(launchReceipt) &&
          workspaceStrategy.type === "worktree" &&
          committedThread.worktreePath === null;
        const shouldSchedule =
          runId !== null || Option.isNone(launchReceipt) || resumesEmptyWorktree;
        if (project !== null && shouldSchedule && (yield* reservePreparation(input.commandId))) {
          yield* Effect.gen(function* () {
            // An overlapping retry may have bound a worktree and released the reservation
            // since `committedThread` was read; only a read under the reservation is current.
            if (resumesEmptyWorktree) {
              const latest = yield* threads
                .getThreadShell(threadId)
                .pipe(Effect.mapError(mapError(input, "update-thread", threadId)));
              if (latest?.worktreePath !== null) {
                return yield* releasePreparation(input.commandId);
              }
            }
            const current =
              runId === null
                ? null
                : yield* threads
                    .getThreadRecords(threadId, ["runs"], { runIds: [runId] })
                    .pipe(Effect.mapError(mapError(input, "update-thread", threadId)));
            if (
              current !== null &&
              !current.runs.some((run) => run.id === runId && run.status === "preparing")
            ) {
              return yield* releasePreparation(input.commandId);
            }
            const boundWorktreePath = current?.thread.worktreePath ?? null;
            // A retry prepares the workspace the accepted launch asked for, not the
            // retry's own strategy, whose defaults may resolve differently.
            const accepted = current?.runs.find((run) => run.id === runId)?.workspacePreparation;
            const retryStrategy =
              Option.isSome(launchReceipt) && accepted?.type === "root"
                ? accepted
                : workspaceStrategy;
            const preparationStrategy: ThreadLaunchWorkspaceStrategy =
              Option.isSome(launchReceipt) &&
              (accepted?.type === "worktree" || accepted?.type === "existing_worktree")
                ? accepted
                : Option.isSome(launchReceipt) &&
                    retryStrategy.type === "root" &&
                    boundWorktreePath !== null
                  ? {
                      type: "existing_worktree",
                      worktreePath: boundWorktreePath,
                      branch: retryStrategy.branch,
                    }
                  : retryStrategy;
            // A folder launch prepares the folder the thread recorded, such as its own Scratch folder.
            const recordedWorkspaceRoot = current?.thread.workspaceRoot ?? workspaceRoot;
            // The thread's link decides, as it does when preparation is retried: a request
            // that reuses a thread names none.
            const { linkOrigin: _requestLinkOrigin, ...preparationRequest } = input;
            // The accepted run's message says who asked, as it does when preparation is
            // retried: a request that repeats the launch may name someone else.
            const acceptedRun = current?.runs.find((run) => run.id === runId);
            const acceptedMessages =
              acceptedRun === undefined
                ? null
                : (yield* threads
                    .getThreadRecords(threadId, ["messages"], {
                      messageIds: [acceptedRun.userMessageId],
                    })
                    .pipe(Effect.mapError(mapError(input, "update-thread", threadId)))).messages;
            const askedBy =
              current === null || acceptedRun === undefined || acceptedMessages === null
                ? input.createdBy === "agent"
                  ? { askedByAgent: { threadId: input.initialMessage?.senderThreadId } }
                  : {}
                : askedByAgent(
                    current.thread,
                    acceptedMessages.find((message) => message.id === acceptedRun.userMessageId),
                  );
            // The earlier attempt's workspace commands are already recorded, so a resumed
            // setup needs its own ids to bind the new worktree.
            const commandId = resumesEmptyWorktree
              ? CommandId.make(`${input.commandId}:resume:${yield* randomUuidV4}`)
              : input.commandId;
            yield* schedulePreparation(
              {
                ...preparationRequest,
                commandId,
                projectId: project.id,
                ...askedBy,
                workspaceStrategy: preparationStrategy,
                ...(committedThread.linkOrigin === undefined
                  ? {}
                  : { linkOrigin: committedThread.linkOrigin }),
                ...(preparationStrategy.type === "root" && recordedWorkspaceRoot !== null
                  ? { recordedWorkspaceRoot }
                  : {}),
              },
              threadId,
              runId,
              input.commandId,
            );
          }).pipe(Effect.onError(() => releasePreparation(input.commandId)));
        }
        const projection = yield* threads
          .getThreadProjection(threadId)
          .pipe(Effect.mapError(mapError(input, "create-thread", threadId)));

        return {
          threadId,
          projection,
          // An attempt that failed after claiming the thread recorded nothing, so
          // only a repeat of the final write counts as resumed.
          resumed:
            input.initialMessage === undefined
              ? Option.isSome(launchReceipt) || claimed.replayed === true
              : messageWasAlreadyAccepted,
          ...(messageSequence === undefined ? {} : { sequence: messageSequence }),
        };
      });
    },
    Effect.scoped,
    // The message commits a preparing run that only this call schedules, so a
    // caller that goes away must not stop the launch between the two.
    Effect.uninterruptible,
  );

  const prepareRun: ThreadLaunchService["Service"]["prepareRun"] = Effect.fn(
    "ThreadLaunchService.prepareRun",
  )(function* (input) {
    const scheduled = yield* Effect.gen(function* () {
      const { thread, runs } = yield* threads.getThreadRecords(input.threadId, ["runs"], {
        runIds: [input.runId],
      });
      const run = runs.find((candidate) => candidate.id === input.runId);
      const workspacePreparation = run?.workspacePreparation;
      if (run?.status !== "preparing" || workspacePreparation === undefined) return;
      if (!(yield* reservePreparation(input.commandId))) return;
      yield* scheduleRunPreparation(input, thread, run, workspacePreparation).pipe(
        Effect.onError(() => releasePreparation(input.commandId)),
      );
    }).pipe(Effect.exit);
    if (Exit.isFailure(scheduled)) {
      yield* failPreparedRun(
        input,
        input.threadId,
        input.runId,
        Cause.squash(scheduled.cause),
        false,
      );
    }
  });

  const retryPreparation: ThreadLaunchService["Service"]["retryPreparation"] = Effect.fn(
    "ThreadLaunchService.retryPreparation",
  )(function* (input) {
    const retry = yield* setupTracker.trackWorkspaceRetry(input.threadId);
    const { runs } = yield* threads
      .getThreadRecords(input.threadId, ["runs"], { runIds: [input.runId] })
      .pipe(
        Effect.mapError(
          (cause) =>
            new Orchestrator.OrchestratorProjectionError({ threadId: input.threadId, cause }),
        ),
      );
    // The interrupted preparation can still be removing its checkout.
    if (runs[0]?.status === "interrupted")
      yield* Effect.raceFirst(setupTracker.awaitWorkspaceRelease(input.threadId), retry.awaitStop);
    return yield* Effect.gen(function* () {
      const dispatched = yield* threads
        .dispatch({
          type: "prepared-run.retry",
          commandId: input.commandId,
          threadId: input.threadId,
          runId: input.runId,
        })
        .pipe(Effect.provideService(WorktreeSetupTracker.WorkspaceRetryStopped, retry.isStopped));
      yield* prepareRun(input);
      return dispatched;
    }).pipe(Effect.uninterruptible);
  }, Effect.scoped);

  const scheduleRunPreparation = Effect.fn("ThreadLaunchService.scheduleRunPreparation")(function* (
    input: ThreadLaunchPreparationInput,
    thread: OrchestrationV2ThreadProjection["thread"],
    run: OrchestrationV2ThreadProjection["runs"][number],
    workspacePreparation: ThreadLaunchWorkspaceStrategy,
  ) {
    const { messages } = yield* threads.getThreadRecords(input.threadId, ["messages"], {
      messageIds: [run.userMessageId],
    });
    const message = messages.find((candidate) => candidate.id === run.userMessageId);
    const reuse =
      workspacePreparation.type === "worktree" &&
      thread.worktreePath !== null &&
      thread.branch !== null
        ? {
            strategy: {
              type: "existing_worktree" as const,
              worktreePath: thread.worktreePath,
              branch: thread.branch,
            },
            reusedWorktree: { baseRef: workspacePreparation.baseRef },
          }
        : null;
    return yield* schedulePreparation(
      {
        commandId: input.commandId,
        createdBy: message?.createdBy ?? "system",
        projectId: thread.projectId ?? (yield* managedFolders.ensureScratchProject).projectId,
        ...(thread.workspaceRoot === null ? {} : { recordedWorkspaceRoot: thread.workspaceRoot }),
        workspaceStrategy: reuse?.strategy ?? workspacePreparation,
        ...(thread.linkOrigin === undefined ? {} : { linkOrigin: thread.linkOrigin }),
        ...askedByAgent(thread, message),
        ...(reuse === null ? {} : { reusedWorktree: reuse.reusedWorktree }),
        ...(message === undefined
          ? {}
          : {
              initialMessage: {
                text: message.text,
                ...(message.scheduledTaskId === undefined
                  ? {}
                  : { scheduledTaskId: message.scheduledTaskId }),
                attachments: message.attachments,
                ...(message.scheduledTaskId === undefined
                  ? {}
                  : { scheduledTaskId: message.scheduledTaskId }),
                ...(message.context ? { context: message.context } : {}),
                ...(run.outputSchema === undefined ? {} : { outputSchema: run.outputSchema }),
              },
            }),
      },
      input.threadId,
      run.id,
    );
  });

  const resolveClientWorkspaceStrategy: ThreadLaunchService["Service"]["resolveClientWorkspaceStrategy"] =
    Effect.fn("ThreadLaunchService.resolveClientWorkspaceStrategy")(function* (input) {
      const strategy = input.workspaceStrategy;
      if (strategy.type !== "worktree") return strategy;
      const { baseRef, plainProjectBaseRef, ...worktree } = strategy;
      // A repository-free conversation has no project to resolve a base in.
      if (input.projectId === null) {
        return { ...worktree, baseRef: baseRef ?? plainProjectBaseRef ?? "HEAD" };
      }
      const hasSelectedRepositories = (worktree.repositories?.length ?? 0) > 0;
      if (baseRef !== undefined && hasSelectedRepositories) return { ...worktree, baseRef };
      if (yield* isNonGitProject(input.projectId)) {
        if (!hasSelectedRepositories) {
          const taskPlan = yield* taskFolders
            .plan({ projectId: input.projectId })
            .pipe(Effect.orElseSucceed(() => undefined));
          if (taskPlan === null) return { type: "root" };
        }
        return { ...worktree, baseRef: baseRef ?? plainProjectBaseRef ?? "HEAD" };
      }
      if (baseRef !== undefined) return { ...worktree, baseRef };
      if (input.commandId !== undefined) {
        const receipt = yield* receipts
          .getByCommandId(
            input.reuseExistingThread ? initialMessageCommandId(input.commandId) : input.commandId,
          )
          .pipe(Effect.orElseSucceed(() => Option.none()));
        if (
          Option.isSome(receipt) &&
          receipt.value.status === "accepted" &&
          receipt.value.commandType ===
            (input.reuseExistingThread ? "message.dispatch" : "thread.create") &&
          (input.threadId === undefined || receipt.value.threadId === input.threadId)
        ) {
          return { ...worktree, baseRef: plainProjectBaseRef ?? "HEAD" };
        }
      }
      return yield* new ThreadLaunchBaseRefRequiredError();
    });

  const childWorktreeRepositories: ThreadLaunchService["Service"]["childWorktreeRepositories"] =
    Effect.fn("ThreadLaunchService.childWorktreeRepositories")(function* (input) {
      const parentFolder =
        input.parentWorktreePath === null
          ? null
          : yield* taskFolders.find(input.parentWorktreePath);
      if (parentFolder !== null) {
        const repositories = parentFolder.repositories.map((repository) => ({
          path: repository.repositoryPath,
        }));
        yield* TaskFolders.requireSomeRepository(
          yield* taskFolders.plan({ projectId: input.projectId, repositories }),
        );
        return repositories;
      }
      // delegate_task cannot name repositories, so the agent cannot choose them for its child.
      const plan = yield* taskFolders.plan({ projectId: input.projectId, uncapped: true });
      yield* TaskFolders.requireSomeRepository(plan);
      // Past the cap, the launch's own default selection would take none of them. A layout
      // command picks its own checkouts from an empty selection, so it keeps that.
      return plan !== null &&
        !plan.laysOutFolder &&
        plan.repositories.length > TASK_FOLDER_DEFAULT_REPOSITORIES_MAX
        ? plan.repositories.map((repository) => ({ path: repository.path }))
        : undefined;
    });

  return ThreadLaunchService.of({
    launch: Effect.fn("ThreadLaunchService.launch.locked")(function (input) {
      return input.projectId === null
        ? launch(input)
        : projectCommands.withLock(input.projectId, launch(input));
    }),
    checkWorktreeBase,
    isNonGitProject,
    prepareWorktreeForAttachment: Effect.fn("ThreadLaunchService.prepareWorktreeForAttachment")(
      function (input, threadId, attach) {
        return prepareInBackground(input, threadId, null, Effect.void, attach);
      },
    ),
    childWorktreeRepositories,
    resolveClientWorkspaceStrategy,
    retryPreparation,
    prepareRun,
  });
});

export const layer = Layer.effect(ThreadLaunchService, make).pipe(
  Layer.provide(projectCommandExecutorLayer),
);
