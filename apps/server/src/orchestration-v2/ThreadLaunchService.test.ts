import { ConversationLocationError } from "@seszat/contracts";
import { AutomaticWorkAdmission } from "../maintenance/AutomaticWorkAdmission.ts";
import {
  WorkspaceStorageReservationError,
  WorkspaceStorageReservations,
} from "../maintenance/WorkspaceStorageReservations.ts";
import * as ConversationLocationStore from "../conversationLocations/ConversationLocationStore.ts";
import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import * as WorkingLocationPreparation from "../workspace/WorkingLocationPreparation.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { SourceLocationRegistry } from "../sourceRecording/SourceLocationRegistry.ts";
import { sourceRecordingTestService } from "../testkit/SourceRecording.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as ServerConfig from "../config.ts";
import { createPendingAttachmentId, resolveAttachmentPath } from "../attachmentStore.ts";
import { projectStoredEventForWire, projectThreadProjectionForWire } from "./WireProjection.ts";
import * as ApplicationAgents from "./ApplicationAgents.ts";
import * as LocalGuidance from "./LocalGuidance.ts";
import { messageSender } from "../mcp/McpInvocationContext.ts";
import {
  applicationEventMessageId,
  eventTurnMessageId,
  readEventInput,
} from "./applicationEventTurn.ts";
import { buildBoundedThreadProjection } from "./threadHistoryPaging.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";
import { assert, it, vi } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  ChatAttachmentId,
  ComposerContextId,
  type ChatAttachment,
  CommandId,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  EventId,
  NodeId,
  ProviderSessionId,
  ProviderTurnId,
  RuntimeRequestId,
  TurnItemId,
  GitCommandError,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  OrchestrationV2ThreadProjectionJson,
  type OrchestrationV2Command,
  type OrchestrationV2TurnItem,
  ScheduledTaskId,
  type ServerProvider,
  ThreadId,
  TextGenerationError,
  VcsProcessExitError,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as TextGenerationOperations from "@seszat/provider-core/server/textGenerationOperations";

import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import { ModelRoutingService } from "./ModelRoutingService.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { ProviderSessionManagerV2 } from "./ProviderSessionManager.ts";
import * as RuntimeRequest from "./RuntimeRequestService.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as HostPeerSessions from "../peer/HostPeerSessions.ts";
import { layerEnvironmentAuth } from "../peer/PeerLinks.testkit.ts";
import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import {
  approveLayoutCommands,
  layerTaskFoldersWithGit,
  type TaskFoldersTestState,
} from "../workspace/TaskFolders.testkit.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as ThreadTitleRegeneration from "./ThreadTitleRegenerationService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";

const projectId = ProjectId.make("project:layerLaunch-test");
const otherProjectId = ProjectId.make("project:layerLaunch-other");
const encodeThreadProjection = Schema.encodeEffect(OrchestrationV2ThreadProjectionJson);
const dispatchIntakeCommand = (
  command: Parameters<typeof ThreadMessageIntake.dispatchCommand>[0],
) => ThreadMessageIntake.dispatchCommand(command, { managesProviders: true });
const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.1-codex",
} as const;
const project = {
  id: projectId,
  title: "Project",
  workspaceRoot: "/repo",
  repositoryIdentity: null,
  faviconPath: null,
  defaultModelSelection: modelSelection,
  defaultThreadEnvMode: null,
  scripts: [],
  trackedFolders: [],
  pinnedAt: null,
  archivedAt: null,
  createdAt: "2026-06-20T00:00:00.000Z",
  updatedAt: "2026-06-20T00:00:00.000Z",
  deletedAt: null,
} as const;

const otherProject = {
  ...project,
  id: otherProjectId,
  title: "Other",
  workspaceRoot: "/other-repo",
} as const;

const adapter = {
  instanceId: modelSelection.instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("provider execution is disabled in launch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

const claudeModelSelection = {
  instanceId: ProviderInstanceId.make("claudeAgent"),
  model: "claude-opus-5-5",
} as const;
const claudeAdapter = {
  instanceId: claudeModelSelection.instanceId,
  driver: ProviderDriverKind.make("claudeAgent"),
  getCapabilities: () => Effect.succeed(ClaudeProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("provider execution is disabled in launch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

interface HarnessOptions {
  readonly databaseLayer?: ProviderReplayHarness.ProviderReplayLayerOptions["databaseLayer"];
  readonly forgeMirror?: boolean;
  readonly fetchMirror?: GitVcsDriver.GitVcsDriver["Service"]["fetchRemoteTrackingBranch"];
  readonly resolveRemoteTrackingCommit?: GitWorkflow.GitWorkflowService["Service"]["resolveRemoteTrackingCommit"];
  readonly prepareSource?: SourceRecordingService["Service"]["prepare"];
  readonly closeTerminal?: TerminalManager.TerminalManager["Service"]["close"];
  readonly adapters?: ReadonlyArray<ProviderAdapter.ProviderAdapter["Service"]>;
  readonly managedFolders?: Layer.Layer<ManagedProjectFolders.ManagedProjectFolders>;
  /** Defaults to a project that tracks no repository, so worktrees are single checkouts. */
  readonly taskFolders?: Layer.Layer<TaskFolders.TaskFolders>;
  readonly createWorktree?: GitWorkflow.GitWorkflowService["Service"]["createWorktree"];
  readonly fetchWorktreeBaseCommit?: GitWorkflow.GitWorkflowService["Service"]["fetchWorktreeBaseCommit"];
  readonly vcs?: Partial<GitVcsDriver.GitVcsDriver["Service"]>;
  readonly remoteExists?: GitWorkflow.GitWorkflowService["Service"]["remoteExists"];
  readonly hasCommit?: GitWorkflow.GitWorkflowService["Service"]["hasCommit"];
  readonly renameBranch?: GitWorkflow.GitWorkflowService["Service"]["renameBranch"];
  readonly runSetup?: ProjectSetupScriptRunner.ProjectSetupScriptRunner["Service"]["runForThread"];
  readonly reserveStorage?: WorkspaceStorageReservations["Service"]["reserve"];
  readonly generateTitle?: TextGeneration.TextGeneration["Service"]["generateThreadTitle"];
  readonly generateBranchName?: TextGeneration.TextGeneration["Service"]["generateBranchName"];
  readonly serverSettings?: Parameters<typeof ServerSettings.layerTest>[0];
  readonly getLaunchSettings?: ServerSettings.ServerSettingsService["Service"]["getSettings"];
  readonly providers?: ReadonlyArray<ServerProvider>;
  readonly git?: Partial<GitWorkflow.GitWorkflowService["Service"]>;
  readonly dispatch?: (
    command: Parameters<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>[0],
    dispatch: ThreadManagement.ThreadManagementService["Service"]["dispatch"],
  ) => ReturnType<ThreadManagement.ThreadManagementService["Service"]["dispatch"]>;
  readonly isGitRepository?: CheckpointStore.CheckpointStore["Service"]["isGitRepository"];
}

function makeHarness(options: HarnessOptions = {}) {
  const worktreeRequested = Deferred.makeUnsafe<void>();
  const branchNameRequested = Deferred.makeUnsafe<void>();
  const layerDatabase = options.databaseLayer ?? SqlitePersistence.layerMemory;
  const layerRegistry = ProviderAdapterRegistry.layerFromAdapters(options.adapters ?? [adapter]);
  const managedFolders =
    options.managedFolders ??
    Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
      scratchRoot: Effect.succeedNone,
      isScratchProject: () => Effect.succeed(false),
      namedProjectsRoot: "/projects",
      folderForThread: () => Effect.succeedNone,
    });
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "thread-layerLaunch" },
    layerRegistry,
    { databaseLayer: layerDatabase, runEffectWorker: false, managedFolders },
  ).pipe(Layer.provide(Layer.mock(ConversationLocationService)({})));
  const layerServerSettings = ServerSettings.layerTest(options.serverSettings);
  const layerReceipts = CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase));
  const modelChecks: Array<number | undefined> = [];
  const routing = Layer.mock(ModelRoutingService)({
    checkThreadModel: ({ pin, context }) => {
      modelChecks.push(context.budgetCheckAt);
      return Effect.succeed(pin);
    },
    independent: ({ pin }) =>
      Effect.succeed({ selection: pin ?? modelSelection, reason: "Synthetic provider" }),
  });
  const layerThreadManagement = ThreadManagement.layer.pipe(
    Layer.provide(routing),
    Layer.provide(layerOrchestrator),
    Layer.provide(layerServerSettings),
    Layer.provide(layerReceipts),
  );
  const outbox = EffectOutbox.layer.pipe(Layer.provide(layerDatabase));
  const projectedThreads = ProjectionStore.layer.pipe(
    Layer.provide(layerDatabase),
    Layer.provide(NodeCrypto.layerDigest),
  );
  const createWorktree = vi.fn(
    options.createWorktree ??
      ((input) =>
        Effect.succeed({
          worktree: { path: "/repo-worktrees/feature", refName: input.newRefName, headSha: "abc" },
        } as never)),
  );
  const renameBranch = vi.fn(
    options.renameBranch ?? ((input) => Effect.succeed({ branch: input.newBranch })),
  );
  const removeWorktree = vi.fn(
    (_input: Parameters<GitWorkflow.GitWorkflowService["Service"]["removeWorktree"]>[0]) =>
      Effect.void,
  );
  const deleteLocalBranch = vi.fn(
    (_input: Parameters<GitWorkflow.GitWorkflowService["Service"]["deleteLocalBranch"]>[0]) =>
      Effect.void,
  );
  const runSetup = vi.fn(
    options.runSetup ?? (() => Effect.succeed({ status: "no-script" as const })),
  );
  const closeTerminal = vi.fn(options.closeTerminal ?? (() => Effect.void));
  const generateBranchName = vi.fn(
    options.generateBranchName ?? (() => Effect.succeed({ branch: "generated-branch" })),
  );
  const generateThreadTitle = vi.fn(
    options.generateTitle ?? (() => Effect.succeed({ title: "Generated title" })),
  );
  const layerStorageReservations = Layer.mock(WorkspaceStorageReservations)({
    reserve: options.reserveStorage ?? (() => Effect.void),
  });
  const layerExternalServices = Layer.mergeAll(
    layerStorageReservations,
    Layer.mock(SourceLocationRegistry)({
      isForgeMirror: () => Effect.succeed(options.forgeMirror ?? false),
    }),
    Layer.mock(GitVcsDriver.GitVcsDriver)({
      execute: (input) =>
        Effect.gen(function* () {
          const exists =
            input.args[0] === "show-ref"
              ? yield* (
                  options.hasCommit?.({ cwd: input.cwd, refName: input.args.at(-1)! }) ??
                  Effect.succeed(false)
                )
              : true;
          return {
            stdout: input.args[0] === "remote" ? "upstream\nreview\n" : "",
            stderr: "",
            exitCode: ChildProcessSpawner.ExitCode(exists ? 0 : 1),
            stdoutTruncated: false,
            stderrTruncated: false,
          };
        }),
      resolvePrimaryRemoteName: () => Effect.succeed("upstream"),
      resolveDefaultBranchName: () => Effect.succeed("release"),
      createWorktree: (input, options) =>
        Deferred.succeed(worktreeRequested, undefined).pipe(
          Effect.andThen(createWorktree(input, options)),
        ),
      resolveRemoteTrackingCommit:
        options.resolveRemoteTrackingCommit ??
        ((input) => Effect.succeed({ commitSha: "remote-main-sha", remoteRefName: input.refName })),
      fetchRemoteTrackingBranch: options.fetchMirror ?? (() => Effect.void),
      ...options.vcs,
    }),
    Layer.succeed(SourceRecordingService, {
      ...sourceRecordingTestService,
      prepare: options.prepareSource ?? sourceRecordingTestService.prepare,
    }),
    ServerConfig.layerTest(process.cwd(), { prefix: "seszat-thread-layerLaunch-" }).pipe(
      Layer.provideMerge(NodeServices.layer),
    ),
    WorktreeSetupTracker.layer,
    Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({ get: () => Effect.succeed(null) }),
    Layer.mock(TerminalManager.TerminalManager)({ close: closeTerminal }),
    Layer.mock(CheckpointStore.CheckpointStore)({
      isGitRepository: options.isGitRepository ?? (() => Effect.succeed(true)),
    }),
    Layer.succeed(ProjectService.ProjectService, {
      create: () => Effect.die("unused"),
      finishClone: () => Effect.die("unused"),
      bootstrap: () => Effect.die("unused"),
      update: () => Effect.die("unused"),
      delete: () => Effect.die("unused"),
      listPage: () => Effect.die("unused"),
      getById: (id) =>
        Effect.succeed(
          id === projectId
            ? Option.some(project)
            : id === otherProjectId
              ? Option.some(otherProject)
              : Option.none(),
        ),
      getByWorkspaceRoot: () => Effect.succeedSome(project),
      workspaceScanDirectory: () => Effect.die("unused"),
      snapshot: Effect.die("unused"),
      getShell: () => Effect.die("unused"),
      listShells: () => Effect.die("unused"),
      topologyRevision: Effect.succeed(0),
    }),
    Layer.mock(GitWorkflow.GitWorkflowService)({
      repositoryRoot: () => Effect.succeed(project.workspaceRoot),
      createWorktree,
      renameBranch,
      fetchWorktreeBaseCommit:
        options.fetchWorktreeBaseCommit ?? (() => Effect.succeed(fetchedOriginBase)),
      hasCommit: options.hasCommit ?? (() => Effect.succeed(false)),
      currentBranch: () => Effect.succeed(null),
      resolveWorktreeBaseRemote: () => Effect.succeed({ remoteName: "origin", branchName: "main" }),
      resolvePrimaryRemoteName: () => Effect.succeed("origin"),
      resolveDefaultBranchName: () => Effect.succeed("main"),
      remoteExists: options.remoteExists ?? (() => Effect.succeed(true)),
      remoteBranchExists: () => Effect.succeed(true),
      listLocalBranchNames: () => Effect.succeed([]),
      removeWorktree,
      deleteLocalBranch,
      ...options.git,
    }),
    Layer.succeed(ProjectSetupScriptRunner.ProjectSetupScriptRunner, {
      runForThread: runSetup,
    }),
    Layer.mock(TextGeneration.TextGeneration)({
      generateThreadTitle,
      generateBranchName: (input) =>
        Deferred.succeed(branchNameRequested, undefined).pipe(
          Effect.andThen(generateBranchName(input)),
        ),
    }),
    layerServerSettings,
    ProviderRegistryMock.layer(options.providers),
    routing,
    managedFolders,
    options.taskFolders ??
      Layer.mock(TaskFolders.TaskFolders)({ plan: () => Effect.succeed(null) }),
  );
  const preparation = WorkingLocationPreparation.layer.pipe(
    Layer.provide(
      Layer.effect(
        FileSystem.FileSystem,
        Effect.map(FileSystem.FileSystem, (fs) => ({
          ...fs,
          realPath: (target: string) =>
            target.startsWith("/repo") || target.startsWith("/other-repo")
              ? Effect.succeed(target)
              : fs.realPath(target),
        })),
      ).pipe(Layer.provide(NodeServices.layer)),
    ),
    Layer.provide(layerExternalServices),
  );
  const interceptDispatch = options.dispatch;
  const layerLaunchThreads =
    interceptDispatch === undefined
      ? layerThreadManagement
      : Layer.effect(
          ThreadManagement.ThreadManagementService,
          Effect.gen(function* () {
            const threads = yield* ThreadManagement.ThreadManagementService;
            return ThreadManagement.ThreadManagementService.of({
              ...threads,
              dispatch: (command) => interceptDispatch(command, threads.dispatch),
            });
          }),
        ).pipe(Layer.provide(layerThreadManagement));
  const layerLaunch = ThreadLaunch.layer.pipe(
    Layer.provide(Layer.succeed(AutomaticWorkAdmission, { blockedReason: Effect.succeed(null) })),
    Layer.provide(preparation),
    Layer.provide(
      Layer.mergeAll(
        layerOrchestrator,
        layerExternalServices,
        layerLaunchThreads,
        layerReceipts,
        ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer), Layer.provide(layerDatabase)),
        NodeServices.layer,
        IdAllocator.layer,
        options.getLaunchSettings === undefined
          ? Layer.empty
          : Layer.mock(ServerSettings.ServerSettingsService)({
              getSettings: options.getLaunchSettings,
            }),
      ),
    ),
  );
  const layerProjectedProjects = Layer.mock(ProjectStore.ProjectStoreV2)({
    get: (requestedProjectId) =>
      Effect.succeed(
        requestedProjectId === projectId
          ? Option.some({
              projectId,
              title: project.title,
              workspaceRoot: project.workspaceRoot,
              defaultModelSelection: project.defaultModelSelection,
              defaultThreadEnvMode: null,
              hasCustomTitle: false,
              autoPull: false,
              faviconPath: null,
              projectIcon: null,
              managedForge: null,
              scripts: project.scripts,
              trackedFolders: [],
              pinnedAt: null,
              archivedAt: null,
              createdAt: project.createdAt,
              updatedAt: project.updatedAt,
              deletedAt: project.deletedAt,
            })
          : Option.none(),
      ),
  });
  const layerTitleRegeneration = Layer.fresh(ThreadTitleRegeneration.layer).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerThreadManagement,
        layerProjectedProjects,
        layerExternalServices,
        NodeServices.layer,
      ),
    ),
  );
  return {
    layer: Layer.mergeAll(
      layerLaunch,
      layerOrchestrator,
      layerRegistry,
      layerThreadManagement,
      layerTitleRegeneration,
      outbox,
      projectedThreads,
      layerDatabase,
      layerExternalServices,
    ).pipe(Layer.provide(NodeCrypto.layer)),
    modelChecks,
    worktreeRequested,
    branchNameRequested,
    createWorktree,
    removeWorktree,
    deleteLocalBranch,
    renameBranch,
    generateBranchName,
    generateThreadTitle,
    runSetup,
    closeTerminal,
  };
}

function launchInput(input: {
  readonly command: string;
  readonly thread: string;
  readonly message?: string;
  readonly workspace?: ThreadLaunch.ThreadLaunchWorkspaceStrategy;
}) {
  return {
    commandId: CommandId.make(input.command),
    threadId: ThreadId.make(input.thread),
    projectId,
    title: "New thread",
    modelSelection,
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
    workspaceStrategy: input.workspace ?? { type: "root" as const },
    ...(input.message === undefined
      ? {}
      : {
          initialMessage: {
            messageId: MessageId.make(`${input.message}:id`),
            text: input.message,
            attachments: [],
          },
        }),
    createdBy: "user" as const,
    creationSource: "web" as const,
  };
}

const forkSideChat = (
  threads: ThreadManagement.ThreadManagementService["Service"],
  sourceThreadId: ThreadId,
  suffix: string,
) => {
  const targetThreadId = ThreadId.make(`thread:side-chat:${suffix}`);
  return threads
    .dispatch({
      type: "thread.fork",
      commandId: CommandId.make(`fork:side-chat:${suffix}`),
      sourceThreadId,
      targetThreadId,
      sourcePoint: { type: "latest_stable" },
      sideChat: true,
      createdBy: "user",
      creationSource: "web",
    })
    .pipe(Effect.as(targetThreadId));
};

it.effect.each(
  (["new", "existing"] as const).flatMap((target) =>
    (["user", "agent"] as const).map((createdBy) => ({ target, createdBy })),
  ),
)(
  "attributes $createdBy-configured automations in $target threads without changing their prompt",
  ({ target, createdBy }) => {
    const harness = makeHarness();
    const layerScheduledTasks = ScheduledTasks.layer.pipe(
      Layer.provide(Layer.succeed(AutomaticWorkAdmission, { blockedReason: Effect.succeed(null) })),
      Layer.provide(
        Layer.mergeAll(
          harness.layer,
          NodeCrypto.layer,
          Scheduler.layer,
          Layer.mock(SecretRequests.SecretRequests)({}),
          ManagedPolicy.layerTest(),
          Layer.mock(RemoteDelegation.RemoteDelegation)({}),
        ),
      ),
    );
    return Effect.gen(function* () {
      const tasks = yield* ScheduledTasks.ScheduledTaskService;
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const existing =
        target === "existing"
          ? yield* launches.launch(
              launchInput({ command: "command:existing", thread: "thread:existing" }),
            )
          : null;
      const { task } = yield* tasks.upsert({
        id: ScheduledTaskId.make("scheduled-task:attribution"),
        background: true,
        title: "Daily audit",
        prompt: "Audit performance and crashes.",
        enabled: false,
        schedule: { type: "interval", everyMs: 60_000 },
        projectId,
        threadId: existing?.threadId ?? null,
        workspaceStrategy: { type: "root" },
        modelSelection:
          createdBy === "user" ? { ...modelSelection, complexity: "standard" } : modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        createdBy,
        creationSource: createdBy === "agent" ? "mcp" : "web",
      });
      const result = yield* tasks.runNow({ id: task.id });
      assert.equal(result.task.lastRunStatus, "succeeded");
      if (target === "new" && createdBy === "agent") {
        // A saved model can be absent from the automatic tier. Check it directly with limits.
        assert.isNumber(harness.modelChecks[0]);
      } else {
        assert.isEmpty(harness.modelChecks);
      }
      const projectThreads = yield* threads.listScopedThreads({
        scope: { person: null, purpose: "control" },
        includeSubagents: false,
      });
      const thread =
        projectThreads.find((candidate) => candidate.id === existing?.threadId) ??
        projectThreads[0];
      assert.isDefined(thread);
      assert.equal(result.threadId, thread!.id);
      // An existing open conversation belongs to the person even before its first message.
      assert.equal((yield* threads.getThreadShell(thread!.id))?.background === true, target === "new");
      if (target === "new") assert.equal((yield* tasks.list()).tasks[0]?.lastRunThreadId, thread!.id);
      const projection = yield* threads.getThreadProjection(thread!.id);
      const wire = yield* encodeThreadProjection(projection);
      assert.deepEqual(projection.thread.modelSelection, modelSelection);
      assert.equal(wire.messages[0]?.text, task.prompt);
      assert.equal(wire.messages[0]?.scheduledTaskId, task.id);
      assert.equal(wire.messages[0]?.createdBy, createdBy);
      const turnItem = wire.turnItems.find(
        (item): item is Extract<typeof item, { type: "user_message" }> =>
          item.type === "user_message",
      );
      assert.equal(turnItem?.text, task.prompt);
      assert.equal(turnItem?.scheduledTaskId, task.id);
    }).pipe(Effect.provide(Layer.mergeAll(harness.layer, layerScheduledTasks)));
  },
);

// A reconnect used to reject bind after launch and drop runless events from bounded history.
it.effect(
  "keeps a launched application binding and a single notification across reconnects",
  () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const applicationAgent = { agentId: "example", sessionId: "installation" };
      const { threadId } = yield* launches.launch({
        ...launchInput({ command: "create", thread: "app-thread" }),
        applicationAgent,
      });
      const bind = { type: "thread.metadata.update", threadId, applicationAgent } as const;
      yield* threads.dispatch({ ...bind, commandId: CommandId.make("bind") });
      const applicationNotification = { agentId: "example", eventId: "ready", text: "Ready" };
      for (const id of ["notify", "retry"]) {
        yield* threads.dispatch({
          ...bind,
          commandId: CommandId.make(id),
          applicationNotification,
        });
      }
      const snapshot = yield* threads.getThreadSnapshotWindow(threadId, {
        rowLimit: 10,
        pruneOffWindowMessages: true,
      });
      const { projection } = buildBoundedThreadProjection({
        ...snapshot,
        pruneOffWindowMessages: true,
      });
      assert.deepEqual(projection.thread.applicationAgent, applicationAgent);
      assert.lengthOf(projection.runs, 0);
      assert.lengthOf(projection.messages, 1);
      assert.equal(projection.messages[0]?.role, "system");
      assert.equal(projection.messages[0]?.applicationEvent?.eventId, "ready");
    }).pipe(Effect.provide(harness.layer));
  },
);

// An event's text was stored as a hidden user message, which item reads, queue tools, search,
// titles, replays, handoffs and exports could each return. Then it was stored before dispatch, and
// an attempt that failed after its retry was accepted deleted the accepted run's text.
it.effect("keeps an event's text out of every record but its private input", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const applications = yield* ApplicationAgents.ApplicationAgents;
    const sql = yield* SqlClient.SqlClient;
    const { threadId } = yield* launches.launch(
      launchInput({ command: "create", thread: "app-thread" }),
    );
    // The first attempt at the event fails only after its retry was accepted.
    const held = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    let attempts = 0;
    const dispatch: typeof threads.dispatch = (command) =>
      command.type === "message.dispatch" && command.applicationEvent !== undefined && !attempts++
        ? Deferred.succeed(held, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
            Effect.andThen(
              Effect.fail(
                new Orchestrator.OrchestratorDispatchError({
                  commandId: command.commandId,
                  commandType: command.type,
                  cause: "The connection dropped.",
                }),
              ),
            ),
          )
        : threads.dispatch(command);
    const connection = applications.connection("session", null, dispatch);
    yield* connection
      .register({ agentId: "example", instructions: "Help the person.", tools: [] })
      .pipe(Stream.runDrain, Effect.forkScoped);
    while (connection.binding("example") === undefined) yield* Effect.yieldNow;
    yield* connection.command({ type: "bind", agentId: "example", threadId });
    const text = "Private event text 7f3a";
    const event = { type: "event", agentId: "example", threadId, eventId: "idea-1", kind: "idea" };
    const first = yield* connection
      .command({ ...event, type: "event", text })
      .pipe(Effect.flip, Effect.forkScoped);
    yield* Deferred.await(held);
    yield* connection.command({ ...event, type: "event", text, freshContext: true });
    yield* Deferred.succeed(release, undefined);
    assert.include((yield* Fiber.join(first)).message, "connection dropped");
    const messageId = eventTurnMessageId({ threadId, agentId: "example", eventId: "idea-1" });
    assert.equal(yield* readEventInput(sql, threadId, messageId), text);
    yield* connection.command({ ...event, type: "event", text });
    const conflict = yield* connection
      .command({ ...event, type: "event", text: "Other text" })
      .pipe(Effect.flip);
    assert.include(conflict.message, "different text");

    const projection = yield* threads.getThreadProjection(threadId);
    assert.deepEqual(
      projection.runs.map((run) => run.applicationEvent),
      [{ agentId: "example", eventId: "idea-1", kind: "idea" }],
    );
    assert.isTrue(projection.runs[0]!.freshContext);
    assert.lengthOf(projection.messages, 0);
    assert.lengthOf(projection.turnItems, 0);
    // The turn's start finds the text under the run's own ID.
    assert.equal(yield* readEventInput(sql, threadId, projection.runs[0]!.userMessageId), text);
    const holders: Array<string> = [];
    const tables = yield* sql<{ readonly name: string }>`
      SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`;
    for (const { name } of tables) {
      const columns = yield* sql<{ readonly name: string }>`
        SELECT name FROM pragma_table_info(${name})`;
      for (const column of columns) {
        const found = yield* sql`SELECT 1 FROM ${sql(name)}
          WHERE CAST(${sql(column.name)} AS TEXT) LIKE ${`%${text}%`} LIMIT 1`;
        if (found.length > 0) holders.push(name);
      }
    }
    assert.deepEqual(holders, ["application_event_inputs"]);
  }).pipe(
    Effect.scoped,
    Effect.provide(ApplicationAgents.layer.pipe(Layer.provideMerge(harness.layer))),
  );
});

// Ordinary commands could rewrite a queued event, overwrite or claim its speech, continue it as a
// person turn or steer into it, and its speech was missing from transcripts and timelines. A turn
// that had not spoken still moved the thread's activity time and showed its errors, and then hid
// the activity of an unrelated notification sent while it ran.
it.effect("lets only the application start an event turn and speak for it", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const sink = yield* EventSink.EventSinkV2;
    const applicationAgent = { agentId: "example", sessionId: "installation" };
    const { threadId } = yield* launches.launch({
      ...launchInput({ command: "create", thread: "app-thread" }),
      applicationAgent,
    });
    const refused = (effect: Effect.Effect<unknown, { readonly _tag: string }>) =>
      effect.pipe(
        Effect.flip,
        Effect.map((error) => ("cause" in error ? String(error.cause) : error._tag)),
      );
    const send = (id: string, fields: Partial<Record<string, unknown>> = {}) =>
      threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(id),
        threadId,
        messageId: MessageId.make(`message:${id}`),
        text: "Hello",
        attachments: [],
        createdBy: "user",
        creationSource: "web",
        deliveryIntent: "auto",
        dispatchMode: { type: "start_immediately" },
        ...fields,
      } as Extract<OrchestrationV2Command, { type: "message.dispatch" }>);
    const startEvent = (eventId: string) =>
      threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`event:${eventId}`),
        threadId,
        applicationAgent,
        applicationEvent: { agentId: "example", eventId, kind: "idea", text: "An idea" },
        messageId: eventTurnMessageId({ threadId, agentId: "example", eventId }),
        text: "",
        attachments: [],
        createdBy: "system",
        creationSource: "sdk",
        dispatchMode: { type: "queue_after_active" },
      });
    const say = (id: string, text = "Hi") =>
      threads.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make(id),
        threadId,
        applicationAgent,
        applicationNotification: { agentId: "example", eventId: "a", text, say: true },
      });
    const ids = { threadId, agentId: "example", eventId: "a" };
    for (const messageId of [eventTurnMessageId(ids), applicationEventMessageId(ids)]) {
      assert.include(yield* refused(send(`claim:${messageId}`, { messageId })), "reserved");
    }

    yield* startEvent("a");
    yield* startEvent("b");
    yield* send("person");
    const queued = yield* threads.getThreadProjection(threadId);
    const [eventA, eventB, person] = queued.runs;
    assert.deepEqual(
      queued.runs.map((run) => [run.applicationEvent?.eventId, run.status]),
      [
        ["a", "starting"],
        ["b", "queued"],
        [undefined, "queued"],
      ],
    );
    const edit = threads.dispatch({
      type: "queued-run.edit",
      commandId: CommandId.make("edit"),
      threadId,
      runId: eventB!.id,
      text: "Rewritten",
    });
    assert.include(yield* refused(edit), "cannot be edited");
    const promote = threads.dispatch({
      type: "queued-message.promote-to-steer",
      commandId: CommandId.make("promote"),
      threadId,
      queuedRunId: person!.id,
      targetRunId: eventA!.id,
    });
    assert.include(yield* refused(promote), "separate turns");
    const resume = send("resume", { manualContinuationOfRunId: eventA!.id });
    assert.include(yield* refused(resume), "cannot be continued");

    assert.include(yield* refused(say("say:early")), "no running event turn");
    const setStatus = (status: "running" | "completed") =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        yield* sink.write({
          events: [
            {
              id: EventId.make(`event:event-turn:${status}`),
              type: "run.updated",
              threadId,
              runId: eventA!.id,
              providerInstanceId: eventA!.providerInstanceId,
              occurredAt: now,
              payload: { ...eventA!, status, startedAt: now },
            },
          ],
        });
      });
    const quiet = (yield* threads.getThreadProjection(threadId)).thread.updatedAt;
    yield* TestClock.adjust("1 minute");
    yield* setStatus("running");
    const now = yield* DateTime.now;
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:event-turn:error"),
          type: "turn-item.updated",
          threadId,
          runId: eventA!.id,
          providerInstanceId: eventA!.providerInstanceId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("turn-item:event-turn:error"),
            threadId,
            runId: eventA!.id,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "completed",
            title: "Provider unavailable",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "error",
            failure: {
              class: "provider_error",
              message: "The provider stopped.",
              code: null,
              retryable: null,
            },
          },
        },
      ],
    });
    assert.deepEqual((yield* threads.getThreadProjection(threadId)).thread.updatedAt, quiet);
    const advancedSince = (since: DateTime.Utc) =>
      Effect.map(threads.getThreadProjection(threadId), ({ thread }) =>
        DateTime.isGreaterThan(thread.updatedAt, since),
      );
    // An independent notification during the silent turn moves the thread like any other.
    yield* TestClock.adjust("1 minute");
    yield* threads.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("notify"),
      threadId,
      applicationAgent,
      applicationNotification: { agentId: "example", eventId: "reminder", text: "Due now" },
    });
    assert.isTrue(yield* advancedSince(quiet));
    const notified = (yield* threads.getThreadProjection(threadId)).thread.updatedAt;
    yield* TestClock.adjust("1 minute");
    yield* say("say");
    assert.isTrue(yield* advancedSince(notified));
    yield* say("say:retry");
    yield* setStatus("completed");
    yield* say("say:late-retry");
    assert.include(yield* refused(say("say:other", "Bye")), "different content");
    // Of the event's run, the person sees only its speech, in timeline pages and the snapshot.
    const shown = (items: ReadonlyArray<{ readonly item: OrchestrationV2TurnItem }>) =>
      items.flatMap(({ item }) => (item.runId === eventA!.id ? [item.type] : []));
    assert.deepEqual(
      shown((yield* threads.getTimelinePage(threadId, { limit: 50, view: "activity" })).items),
      ["assistant_message"],
    );
    const spoken = yield* threads.getThreadProjection(threadId);
    assert.sameDeepMembers(
      spoken.messages.flatMap(({ role, createdBy, runId, text }) =>
        role === "user" ? [] : [{ role, createdBy, runId, text }],
      ),
      [
        { role: "system", createdBy: "system", runId: null, text: "Due now" },
        { role: "assistant", createdBy: "agent", runId: eventA!.id, text: "Hi" },
      ],
    );
    assert.deepEqual(
      spoken.turnItems.flatMap((item) =>
        item.type === "assistant_message" ? [[item.runId, item.status, item.text]] : [],
      ),
      [[eventA!.id, "completed", "Hi"]],
    );
    assert.deepEqual(shown(spoken.visibleTurnItems), ["assistant_message"]);
  }).pipe(Effect.provide(harness.layer));
});

// Catches a revoked link resuming queued work, losing its history or interrupting an unrelated or adopted thread.
it.effect("revokes only the work that still belongs to the link session", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const auth = yield* EnvironmentAuth;
    const { sessionId } = yield* HostPeerSessions.issue("Laptop");
    const origin = { sessionId, label: "Laptop", access: "auto" } as const;
    const linked = (thread: string, id: string = sessionId) =>
      launches.launch({
        ...launchInput({ command: `launch:${thread}`, thread, message: `Start ${thread}` }),
        runtimeMode: "auto",
        createdBy: "agent",
        creationSource: "mcp",
        linkOrigin: { ...origin, sessionId: id },
      });
    const target = yield* linked("thread:linked");
    const derived = yield* forkSideChat(threads, target.threadId, "linked");
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("derived"),
      threadId: derived,
      messageId: MessageId.make("derived"),
      text: "Derived",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    const other = yield* linked("thread:other", "other-session");
    const adopted = yield* linked("thread:import:adopted");
    yield* threads.dispatch({
      type: "thread.link-origin.adopt",
      commandId: CommandId.make("adopt"),
      threadId: adopted.threadId,
    });
    const owner = yield* launches.launch(
      launchInput({ command: "launch:owner", thread: "thread:owner", message: "Owner" }),
    );
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("queue"),
      threadId: target.threadId,
      messageId: MessageId.make("follow-up"),
      text: "Later",
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "mcp",
    });
    // Launch acknowledges the message before its workspace is ready. Revoke
    // the link with the same set of running and queued turns on every host.
    for (const { threadId } of [other, adopted, owner]) yield* preparationSettled(threadId);
    const before = yield* preparationSettled(target.threadId);
    assert.deepEqual(
      before.runs.map((run) => run.status),
      ["starting", "queued"],
    );
    const sink = yield* EventSink.EventSinkV2;
    yield* sink.write({
      commandId: CommandId.make("arm-recovery"),
      events: [
        {
          id: EventId.make("event:arm-recovery"),
          type: "thread.metadata-updated",
          threadId: target.threadId,
          occurredAt: yield* DateTime.now,
          payload: {
            ...before.thread,
            limitRecovery: {
              runId: before.runs[0]!.id,
              resetAt: "2030-01-01T00:00:00.000Z",
              autoResume: true,
            },
          },
        },
      ],
    });
    yield* HostPeerSessions.revoke(sessionId);
    yield* HostPeerSessions.revoke(sessionId);
    assert.isEmpty(yield* auth.listSessions());
    const after = yield* threads.getThreadProjection(target.threadId);
    assert.deepEqual(
      after.runs.map((run) => run.status),
      ["interrupted", "cancelled"],
    );
    assert.isFalse(after.thread.limitRecovery?.autoResume);
    assert.equal((yield* threads.getThreadProjection(derived)).runs[0]?.status, "interrupted");
    assert.equal(after.messages[0]?.text, before.messages[0]?.text);
    for (const { threadId } of [other, adopted, owner]) {
      assert.equal((yield* threads.getThreadProjection(threadId)).runs[0]?.status, "starting");
    }
  }).pipe(Effect.provide(Layer.merge(harness.layer, layerEnvironmentAuth("peer-revocation-"))));
});

it.effect("leaves delegated tasks and workflow agent steps out of the top-level list", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    yield* launches.launch(
      launchInput({ command: "command:top-level", thread: "thread:top-level" }),
    );
    const delegated = yield* launches.launch({
      ...launchInput({ command: "command:delegated", thread: "thread:delegated" }),
      createdBy: "agent",
      creationSource: "mcp",
      linkOrigin: { sessionId: "mcp-session:linked", label: "Linked laptop" },
      delegatedFrom: {
        environmentId: EnvironmentId.make("environment:linked"),
        threadId: ThreadId.make("thread:remote-parent"),
        title: "Remote parent",
      },
    });
    const workflowStep = yield* launches.launch({
      ...launchInput({ command: "command:workflow-step", thread: "thread:workflow-step" }),
      createdBy: "system",
      creationSource: "server",
      workflowRun: {
        environmentId: EnvironmentId.make("environment:local"),
        runId: "run:1",
        workflow: "review",
        step: "agent",
      },
    });
    const listed = yield* threads.listScopedThreads({
      scope: { person: null, purpose: "read" },
      projectId,
      includeSubagents: false,
    });
    assert.deepEqual(
      listed.map((thread) => thread.id),
      [ThreadId.make("thread:top-level")],
    );
    const all = yield* threads.listScopedThreads({
      scope: { person: null, purpose: "read" },
      projectId,
      includeSubagents: true,
    });
    assert.includeMembers(
      all.map((thread) => thread.id),
      [delegated.threadId, workflowStep.threadId],
    );
  }).pipe(Effect.provide(harness.layer));
});

it.effect("runs a thread-bound automation on the provider the thread uses now", () => {
  const harness = makeHarness({ adapters: [adapter, claudeAdapter] });
  const layerScheduledTasks = ScheduledTasks.layer.pipe(
    Layer.provide(Layer.succeed(AutomaticWorkAdmission, { blockedReason: Effect.succeed(null) })),
    Layer.provide(
      Layer.mergeAll(
        harness.layer,
        NodeCrypto.layer,
        Scheduler.layer,
        Layer.mock(SecretRequests.SecretRequests)({}),
        ManagedPolicy.layerTest(),
      ),
    ),
  );
  return Effect.gen(function* () {
    const tasks = yield* ScheduledTasks.ScheduledTaskService;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({ command: "command:switched", thread: "thread:switched" }),
    );
    const { task } = yield* tasks.upsert({
      id: ScheduledTaskId.make("scheduled-task:switched"),
      title: "Hourly check",
      prompt: "Check on the delegated workers.",
      enabled: false,
      schedule: { type: "interval", everyMs: 3_600_000 },
      projectId,
      threadId: launched.threadId,
      workspaceStrategy: { type: "root" },
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      createdBy: "agent",
      creationSource: "mcp",
    });
    yield* threads.dispatch({
      type: "thread.model-selection.set",
      commandId: CommandId.make("command:switch-selection"),
      threadId: launched.threadId,
      modelSelection: claudeModelSelection,
    });

    const result = yield* tasks.runNow({ id: task.id });
    assert.equal(result.task.lastRunStatus, "succeeded");
    const projection = yield* threads.getThreadProjection(launched.threadId);
    const message = projection.messages.find((item) => item.scheduledTaskId === task.id);
    const run = projection.runs.find((item) => item.id === message?.runId);
    assert.deepStrictEqual(run?.modelSelection, claudeModelSelection);
    assert.deepStrictEqual(projection.thread.modelSelection, claudeModelSelection);
  }).pipe(Effect.provide(Layer.mergeAll(harness.layer, layerScheduledTasks)));
});

it.effect.each(["question", "message", "unsettle", "ordinary"] as const)(
  "a background schedule stays open for a week and surfaces until closed (%s)",
  (trigger) => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const sink = yield* EventSink.EventSinkV2;
      const scheduledTaskId = ScheduledTaskId.make("scheduled-task:quiet");
      const { threadId } = yield* launches.launch({
        ...launchInput({ command: "start", thread: "thread:quiet" }),
        background: true,
        initialMessage: { text: "Audit", attachments: [], scheduledTaskId },
      });
      let step = 0;
      const commandId = () => CommandId.make(`command:quiet:${++step}`);
      const send = (kind: "background" | "ordinary" | "message" | "agent") =>
        threads.sendToThread({
          scope: { person: null, purpose: "control" },
          threadId,
          commandId: commandId(),
          messageId: MessageId.make(`message:quiet:${step}`),
          text: "Continue",
          attachments: [],
          mode: "queue",
          createdBy: kind === "agent" ? "agent" : "user",
          creationSource: kind === "agent" ? "mcp" : "web",
          ...(kind === "agent" || kind === "message"
            ? {}
            : { scheduledTaskId, background: kind === "background" }),
        });
      const quiet = threads.getThreadShell(threadId).pipe(
        Effect.map((shell) => {
          assert.isNotNull(shell);
          assert.isNull(shell!.settledAt);
          return shell!.background === true;
        }),
      );
      assert.isTrue(yield* quiet);
      yield* TestClock.adjust("7 days");
      yield* send("background");
      yield* send("agent");
      assert.isTrue(yield* quiet);
      if (trigger === "question") {
        const now = yield* DateTime.now;
        for (const status of ["pending", "cancelled"] as const) {
          yield* sink.write({
            events: [
              {
                id: EventId.make(`question:${status}`),
                threadId,
                occurredAt: now,
                type: "runtime-request.updated",
                payload: {
                  id: RuntimeRequestId.make("question"),
                  nodeId: NodeId.make("node"),
                  kind: "user_input",
                  status,
                  nativeRequestRef: null,
                  providerTurnId: null,
                  responseCapability: { type: "message" },
                  createdAt: now,
                  resolvedAt: status === "pending" ? null : now,
                },
              },
            ],
          });
          assert.isFalse(yield* quiet);
        }
      } else if (trigger === "unsettle") {
        yield* threads.dispatch({
          type: "thread.unsettle",
          threadId,
          commandId: commandId(),
          reason: "user",
        });
      } else {
        yield* send(trigger);
      }
      assert.isFalse(yield* quiet);
      const returned = (yield* threads.getThreadShell(threadId))?.backgroundReturnId;
      assert.isString(returned);
      yield* send("background");
      assert.isFalse(yield* quiet);
      assert.equal((yield* threads.getThreadShell(threadId))?.backgroundReturnId, returned);
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect("retains automation and sender attribution while a message waits in the queue", () => {
  const harness = makeHarness({ runSetup: () => Effect.never });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "command:automation:queue",
        thread: "thread:automation:queue",
        message: "First message",
        workspace: { type: "worktree", baseRef: "main" },
      }),
    );
    const scheduledTaskId = ScheduledTaskId.make("scheduled-task:queued");
    const senderThreadId = ThreadId.make("thread:agent-sender");
    const queued = yield* threads.sendToThread({
      scope: { person: null, purpose: "control" },
      commandId: CommandId.make("command:automation:queued"),
      threadId: launched.threadId,
      messageId: MessageId.make("message:automation:queued"),
      scheduledTaskId,
      senderThreadId,
      text: "Run the audit",
      attachments: [],
      mode: "queue",
      createdBy: "agent",
      creationSource: "mcp",
    });
    assert.equal(queued.delivery, "queued");
    const projection = yield* threads.getThreadProjection(launched.threadId);
    const message = projection.messages.find((item) => item.id === queued.message.id);
    assert.equal(message?.scheduledTaskId, scheduledTaskId);
    assert.equal(message?.senderThreadId, senderThreadId);
    assert.equal(message?.text, "Run the audit");
    // A fresh send queues instead of steering, so it needs no steerable run.
    const fresh = yield* threads.sendToThread({
      scope: { person: null, purpose: "control" },
      commandId: CommandId.make("command:automation:queued-fresh"),
      threadId: launched.threadId,
      messageId: MessageId.make("message:automation:queued-fresh"),
      text: "Start over",
      attachments: [],
      mode: "steer",
      freshContext: true,
      createdBy: "agent",
      creationSource: "mcp",
    });
    assert.equal(fresh.delivery, "queued");
    assert.isTrue(fresh.run.freshContext);
  }).pipe(Effect.provide(harness.layer));
});

it.effect("a run asked for a result stores what its agent submits once it fits the schema", () => {
  const harness = makeHarness({ runSetup: () => Effect.never });
  const outputSchema = {
    type: "object",
    properties: { verdict: { enum: ["merge", "fix-first"] } },
    required: ["verdict"],
  };
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const input = launchInput({
      command: "command:output:launch",
      thread: "thread:output",
      message: "Review it",
      workspace: { type: "worktree", baseRef: "main" },
    });
    const launched = yield* launches.launch({
      ...input,
      initialMessage: { ...input.initialMessage!, outputSchema },
    });
    const submit = (command: string, json: string) =>
      threads.submitRunOutput({
        threadId: launched.threadId,
        commandId: CommandId.make(command),
        json,
      });

    const rejected = yield* submit("command:output:bad", '{"verdict":"maybe"}').pipe(Effect.flip);
    assert.equal(rejected._tag, "ThreadManagementRunOutputRejectedError");
    // What did not fit is kept as the cause, for the agent that wrote it and nobody's logs.
    assert.equal(rejected.message, "The result does not match the schema.");
    assert.include(
      String((rejected as { cause?: { message?: string } }).cause?.message),
      "verdict",
    );
    const unparsed = yield* submit("command:output:text", "merge").pipe(Effect.flip);
    assert.include(unparsed.message, "not valid JSON");

    const accepted = yield* submit("command:output:good", '{"verdict":"merge","note":"kept"}');
    const stored = (yield* threads.getThreadProjection(launched.threadId)).runs.find(
      (run) => run.id === accepted.runId,
    );
    assert.deepStrictEqual(stored?.outputSchema, outputSchema);
    // Kept as submitted, including what the schema does not name.
    assert.deepStrictEqual(stored?.output?.value, { verdict: "merge", note: "kept" });

    // Asking for a result never joins the running turn, and a plain turn has nothing to submit to.
    const next = yield* threads.sendToThread({
      scope: { person: null, purpose: "control" },
      commandId: CommandId.make("command:output:next"),
      threadId: launched.threadId,
      messageId: MessageId.make("message:output:next"),
      text: "Review it again",
      attachments: [],
      mode: "steer",
      outputSchema,
      createdBy: "agent",
      creationSource: "mcp",
    });
    assert.equal(next.delivery, "queued");
    assert.deepStrictEqual(next.run.outputSchema, outputSchema);
    assert.isUndefined(next.run.output);
    const unusable = yield* threads
      .sendToThread({
        scope: { person: null, purpose: "control" },
        commandId: CommandId.make("command:output:unusable"),
        threadId: launched.threadId,
        messageId: MessageId.make("message:output:unusable"),
        text: "Review it again",
        attachments: [],
        mode: "queue",
        outputSchema: { $ref: "#/$defs/Missing" },
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(Effect.result);
    assert.isTrue(Result.isFailure(unusable));
  }).pipe(Effect.provide(harness.layer));
});

// A relay through a personal thread used to lose the isolated sender's library exclusion.
it.effect("keeps guidance excluded on the second hop without changing who sent the message", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    let senderThreadId: ThreadId | undefined;
    for (const id of ["isolated", "relay", "last"]) {
      const { threadId } = yield* launches.launch({
        ...launchInput({ command: id, thread: id }),
        createdBy: senderThreadId ? "agent" : "user",
        initialMessage: {
          text: id,
          attachments: [],
          ...(senderThreadId
            ? { senderThreadId }
            : {
                context: ThreadManagement.clientMessageContext({
                  version: 1,
                  records: [],
                  excludePersonalGuidance: true,
                  senderLinkId: "client",
                  sourceSender: "client",
                }),
              }),
        },
      });
      const { messages } = yield* threads.getThreadProjection(threadId);
      assert.isTrue(messages[0]?.context?.excludePersonalGuidance);
      assert.isUndefined(messages[0]?.context?.senderLinkId);
      assert.equal(messages[0]?.context?.sourceSender, senderThreadId ? "owner" : undefined);
      senderThreadId = threadId;
    }
  }).pipe(Effect.provide(harness.layer));
});

// A linked steer racing provider startup used to fail or join the owner's first turn.
it.effect("keeps a linked steer as a separate queued message while the owner starts", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const { threadId } = yield* launches.launch(
      launchInput({ command: "launch", thread: "owner", message: "First" }),
    );
    const linkedSender = {
      environmentId: EnvironmentId.make("remote"),
      threadId: ThreadId.make("sender"),
      title: "Remote",
    };
    const result = yield* threads.sendToThread({
      scope: { person: null, purpose: "control" },
      commandId: CommandId.make("steer"),
      threadId,
      messageId: MessageId.make("linked"),
      text: "Follow up",
      attachments: [],
      mode: "steer",
      linkedSender,
      createdBy: "agent",
      creationSource: "mcp",
    });
    assert.equal(result.delivery, "queued");
    assert.isUndefined(result.run.steerWhenReadyRunId);
    assert.deepEqual(result.message.linkedSender, linkedSender);
    assert.equal(result.run.userMessageId, result.message.id);
  }).pipe(Effect.provide(harness.layer));
});

// Catches: a steer that comes after its run ended starting a run that owes no result.
it.effect("a late steer with an output schema starts a run that requires that schema", () => {
  const harness = makeHarness();
  const outputSchema = { type: "object", properties: { done: { type: "boolean" } } };
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const sink = yield* EventSink.EventSinkV2;
    const launched = yield* launches.launch(
      launchInput({ command: "command:late-steer", thread: "thread:late-steer", message: "Fix" }),
    );
    const run = launched.projection.runs[0]!;
    const now = yield* DateTime.now;
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:late-steer:ended"),
          type: "run.updated",
          threadId: launched.threadId,
          occurredAt: now,
          payload: { ...run, status: "completed", completedAt: now },
        },
      ],
    });
    const messageId = MessageId.make("message:late-steer");
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("command:late-steer:steer"),
      threadId: launched.threadId,
      messageId,
      text: "Also cover the edge case",
      attachments: [],
      outputSchema,
      deliveryIntent: "steer",
      dispatchMode: { type: "steer_active", targetRunId: run.id },
      createdBy: "user",
      creationSource: "web",
    });
    const late = (yield* threads.getThreadProjection(launched.threadId)).runs.find(
      (candidate) => candidate.userMessageId === messageId,
    );
    assert.deepStrictEqual(late?.outputSchema, outputSchema);
  }).pipe(Effect.provide(harness.layer));
});

it.effect("provisions independent launches concurrently instead of behind a global semaphore", () =>
  Effect.gen(function* () {
    const setupCount = yield* Ref.make(0);
    const bothEntered = yield* Deferred.make<void>();
    const allowSetup = yield* Deferred.make<void>();
    const harness = makeHarness({
      runSetup: () =>
        Ref.updateAndGet(setupCount, (count) => count + 1).pipe(
          Effect.tap((count) =>
            count === 2 ? Deferred.succeed(bothEntered, undefined) : Effect.void,
          ),
          Effect.andThen(Deferred.await(allowSetup)),
          Effect.as({ status: "no-script" as const }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const results = yield* Effect.all(
        [
          launches.launch(
            launchInput({
              command: "command:layerLaunch:concurrent-a",
              thread: "thread:layerLaunch:concurrent-a",
              message: "First",
              workspace: { type: "worktree", baseRef: "main" },
            }),
          ),
          launches.launch(
            launchInput({
              command: "command:layerLaunch:concurrent-b",
              thread: "thread:layerLaunch:concurrent-b",
              message: "Second",
              workspace: { type: "worktree", baseRef: "main" },
            }),
          ),
        ],
        { concurrency: "unbounded" },
      );
      assert.deepEqual(
        results.map((result) => result.projection.runs[0]?.status),
        ["preparing", "preparing"],
      );
      yield* Deferred.await(bothEntered);
      assert.equal(yield* Ref.get(setupCount), 2);
      yield* Deferred.succeed(allowSetup, undefined);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("enqueues provider work only after required setup has completed", () =>
  Effect.gen(function* () {
    // Catches: setup overwrites adopted dirty layerFiles before the recorder is ready.
    const sourceEntered = yield* Deferred.make<void>();
    const allowSource = yield* Deferred.make<void>();
    const setupEntered = yield* Deferred.make<void>();
    const allowSetup = yield* Deferred.make<void>();
    const harness = makeHarness({
      prepareSource: (input) => {
        assert.equal(input.cwd, "/repo-worktrees/feature");
        assert.equal(input.runId, null);
        assert.equal(input.baselineKey, "command:layerLaunch:release");
        return Deferred.succeed(sourceEntered, undefined).pipe(
          Effect.andThen(Deferred.await(allowSource)),
          Effect.andThen(sourceRecordingTestService.prepare(input)),
        );
      },
      runSetup: () =>
        Deferred.succeed(setupEntered, undefined).pipe(
          Effect.andThen(Deferred.await(allowSetup)),
          Effect.as({
            status: "started" as const,
            async: false,
            scriptId: "setup",
            scriptName: "Setup",
            scriptCommand: "vp install",
            terminalId: "setup",
            cwd: "/repo",
          }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const input = launchInput({
        command: "command:layerLaunch:release",
        thread: "thread:layerLaunch:release",
        message: "Start after setup",
        workspace: { type: "worktree", baseRef: "main" },
      });
      const launched = yield* launches.launch(input);
      yield* Deferred.await(sourceEntered);
      assert.equal(harness.runSetup.mock.calls.length, 0);
      yield* Deferred.succeed(allowSource, undefined);
      yield* Deferred.await(setupEntered);
      assert.isEmpty(
        yield* outbox.listByCommandId(CommandId.make("command:layerLaunch:release:release")),
      );
      yield* Deferred.succeed(allowSetup, undefined);
      yield* preparationSettled(launched.threadId);
      const projection = yield* threads.getThreadProjection(launched.threadId);
      assert.equal(projection.runs[0]?.status, "starting");
      assert.equal(projection.checkpointScopes[0]?.cwd, "/repo-worktrees/feature");
      assert.equal(
        projection.turnItems.find((item) => item.type === "command_execution")?.status,
        "completed",
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect.each(["/compact", "before input", "automatic"])(
  "leaves queued messages in place when promoted during compaction (%s)",
  (kind) => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const { threadId } = yield* launches.launch(
        launchInput({
          command: "launch",
          thread: "compact",
          message: kind === "/compact" ? kind : "Work",
        }),
      );
      for (const id of ["first", "second"]) {
        yield* threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(id),
          threadId,
          messageId: MessageId.make(id),
          text: id,
          attachments:
            id === "first"
              ? []
              : [
                  {
                    type: "image",
                    id: ChatAttachmentId.make("image"),
                    name: "image.png",
                    mimeType: "image/png",
                    sizeBytes: 4,
                  },
                ],
          createdBy: "user",
          creationSource: "web",
          dispatchMode: { type: "queue_after_active" },
        });
      }
      const read = threads.getThreadProjection(threadId);
      const [target, , queued] = (yield* read).runs;
      assert.isDefined(target);
      assert.isDefined(queued);
      if (kind !== "/compact") {
        const sink = yield* EventSink.EventSinkV2;
        const now = yield* DateTime.now;
        const event = {
          threadId,
          runId: target.id,
          providerInstanceId: target.providerInstanceId,
          occurredAt: now,
        };
        const turn = {
          id: ProviderTurnId.make("turn"),
          nodeId: target.rootNodeId!,
          providerThreadId: target.providerThreadId!,
          runAttemptId: target.activeAttemptId,
          nativeTurnRef: null,
          ordinal: 1,
          inputAccepted: kind !== "before input",
          status: "running" as const,
          startedAt: now,
          completedAt: null,
        };
        yield* sink.write({
          events: [
            {
              ...event,
              id: EventId.make("run"),
              type: "run.updated",
              payload: { ...target, status: "running", startedAt: now },
            },
            { ...event, id: EventId.make("turn"), type: "provider-turn.updated", payload: turn },
          ],
        });
        if (kind === "automatic") {
          yield* sink.write({
            events: [
              {
                ...event,
                id: EventId.make("item"),
                type: "turn-item.updated",
                payload: {
                  id: TurnItemId.make("item"),
                  threadId,
                  runId: target.id,
                  nodeId: turn.nodeId,
                  providerThreadId: turn.providerThreadId,
                  providerTurnId: turn.id,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 4,
                  type: "compaction",
                  driver: null,
                  status: "running",
                  title: "Compacting context",
                  startedAt: now,
                  completedAt: null,
                  updatedAt: now,
                },
              },
            ],
          });
        }
      }
      const before = yield* read;
      const commandId = CommandId.make("promote");
      const failure = yield* Effect.flip(
        threads.dispatch({
          type: "queued-message.promote-to-steer",
          commandId,
          threadId,
          queuedRunId: queued.id,
          targetRunId: target.id,
        }),
      );
      assert.include(String(failure.cause), "context compaction");
      const after = yield* read;
      assert.deepEqual(after.runs, before.runs);
      assert.deepEqual(after.messages, before.messages);
      assert.deepEqual(yield* outbox.listByCommandId(commandId), []);
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect("keeps native maintenance commands out of steering and restart messages", () =>
  Effect.gen(function* () {
    const harness = makeHarness();
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      for (const scenario of [
        {
          name: "compact-steer",
          first: "Fix the parser",
          next: " /COMPACT ",
          mode: "steer_active",
        },
        {
          name: "compact-restart",
          first: "Fix the parser",
          next: "/compact",
          mode: "restart_active",
        },
        {
          name: "logout-steer",
          first: "Fix the parser",
          next: "/logout",
          mode: "steer_active",
        },
        {
          name: "logout-restart",
          first: "Fix the parser",
          next: "/logout",
          mode: "restart_active",
        },
        {
          name: "steer-logout",
          first: "/logout",
          next: "Continue with the parser",
          mode: "steer_active",
        },
        {
          name: "steer-compaction",
          first: "/compact",
          next: "Continue with the parser",
          mode: "steer_active",
        },
      ] as const) {
        const launched = yield* launches.launch(
          launchInput({
            command: `${scenario.name}:layerLaunch`,
            thread: scenario.name,
            message: scenario.first,
          }),
        );
        const before = yield* threads.getThreadProjection(launched.threadId);
        const targetRun = before.runs[0];
        if (targetRun === undefined) return yield* Effect.die("Launch must create a run");
        const commandId = CommandId.make(`${scenario.name}:message`);
        const dispatch = threads.dispatch({
          type: "message.dispatch",
          commandId,
          threadId: launched.threadId,
          messageId: MessageId.make(`${scenario.name}:message`),
          createdBy: "user",
          creationSource: "web",
          text: scenario.next,
          attachments: [],
          dispatchMode: { type: scenario.mode, targetRunId: targetRun.id },
        });
        if (scenario.mode === "steer_active") {
          yield* dispatch;
          const queued = (yield* threads.getThreadProjection(launched.threadId)).runs[1];
          assert.equal(queued?.status, "queued");
          assert.equal(queued?.userMessageId, MessageId.make(`${scenario.name}:message`));
          continue;
        }
        const failure = yield* dispatch.pipe(Effect.flip);
        assert.include(
          String(failure.cause).toLowerCase(),
          scenario.name.includes("logout") ? "sign" : "context compaction",
        );
        const after = yield* threads.getThreadProjection(launched.threadId);
        assert.deepEqual(after.messages, before.messages);
        assert.deepEqual(after.thread.titleRegeneration, before.thread.titleRegeneration);
        assert.deepEqual(yield* outbox.listByCommandId(commandId), []);
      }
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("arms durable title generation after accepting the first message", () =>
  Effect.gen(function* () {
    const harness = makeHarness({
      generateTitle: (input) =>
        Effect.succeed({
          title: input.previousTitle === undefined ? "Generated title" : "Regenerated title",
        }),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const titleRegeneration = yield* ThreadTitleRegeneration.ThreadTitleRegenerationService;
      const input = {
        ...launchInput({
          command: "command:layerLaunch:title-generation",
          thread: "thread:layerLaunch:title-generation",
          message: "Generate my title",
        }),
        title: "Generate my title",
        generateTitle: true,
      };
      const launched = yield* launches.launch(input);
      const generationCommandId = input.commandId;

      const projection = yield* threads.getThreadProjection(launched.threadId);
      assert.equal(projection.thread.title, "Generate my title");
      assert.equal(projection.thread.titleRegeneration?.requestId, generationCommandId);
      assert.deepEqual(
        (yield* outbox.listByCommandId(generationCommandId)).map((effect) => effect.request),
        [
          {
            type: "thread-title.generate",
            kind: { type: "initial", messageId: MessageId.make("Generate my title:id") },
          },
        ],
      );
      yield* titleRegeneration.execute({
        threadId: launched.threadId,
        requestId: generationCommandId,
        kind: { type: "initial", messageId: MessageId.make("Generate my title:id") },
      });
      const generated = yield* threads.getThreadProjection(launched.threadId);
      assert.equal(generated.thread.title, "Generated title");
      assert.deepEqual(
        harness.generateThreadTitle.mock.calls[0]?.[0]?.modelSelection,
        DEFAULT_SERVER_SETTINGS.textGenerationModelSelection,
      );

      const manualRequestId = CommandId.make("command:title-generation:manual");
      yield* threads.dispatch({
        type: "thread.metadata.update",
        commandId: manualRequestId,
        threadId: launched.threadId,
        regenerateTitle: true,
      });
      assert.deepEqual(
        (yield* outbox.listByCommandId(manualRequestId)).map((effect) => effect.request),
        [{ type: "thread-title.generate", kind: { type: "regenerate" } }],
      );
      yield* titleRegeneration.execute({
        threadId: launched.threadId,
        requestId: manualRequestId,
        kind: { type: "regenerate" },
      });
      const regenerated = yield* threads.getThreadProjection(launched.threadId);
      assert.equal(regenerated.thread.title, "Regenerated title");
      assert.equal(
        harness.generateThreadTitle.mock.calls[1]?.[0]?.previousTitle,
        "Generated title",
      );

      yield* threads.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("command:title-generation:user-rename"),
        threadId: launched.threadId,
        title: "Keep my title",
      });
      const renamed = yield* threads.getThreadProjection(launched.threadId);
      yield* TestClock.adjust(Duration.seconds(1));
      yield* threads.dispatch({
        type: "thread.title.regeneration.complete",
        commandId: CommandId.make("command:title-generation:stale-completion"),
        threadId: launched.threadId,
        requestId: generationCommandId,
        title: "Stale generated title",
      });
      const afterStaleCompletion = yield* threads.getThreadProjection(launched.threadId);
      assert.equal(afterStaleCompletion.thread.title, "Keep my title");
      assert.equal(
        DateTime.toEpochMillis(afterStaleCompletion.thread.updatedAt),
        DateTime.toEpochMillis(renamed.thread.updatedAt),
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("a rejected initial message leaves no title change and no new thread", () =>
  Effect.gen(function* () {
    const harness = makeHarness({ adapters: [adapter, claudeAdapter] });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const threadId = ThreadId.make("thread:layerLaunch:reused-title-failure");
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("command:layerLaunch:reused-title-failure:create"),
        threadId,
        projectId,
        title: "Original title",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        workspaceRoot: "/repo",
        createdBy: "user",
        creationSource: "web",
      });

      const commandId = CommandId.make("command:layerLaunch:reused-title-failure");
      const failed = yield* launches
        .launch({
          ...launchInput({
            command: commandId,
            thread: threadId,
            message: "Generate a provisional title",
          }),
          reuseExistingThread: true,
          title: "Generate a provisional title",
          generateTitle: true,
          modelSelection: {
            instanceId: ProviderInstanceId.make("missing-provider"),
            model: "missing-model",
          },
        })
        .pipe(Effect.exit);

      assert.isTrue(Exit.isFailure(failed));
      const projection = yield* threads.getThreadProjection(threadId);
      assert.equal(projection.thread.title, "Original title");
      assert.isUndefined(projection.thread.titleRegeneration);
      assert.isEmpty(projection.messages);
      assert.isEmpty(yield* outbox.listByCommandId(CommandId.make(`${commandId}:initial-message`)));

      // The orchestrator refuses this goal command, after the launch's own checks pass.
      const newThreadId = ThreadId.make("thread:launch:rejected-new-thread");
      const rejected = yield* launches
        .launch({
          ...launchInput({
            command: "command:launch:rejected-new-thread",
            thread: newThreadId,
            message: "/goal pause",
          }),
          modelSelection: claudeModelSelection,
        })
        .pipe(Effect.flip);
      if (rejected._tag !== "ThreadLaunchError") {
        assert.fail(`expected ThreadLaunchError, got ${rejected._tag}`);
      }
      assert.equal(rejected.operation, "create-thread");
      assert.isNull(yield* threads.getThreadShell(newThreadId));
    }).pipe(Effect.provide(harness.layer));
  }),
);

// Stands `projectId` in for a plain folder, not a Git repository, so Git fails
// there with the error a real one raises. It is the Scratch project unless
// `scratch` is false.
function scratchHarness({ scratch = true }: { readonly scratch?: boolean } = {}) {
  const claimed: Array<ThreadId> = [];
  let scratchRoot = "";
  const notARepository = (operation: string, cwd: string) =>
    new GitCommandError({
      operation,
      command: "vcs-route",
      cwd,
      detail: "Failed to resolve the VCS driver for this Git command.",
    });
  const harness = makeHarness({
    managedFolders: Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
      namedProjectsRoot: "/projects",
      scratchRoot: scratch ? Effect.succeedSome(project.workspaceRoot) : Effect.succeedNone,
      ensureScratchProject: Effect.succeed({ projectId }),
      isScratchProject: (id) => Effect.succeed(scratch && id === projectId),
      folderForThread: (input) =>
        Effect.gen(function* () {
          if (!scratch || input.projectId !== projectId) return Option.none();
          claimed.push(input.threadId);
          const folder = `${scratchRoot}/folder-${claimed.length}`;
          const fs = yield* FileSystem.FileSystem;
          yield* fs.makeDirectory(folder, { recursive: true }).pipe(Effect.orDie);
          return Option.some(folder);
        }).pipe(Effect.provide(NodeServices.layer)),
    }),
    git: { repositoryRoot: (cwd) => Effect.succeed(cwd === project.workspaceRoot ? null : cwd) },
    // The other project is a repository Git cannot read, which must not count as none.
    isGitRepository: (cwd) =>
      cwd === project.workspaceRoot
        ? Effect.succeed(false)
        : Effect.fail(
            new VcsProcessExitError({
              operation: "GitVcsDriver.probeWorkTree",
              command: "git rev-parse",
              cwd,
              exitCode: 128,
              detail: "fatal: bad config line 1",
            }),
          ),
    remoteExists: (input) =>
      input.cwd === project.workspaceRoot
        ? Effect.fail(notARepository("GitWorkflowService.remoteExists", input.cwd))
        : Effect.succeed(true),
    createWorktree: (input) =>
      input.cwd === project.workspaceRoot
        ? Effect.fail(notARepository("GitWorkflowService.createWorktree", input.cwd))
        : Effect.succeed({
            worktree: {
              path: "/other-repo-worktrees/feature",
              refName: input.newRefName,
              headSha: "abc",
            },
          } as never),
  });
  const layerScheduledTasks = ScheduledTasks.layer.pipe(
    Layer.provide(Layer.succeed(AutomaticWorkAdmission, { blockedReason: Effect.succeed(null) })),
    Layer.provide(
      Layer.mergeAll(
        harness.layer,
        NodeCrypto.layer,
        Scheduler.layer,
        Layer.mock(SecretRequests.SecretRequests)({}),
        ManagedPolicy.layerTest(),
      ),
    ),
  );
  return {
    ...harness,
    claimed,
    initialize: Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      scratchRoot = `${config.stateDir}/scratch`;
    }),
    scratchFolder: () => `${scratchRoot}/folder-1`,
    layer: Layer.mergeAll(harness.layer, layerScheduledTasks),
  };
}

const fetchedOriginBase = { commitSha: "remote-main-sha", remoteRefName: "origin/main" };

const worktreeStrategy = { type: "worktree", baseRef: "main", startFromOrigin: true } as const;

/** Settles once preparation releases the run, or fails it. */
const preparationSettled = (threadId: ThreadId) =>
  Effect.gen(function* () {
    const threads = yield* ThreadManagement.ThreadManagementService;
    yield* threads.streamStoredEventsFrom({ threadId }).pipe(
      Stream.filter(
        (stored) =>
          stored.event.type === "run.updated" &&
          (stored.commandId?.endsWith(":release") === true ||
            stored.event.payload.status === "failed"),
      ),
      Stream.runHead,
    );
    return yield* threads.getThreadProjection(threadId);
  });

it.effect.each([
  { prefix: "my-prefix", collision: null, expected: /^my-prefix\/[0-9a-f]{8}$/ },
  { prefix: "my-prefix", collision: "my-prefix", expected: /^my-prefix-[0-9a-f]{8}$/ },
])("keeps prefix '$prefix' with collision '$collision' when naming fails", (scenario) =>
  Effect.gen(function* () {
    const namingAttempted = yield* Deferred.make<void>();
    const harness = makeHarness({
      serverSettings: {
        branchNamePrefix: "global-prefix",
        projectSettingsOverrides: {
          [projectId]: { branchNamingMode: "static", branchNamePrefix: scenario.prefix },
        },
      },
      hasCommit: ({ refName }) => Effect.succeed(refName === `refs/heads/${scenario.collision}`),
      generateBranchName: () =>
        Deferred.succeed(namingAttempted, undefined).pipe(
          Effect.andThen(
            Effect.fail(
              new TextGenerationError({ operation: "generateBranchName", detail: "Unavailable" }),
            ),
          ),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const launched = yield* launches.launch(
        launchInput({
          command: "prefix-launch",
          thread: "prefix-thread",
          message: "Fix the parser",
          workspace: { type: "worktree", baseRef: "main" },
        }),
      );
      const projection = yield* preparationSettled(launched.threadId);
      assert.match(projection.thread.branch!, scenario.expected);
      yield* Deferred.await(namingAttempted);
      assert.equal(projection.runs[0]?.status, "starting");
      assert.equal(harness.createWorktree.mock.calls[0]?.[0]?.newRefName, projection.thread.branch);
      assert.equal(harness.renameBranch.mock.calls.length, 0);
      assert.isFalse(projection.turnItems.some((item) => item.type === "error"));
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("renames a temporary branch with a configured prefix when generation succeeds", () => {
  const harness = makeHarness({
    serverSettings: { branchNamingMode: "static", branchNamePrefix: "my-prefix" },
    generateBranchName: () => Effect.succeed({ branch: "my-prefix/fix-parser" }),
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "prefix-rename",
        thread: "prefix-rename-thread",
        message: "Fix the parser",
        workspace: { type: "worktree", baseRef: "main" },
      }),
    );
    yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
      Stream.filter((stored) => stored.commandId === "prefix-rename:branch-rename"),
      Stream.runHead,
    );
    const projection = yield* threads.getThreadProjection(launched.threadId);
    assert.equal(projection.thread.branch, "my-prefix/fix-parser");
    assert.match(
      harness.renameBranch.mock.calls[0]?.[0]?.oldBranch ?? "",
      /^my-prefix\/[0-9a-f]{8}$/,
    );
  }).pipe(Effect.provide(harness.layer));
});

function scheduledTaskInput(id: string, targetProjectId: ProjectId) {
  return {
    id: ScheduledTaskId.make(id),
    title: "Daily summary",
    prompt: "Summarize the day.",
    enabled: false,
    schedule: { type: "interval" as const, everyMs: 60_000 },
    projectId: targetProjectId,
    threadId: null,
    workspaceStrategy: worktreeStrategy,
    modelSelection,
    runtimeMode: "full-access" as const,
    interactionMode: "default" as const,
  };
}

// catches: a launch failing while other setups hold the space, or its reservation ending before setup does.
it.effect("waits for other preparations and holds storage until its setup ends", () =>
  Effect.gen(function* () {
    const setupEntered = yield* Deferred.make<void>();
    const allowSetup = yield* Deferred.make<void>();
    const released = yield* Deferred.make<void>();
    const refusal = new WorkspaceStorageReservationError({
      directory: "/worktrees",
      freeBytes: 25 * 1024 ** 3,
      reservedBytes: 10 * 1024 ** 3,
      requiredBytes: 20 * 1024 ** 3,
    });
    let attempts = 0;
    const harness = makeHarness({
      reserveStorage: () =>
        Effect.suspend(() =>
          ++attempts === 1
            ? Effect.fail(refusal)
            : Effect.addFinalizer(() => Deferred.succeed(released, undefined)),
        ),
      runSetup: () =>
        Deferred.succeed(setupEntered, undefined).pipe(
          Effect.andThen(Deferred.await(allowSetup)),
          Effect.as({ status: "no-script" as const }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { threadId } = yield* launches.launch(
        launchInput({
          command: "storage-wait",
          thread: "storage-wait-thread",
          message: "Fix the parser",
          workspace: { type: "worktree", baseRef: "main" },
        }),
      );
      yield* threads.streamStoredEventsFrom({ threadId }).pipe(
        Stream.filter(
          ({ event }) =>
            event.type === "turn-item.updated" &&
            "title" in event.payload &&
            event.payload.title === refusal.message,
        ),
        Stream.runHead,
      );
      assert.equal(harness.createWorktree.mock.calls.length, 0);
      // The wait is published just before the launch starts sleeping.
      yield* TestClock.adjust("30 seconds").pipe(
        Effect.andThen(Effect.yieldNow),
        Effect.forever,
        Effect.raceFirst(Deferred.await(setupEntered)),
      );
      assert.isFalse(yield* Deferred.isDone(released));
      yield* Deferred.succeed(allowSetup, undefined);
      yield* Deferred.await(released);
      assert.equal(attempts, 2);
    }).pipe(Effect.provide(harness.layer));
  }),
);

// catches: checking the default volume when the worktree location setting moves task folders.
it.effect("reserves storage where the task folder will be created", () =>
  Effect.gen(function* () {
    const reserved = yield* Deferred.make<string | undefined>();
    const harness = makeHarness({
      reserveStorage: ({ directory }) =>
        Deferred.succeed(reserved, directory).pipe(Effect.andThen(Effect.never)),
      taskFolders: Layer.mock(TaskFolders.TaskFolders)({
        parentDirectory: Effect.succeed("/volumes/tasks"),
        plan: () =>
          Effect.succeed({
            projectId,
            projectRoot: project.workspaceRoot,
            projectIsRepository: true,
            anchor: project.workspaceRoot,
            repositories: [{ path: "/repo/app", name: "app" }],
            trackedRepositories: ["/repo/app"],
            laysOutFolder: false,
          }),
      }),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      yield* launches.launch(
        launchInput({
          command: "storage-task-folder",
          thread: "storage-task-folder-thread",
          message: "Fix the parser",
          workspace: { type: "worktree", baseRef: "main" },
        }),
      );
      assert.equal(yield* Deferred.await(reserved), "/volumes/tasks");
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("records the checkout's branch on a root launch that names none", () => {
  const harness = makeHarness({
    git: { currentBranch: () => Effect.succeed("fix/checkout-total") },
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const launched = yield* launches.launch(
      launchInput({ command: "command:launch:root-branch", thread: "thread:launch:root-branch" }),
    );
    const threads = yield* ThreadManagement.ThreadManagementService;
    const { thread } = yield* threads.getThreadProjection(launched.threadId);
    assert.equal(thread.branch, "fix/checkout-total");
  }).pipe(Effect.provide(harness.layer));
});

it.effect("launches a worktree request for Scratch at the root, in its own folder", () => {
  const harness = scratchHarness();
  return Effect.gen(function* () {
    yield* harness.initialize;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    yield* launches.checkWorktreeBase({ projectId, workspaceStrategy: worktreeStrategy });
    const launched = yield* launches.launch(
      launchInput({
        command: "command:launch:scratch-worktree",
        thread: "thread:launch:scratch-worktree",
        message: "Tidy my notes",
        workspace: worktreeStrategy,
      }),
    );
    const scratch = yield* preparationSettled(launched.threadId);
    assert.isNull(scratch.thread.worktreePath);
    assert.equal(scratch.thread.workspaceRoot, harness.scratchFolder());
    // Released past preparation; provider execution is disabled here.
    assert.equal(scratch.runs[0]?.status, "starting");
    assert.deepEqual(scratch.runs[0]?.workspacePreparation, { type: "root" });
    const fs = yield* FileSystem.FileSystem;
    const notes = `${harness.scratchFolder()}/notes.txt`;
    yield* fs.writeFileString(notes, "Keep these files");
    const retried = yield* launches.launch(
      launchInput({
        command: "command:launch:scratch-worktree",
        thread: "thread:launch:scratch-worktree",
        message: "Tidy my notes",
        workspace: worktreeStrategy,
      }),
    );
    assert.isTrue(retried.resumed);
    assert.equal(retried.projection.thread.workspaceRoot, harness.scratchFolder());
    assert.equal(yield* fs.readFileString(notes), "Keep these files");
    assert.equal(harness.runSetup.mock.calls[0]?.[0]?.worktreePath, harness.scratchFolder());
    assert.equal(harness.createWorktree.mock.calls.length, 0);

    // A Git project still gets the worktree it asked for.
    const other = yield* launches.launch({
      ...launchInput({
        command: "command:launch:git-worktree",
        thread: "thread:launch:git-worktree",
        message: "Build the feature",
        workspace: worktreeStrategy,
      }),
      projectId: otherProjectId,
    });
    const git = yield* preparationSettled(other.threadId);
    assert.equal(git.runs[0]?.status, "starting");
    assert.equal(git.runs[0]?.workspacePreparation?.type, "worktree");
    assert.equal(git.thread.worktreePath, "/other-repo-worktrees/feature");
    assert.equal(harness.createWorktree.mock.calls[0]?.[0]?.cwd, "/other-repo");
    assert.deepEqual(harness.claimed, [launched.threadId]);
  }).pipe(Effect.provide(harness.layer));
});

it.effect("launches a neutral thread in its own Scratch folder while keeping its project", () => {
  const harness = scratchHarness();
  return Effect.gen(function* () {
    yield* harness.initialize;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const launched = yield* launches.launch({
      ...launchInput({
        command: "command:launch:neutral",
        thread: "thread:launch:neutral",
        message: "Repair the panel",
      }),
      projectId: otherProjectId,
      neutralWorkspace: true,
    });
    const projection = yield* preparationSettled(launched.threadId);
    assert.equal(projection.thread.projectId, otherProjectId);
    assert.equal(projection.thread.workspaceRoot, harness.scratchFolder());
    const context = yield* ConversationLocationStore.ConversationLocationStore.use((store) =>
      store.current(launched.threadId),
    ).pipe(Effect.provide(ConversationLocationStore.layer));
    assert.deepEqual(
      { executionCwd: context?.executionCwd, locations: context?.locations },
      { executionCwd: harness.scratchFolder(), locations: [] },
    );
  }).pipe(Effect.provide(harness.layer));
});

it.effect("waits for the initial location before sending and replays an accepted send once", () => {
  const harness = scratchHarness();
  return Effect.gen(function* () {
    yield* harness.initialize;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    let attempts = 0;
    const input = {
      ...launchInput({
        command: "command:launch:attached",
        thread: "thread:launch:attached",
        message: "Repair the panel",
      }),
      attachLocation: () =>
        Effect.suspend(() =>
          ++attempts === 1
            ? Effect.fail(
                new ConversationLocationError({ message: "Location temporarily unavailable." }),
              )
            : Effect.void,
        ),
    };
    const failure = yield* Effect.flip(launches.launch(input));
    assert.match(failure.message, /Location temporarily unavailable/);
    const accepted = yield* launches.launch(input);
    const replay = yield* launches.launch(input);
    assert.equal(replay.threadId, accepted.threadId);
    assert.equal(replay.resumed, true);
    assert.equal(replay.projection.messages.length, 1);
    assert.equal(attempts, 2);
  }).pipe(Effect.provide(harness.layer));
});

it.effect.each([false])(
  "stores a non-Git scheduled task at the root and keeps worktrees elsewhere (Scratch: %s)",
  (scratch) => {
    const harness = scratchHarness({ scratch });
    return Effect.gen(function* () {
      yield* harness.initialize;
      const tasks = yield* ScheduledTasks.ScheduledTaskService;
      const plain = yield* tasks.upsert(
        scheduledTaskInput("scheduled-task:plain-upsert", projectId),
      );
      assert.deepEqual(plain.task.workspaceStrategy, { type: "root" });
      const git = yield* tasks.upsert(
        scheduledTaskInput("scheduled-task:git-upsert", otherProjectId),
      );
      assert.deepEqual(git.task.workspaceStrategy, worktreeStrategy);
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect("records the branch of an existing worktree when the launch names none", () => {
  const worktreePath = "/repo-worktrees/task";
  const harness = makeHarness({
    git: {
      currentBranch: (cwd) => Effect.succeed(cwd === worktreePath ? "task-branch" : null),
    },
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const launched = yield* launches.launch(
      launchInput({
        command: "command:launch:checkout-branch",
        thread: "thread:launch:checkout-branch",
        message: "Adopt the task",
        workspace: { type: "existing_worktree", worktreePath },
      }),
    );
    const projection = yield* preparationSettled(launched.threadId);
    assert.equal(projection.runs[0]?.status, "starting");
    assert.equal(projection.thread.branch, "task-branch");
  }).pipe(Effect.provide(harness.layer));
});

it.live.each(["stable", "upstream/release"])(
  "launches from %s with the fetched commit and remote PR base",
  (baseRef) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const git = yield* GitVcsDriver.GitVcsDriver;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "launch-remote-base-" });
      const cwd = `${directory}/repo`;
      const remote = `${directory}/remote.git`;
      const worktreePath = `${directory}/worktree`;
      yield* fs.makeDirectory(cwd);
      const command = (at: string, args: string[]) =>
        git.execute({ operation: "launch-test", cwd: at, args });
      yield* command(cwd, ["init", "-b", "stable"]);
      yield* command(cwd, ["config", "user.name", "Test"]);
      yield* command(cwd, ["config", "user.email", "test@example.test"]);
      yield* command(cwd, ["commit", "--allow-empty", "-m", "initial"]);
      const localHead = (yield* command(cwd, ["rev-parse", "HEAD"])).stdout.trim();
      yield* command(cwd, ["init", "--bare", remote]);
      yield* command(cwd, ["remote", "add", "upstream", remote]);
      yield* command(cwd, ["push", "-u", "upstream", "stable:release"]);
      yield* command(cwd, ["commit", "--allow-empty", "-m", "remote advance"]);
      yield* command(cwd, ["push", "upstream", "stable:release"]);
      const remoteHead = (yield* command(cwd, ["rev-parse", "HEAD"])).stdout.trim();
      yield* command(cwd, ["reset", "--hard", localHead]);
      yield* command(cwd, ["update-ref", "-d", "refs/remotes/upstream/release"]);

      const harness = makeHarness({
        hasCommit: ({ refName }) =>
          command(cwd, ["rev-parse", "--verify", `${refName}^{commit}`]).pipe(
            Effect.as(true),
            Effect.orElseSucceed(() => false),
          ),
        fetchWorktreeBaseCommit: (input) => git.fetchWorktreeBaseCommit({ ...input, cwd }),
        git: {
          resolveWorktreeBaseRemote: (input) => git.resolveWorktreeBaseRemote({ ...input, cwd }),
          hasRefNamed: () => Effect.succeed(false),
          listLocalBranchNames: () => git.listLocalBranchNames(cwd),
        },
        vcs: { execute: (input) => git.execute({ ...input, cwd }) },
        createWorktree: (input, options) =>
          git.createWorktree({ ...input, cwd, path: worktreePath }, options),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const workspace = {
          type: "worktree" as const,
          baseRef,
          branch: "feature",
          startFromOrigin: true,
        };
        yield* launches.checkWorktreeBase({ projectId, workspaceStrategy: workspace });
        const launched = yield* launches.launch(
          launchInput({
            command: "command:launch:remote-base",
            thread: "thread:launch:remote-base",
            message: "Prepare the fetched checkout",
            workspace,
          }),
        );
        const projection = yield* preparationSettled(launched.threadId);
        assert.equal(
          projection.runs[0]?.status,
          "starting",
          projection.turnItems.find((item) => item.type === "error")?.failure.message,
        );
        assert.equal(projection.thread.worktreePath, worktreePath);
        assert.equal(
          (yield* command(worktreePath, ["rev-parse", "HEAD"])).stdout.trim(),
          remoteHead,
        );
        const preview = yield* git.getReviewDiffPreview({ cwd: worktreePath });
        const comparisonBase = preview.sources.find(
          (source) => source.kind === "branch-range",
        )!.baseRef;
        assert.equal(
          (yield* command(worktreePath, ["rev-parse", `${comparisonBase}^{commit}`])).stdout.trim(),
          remoteHead,
        );
      }).pipe(Effect.provide(harness.layer));
    }).pipe(
      Effect.provide(
        GitVcsDriver.layer.pipe(
          Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "launch-remote-git-" })),
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
);

it.effect(
  "prepares Forge root launches from fetched remote revisions before setup and release",
  () =>
    Effect.gen(function* () {
      // Catches: a bootstrap or root layerLaunch records/runs in the mirror or branches from stale local HEAD.
      for (const requestedBranch of [undefined, "review/topic"] as const) {
        const order: string[] = [];
        const setupEntered = yield* Deferred.make<void>();
        const allowSetup = yield* Deferred.make<void>();
        const remoteName = requestedBranch === undefined ? "upstream" : "review";
        const baseRef = requestedBranch === undefined ? "release" : "topic";
        const pinned = "1234567890abcdef1234567890abcdef12345678";
        const harness = makeHarness({
          forgeMirror: true,
          fetchMirror: (input) =>
            Effect.sync(() => {
              assert.deepEqual(input, { cwd: "/repo", remoteName, remoteBranch: baseRef });
              order.push("fetch");
            }),
          resolveRemoteTrackingCommit: (input) =>
            Effect.sync(() => {
              assert.deepEqual(order, ["fetch"]);
              assert.deepEqual(input, {
                cwd: "/repo",
                refName: `${remoteName}/${baseRef}`,
                fallbackRemoteName: remoteName,
              });
              order.push("pin");
              return { commitSha: pinned, remoteRefName: `${remoteName}/${baseRef}` };
            }),
          createWorktree: (input) =>
            Effect.sync(() => {
              assert.equal(input.refName, pinned);
              assert.equal(input.baseRefName, `refs/remotes/${remoteName}/${baseRef}`);
              assert.match(input.newRefName!, /^t3\//);
              order.push("checkout");
              return {
                worktree: {
                  path: "/repo-worktrees/feature",
                  refName: input.newRefName,
                  headSha: pinned,
                },
              } as never;
            }),
          prepareSource: (input) =>
            Effect.gen(function* () {
              assert.equal(input.cwd, "/repo-worktrees/feature");
              assert.equal(input.runId, null);
              order.push("record");
              return yield* sourceRecordingTestService.prepare(input);
            }),
          runSetup: (input) =>
            Effect.gen(function* () {
              assert.equal(input.worktreePath, "/repo-worktrees/feature");
              order.push("setup");
              yield* Deferred.succeed(setupEntered, undefined);
              yield* Deferred.await(allowSetup);
              return { status: "no-script" as const };
            }),
        });
        yield* Effect.gen(function* () {
          const launches = yield* ThreadLaunch.ThreadLaunchService;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          const command = `command:forge:${remoteName}`;
          const launched = yield* launches.launch(
            launchInput({
              command,
              thread: `thread:forge:${remoteName}`,
              ...(requestedBranch === undefined ? {} : { message: "Work on topic" }),
              workspace: {
                type: "root",
                ...(requestedBranch === undefined ? {} : { branch: requestedBranch }),
              },
            }),
          );
          assert.equal(launched.projection.thread.workspaceRoot, null);
          yield* Deferred.await(setupEntered);
          assert.deepEqual(order, ["fetch", "pin", "checkout", "record", "setup"]);
          assert.isEmpty(yield* outbox.listByCommandId(CommandId.make(`${command}:release`)));
          const prepared = yield* threads.getThreadProjection(launched.threadId);
          assert.equal(prepared.thread.workspaceRoot, "/repo-worktrees/feature");
          yield* Deferred.succeed(allowSetup, undefined);
          if (requestedBranch !== undefined) {
            yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
              Stream.filter(
                (stored) =>
                  stored.event.type === "run.updated" && stored.event.payload.status === "starting",
              ),
              Stream.runHead,
            );
            assert.equal(
              (yield* threads.getThreadProjection(launched.threadId)).checkpointScopes[0]?.cwd,
              "/repo-worktrees/feature",
            );
          }
        }).pipe(Effect.provide(harness.layer));
      }
    }),
);

it.effect("does not fall back to a mirror's local branch when fetching its target fails", () => {
  // Catches: a deleted/unfetchable remote target silently starts work from stale mirror contents.
  const harness = makeHarness({
    forgeMirror: true,
    fetchMirror: () =>
      Effect.fail(
        new GitCommandError({
          operation: "GitVcsDriver.fetchRemoteTrackingBranch",
          command: "git",
          cwd: "/repo",
          detail: "Remote target is unavailable",
        }),
      ),
    prepareSource: () => Effect.die("Must not record the mirror after fetch failure"),
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "command:forge:failure",
        thread: "thread:forge:failure",
        message: "Work on mirror",
      }),
    );
    yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
      Stream.filter(
        (stored) => stored.event.type === "run.updated" && stored.event.payload.status === "failed",
      ),
      Stream.runHead,
    );
    const projection = yield* threads.getThreadProjection(launched.threadId);
    assert.equal(projection.thread.workspaceRoot, null);
    assert.include(
      projection.turnItems.find((item) => item.type === "error")?.failure.message ?? "",
      "Remote target is unavailable",
    );
    assert.equal(harness.createWorktree.mock.calls.length, 0);
    assert.equal(harness.runSetup.mock.calls.length, 0);
  }).pipe(Effect.provide(harness.layer));
});

it.effect("shows the fetch diagnosis when preparing a worktree from origin fails", () => {
  const detail =
    "Git could not authenticate with the remote. Check Git credentials or SSH access on the server, then retry.";
  const harness = makeHarness({
    fetchWorktreeBaseCommit: () =>
      Effect.fail(
        new GitCommandError({
          operation: "GitVcsDriver.fetchRemote",
          command: "git",
          cwd: project.workspaceRoot,
          detail,
          exitCode: 128,
        }),
      ),
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "command:layerLaunch:fetch-failure",
        thread: "thread:layerLaunch:fetch-failure",
        message: "Start from origin",
        workspace: { type: "worktree", baseRef: "main", startFromOrigin: true },
      }),
    );
    yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
      Stream.filter(
        (stored) => stored.event.type === "run.updated" && stored.event.payload.status === "failed",
      ),
      Stream.runHead,
    );
    const projection = yield* threads.getThreadProjection(launched.threadId);
    assert.equal(projection.messages[0]?.text, "Start from origin");
    assert.equal(projection.runs[0]?.status, "failed");
    assert.equal(projection.thread.worktreePath, null);
    assert.equal(
      projection.turnItems.find((item) => item.type === "command_execution")?.status,
      "failed",
    );
    assert.include(
      projection.turnItems.find((item) => item.type === "error")?.failure.message ?? "",
      detail,
    );
    assert.equal(harness.createWorktree.mock.calls.length, 0);
    assert.equal(harness.runSetup.mock.calls.length, 0);
  }).pipe(Effect.provide(harness.layer));
});

it.effect("rejects a preparation retry after the project disables its provider", () => {
  let fetchAttempts = 0;
  const harness = makeHarness({
    fetchWorktreeBaseCommit: () =>
      fetchAttempts++ === 0
        ? Effect.fail(
            new GitCommandError({
              operation: "GitVcsDriver.fetchRemote",
              command: "git",
              cwd: project.workspaceRoot,
              detail: "Git could not reach the remote.",
              exitCode: 128,
            }),
          )
        : Effect.succeed(fetchedOriginBase),
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const settings = yield* ServerSettings.ServerSettingsService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const launched = yield* launches.launch(
      launchInput({
        command: "command:launch:disabled-preparation-retry",
        thread: "thread:launch:disabled-preparation-retry",
        message: "Start from origin",
        workspace: { type: "worktree", baseRef: "main", startFromOrigin: true },
      }),
    );
    yield* preparationSettled(launched.threadId);
    yield* settings.updateSettings({
      projectSettingsOverrides: {
        [projectId]: { providerInstances: { [modelSelection.instanceId]: { enabled: false } } },
      },
    });

    const error = yield* launches
      .retryPreparation({
        commandId: CommandId.make("command:launch:disabled-preparation-retry:retry"),
        threadId: launched.threadId,
        runId: launched.projection.runs[0]!.id,
      })
      .pipe(Effect.flip);

    assert.equal(error._tag, "ThreadManagementProviderInstanceDisabledError");
    assert.equal((yield* threads.getThreadProjection(launched.threadId)).runs[0]?.status, "failed");
    assert.equal(fetchAttempts, 1);
  }).pipe(Effect.provide(harness.layer));
});

it.effect.each(["fails", "is interrupted", "is stopped again during retry"] as const)(
  "holds the queue until retry when workspace preparation %s",
  (ending) =>
    Effect.gen(function* () {
      const fetchEntered = yield* Deferred.make<void>();
      const allowFetch = yield* Deferred.make<void>();
      let fetchFailures = 1;
      const harness = makeHarness({
        fetchWorktreeBaseCommit: () =>
          fetchFailures-- <= 0
            ? Effect.succeed(fetchedOriginBase)
            : Deferred.succeed(fetchEntered, undefined).pipe(
                Effect.andThen(Deferred.await(allowFetch)),
                Effect.andThen(
                  Effect.fail(
                    new GitCommandError({
                      operation: "GitVcsDriver.fetchRemote",
                      command: "git",
                      cwd: project.workspaceRoot,
                      detail: "Git could not reach the remote.",
                      exitCode: 128,
                    }),
                  ),
                ),
              ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const launched = yield* launches.launch(
          launchInput({
            command: `command:launch:queued-setup-${ending}`,
            thread: `thread:launch:queued-setup-${ending}`,
            message: "First message",
            workspace: { type: "worktree", baseRef: "main", startFromOrigin: true },
          }),
        );
        yield* Deferred.await(fetchEntered);
        const queued = yield* threads.sendToThread({
          scope: { person: null, purpose: "control" },
          commandId: CommandId.make(`command:launch:queued-setup-${ending}:follow-up`),
          threadId: launched.threadId,
          messageId: MessageId.make(`message:launch:queued-setup-${ending}:follow-up`),
          text: "Sent during setup",
          attachments: [],
          mode: "queue",
          createdBy: "user",
          creationSource: "web",
        });
        assert.equal(queued.delivery, "queued");
        if (ending === "fails") {
          yield* Deferred.succeed(allowFetch, undefined);
        } else {
          yield* threads.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("command:launch:queued-setup-interrupt"),
            threadId: launched.threadId,
            runId: launched.projection.runs[0]!.id,
          });
        }

        yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" && stored.event.payload.queueHeld === true,
          ),
          Stream.runHead,
        );
        const projection = yield* threads.getThreadProjection(launched.threadId);
        assert.equal(projection.runs.at(-1)?.status, "queued");
        assert.equal(projection.thread.worktreePath, null);

        const firstRunId = launched.projection.runs[0]!.id;
        if (ending === "is stopped again during retry") {
          const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
          const releaseCleanup = yield* tracker.holdWorkspace(launched.threadId);
          const retry = yield* launches
            .retryPreparation({
              commandId: CommandId.make("command:launch:queued-setup-stopped-retry"),
              threadId: launched.threadId,
              runId: firstRunId,
            })
            .pipe(Effect.flip, Effect.forkScoped({ startImmediately: true }));
          yield* threads.dispatch({
            type: "thread.stop",
            commandId: CommandId.make("command:launch:queued-setup-second-stop"),
            threadId: launched.threadId,
          });
          const rejected = yield* Fiber.join(retry);
          yield* releaseCleanup;
          assert.include(String(rejected.cause), "Workspace preparation retry was stopped");
          const stopped = yield* threads.getThreadProjection(launched.threadId);
          assert.equal(stopped.runs[0]?.status, "interrupted");
          assert.isTrue(stopped.runs.at(-1)?.queueHeld);
        }
        yield* launches.retryPreparation({
          commandId: CommandId.make("command:launch:queued-setup-retry"),
          threadId: launched.threadId,
          runId: firstRunId,
        });
        yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
          Stream.filter(
            (stored) =>
              stored.commandId === "command:launch:queued-setup-retry:release" &&
              stored.event.type === "run.updated" &&
              stored.event.payload.id === firstRunId &&
              stored.event.payload.status === "starting",
          ),
          Stream.runHead,
        );
        const retried = yield* threads.getThreadProjection(launched.threadId);
        assert.isNotNull(retried.thread.worktreePath);
        assert.equal(retried.runs[0]?.id, firstRunId);
        assert.equal(retried.runs.at(-1)?.queueHeld, false);
        const shell = yield* threads.getShellSnapshot({ threadIds: [launched.threadId] });
        assert.isFalse(shell.threads[0]?.latestRunStopRequested);
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect.each(["failed", "interrupted"] as const)(
  "holds every message that arrives after the setup %s without a worktree",
  (ending) => {
    let fetchEntered: Deferred.Deferred<void> | null = null;
    const harness = makeHarness({
      fetchWorktreeBaseCommit: () =>
        ending === "interrupted"
          ? Deferred.succeed(fetchEntered!, undefined).pipe(Effect.andThen(Effect.never))
          : Effect.fail(
              new GitCommandError({
                operation: "GitVcsDriver.fetchRemote",
                command: "git",
                cwd: project.workspaceRoot,
                detail: "Git could not reach the remote.",
                exitCode: 128,
              }),
            ),
    });
    return Effect.gen(function* () {
      fetchEntered = yield* Deferred.make<void>();
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const launched = yield* launches.launch(
        launchInput({
          command: `command:launch:late-queued-follow-up-${ending}`,
          thread: `thread:launch:late-queued-follow-up-${ending}`,
          message: "First message",
          workspace: { type: "worktree", baseRef: "main", startFromOrigin: true },
        }),
      );
      if (ending === "interrupted") {
        yield* Deferred.await(fetchEntered);
        yield* threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("command:launch:late-queued-follow-up:interrupt"),
          threadId: launched.threadId,
          runId: launched.projection.runs[0]!.id,
        });
      }
      yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
        Stream.filter(
          (stored) => stored.event.type === "run.updated" && stored.event.payload.status === ending,
        ),
        Stream.runHead,
      );

      const queued = yield* threads.sendToThread({
        scope: { person: null, purpose: "control" },
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:send`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:send`),
        text: "Sent during setup",
        attachments: [],
        mode: "queue",
        createdBy: "user",
        creationSource: "web",
      });
      assert.equal(queued.delivery, "queued");
      const projection = yield* threads.getThreadProjection(launched.threadId);
      const held = projection.runs.at(-1)!;
      assert.equal(held.status, "queued");
      assert.equal(held.queueHeld, true);

      // A message sent fresh after the setup ended waits behind it too, rather
      // than starting in the project checkout with no worktree.
      const sentAfter = yield* threads.sendToThread({
        scope: { person: null, purpose: "control" },
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:start`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:start`),
        text: "Sent after setup",
        attachments: [],
        mode: "auto",
        createdBy: "user",
        creationSource: "web",
      });
      assert.equal(sentAfter.delivery, "queued");
      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:wake`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:wake`),
        text: "Background task completed.",
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "provider",
      });
      const wake = (yield* threads.getThreadProjection(launched.threadId)).runs.at(-1)!;
      assert.equal(wake.status, "queued");
      assert.isTrue(wake.queueHeld);

      const sentAgain = yield* threads.sendToThread({
        scope: { person: null, purpose: "control" },
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:again`),
        threadId: launched.threadId,
        messageId: MessageId.make(`message:launch:late-queued-follow-up-${ending}:again`),
        text: "Sent after that",
        attachments: [],
        mode: "auto",
        createdBy: "user",
        creationSource: "web",
      });
      assert.equal(sentAgain.delivery, "queued");
      const after = yield* threads.getThreadProjection(launched.threadId);
      assert.isTrue(after.runs.find((run) => run.id === held.id)?.queueHeld);
      assert.deepStrictEqual(
        after.runs.slice(1).map((run) => [run.status, run.queueHeld === true]),
        [
          ["queued", true],
          ["queued", true],
          ["queued", true],
          ["queued", true],
        ],
      );
      assert.equal(after.thread.worktreePath, null);

      yield* threads.dispatch({
        type: "thread.settle",
        commandId: CommandId.make(`command:launch:late-queued-follow-up-${ending}:settle`),
        threadId: launched.threadId,
      });
      const settled = yield* threads.getThreadProjection(launched.threadId);
      assert.isNotNull(settled.thread.settledAt);
      assert.deepInclude(
        settled.runs.find((run) => run.id === held.id),
        { status: "queued", queueHeld: true },
      );
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect("gives a thread's files up only for the settlement and the state that was read", () => {
  // Catches: a repeated settle moving `settledAt` or the thread in the list, a pin or a change since
  // the snapshot that is overridden, a person's own closing that is flagged, and a flag that stays.
  const harness = makeHarness();
  return Effect.gen(function* () {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const sink = yield* EventSink.EventSinkV2;
    let step = 0;
    const commandId = () => CommandId.make(`command:discard-files:${++step}`);
    const open = Effect.fn(function* (name: string) {
      const threadId = ThreadId.make(`thread:discard-files:${name}`);
      yield* threads.dispatch({
        type: "thread.create",
        commandId: commandId(),
        threadId,
        projectId: project.id,
        title: name,
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        workspaceRoot: "/repo",
        createdBy: "user",
        creationSource: "web",
      });
      return {
        read: threads.getThreadProjection(threadId).pipe(Effect.map(({ thread }) => thread)),
        sequence: sink.latestSequence({ threadId }),
        settle: (snapshotSequence?: number) =>
          threads.dispatch({
            type: "thread.settle",
            commandId: commandId(),
            threadId,
            onlyIfIdle: true,
            ...(snapshotSequence !== undefined && { discardFiles: { snapshotSequence } }),
          }),
        unsettle: threads.dispatch({
          type: "thread.unsettle",
          commandId: commandId(),
          threadId,
          reason: "user",
        }),
        pin: (personSubject?: string) =>
          threads.dispatch({
            type: "thread.pin",
            commandId: commandId(),
            threadId,
            ...(personSubject && { personSubject }),
          }),
        rename: threads.dispatch({
          type: "thread.metadata.update",
          commandId: commandId(),
          threadId,
          title: "Renamed",
        }),
      };
    });
    const refused = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.exit(effect).pipe(Effect.map((exit) => assert.isTrue(Exit.isFailure(exit))));

    const given = yield* open("given");
    yield* given.settle();
    const plain = yield* given.read;
    assert.isUndefined(plain.discardFilesAt);
    yield* given.settle(yield* given.sequence);
    assert.deepStrictEqual(yield* given.read, { ...plain, discardFilesAt: plain.settledAt! });
    yield* given.unsettle;
    yield* given.settle();
    const again = yield* given.read;
    assert.isUndefined(again.discardFilesAt);
    // Closed again by the person: that closing is not the caller's to flag.
    yield* refused(given.settle(yield* given.sequence));
    assert.deepStrictEqual(yield* given.read, again);

    // The thread changed between the caller's look and its settle.
    const changed = yield* open("changed");
    const seen = yield* changed.sequence;
    yield* changed.rename;
    yield* refused(changed.settle(seen));
    assert.isNull((yield* changed.read).settledAt);
    yield* changed.settle(yield* changed.sequence);
    const flagged = yield* changed.read;
    assert.deepStrictEqual(flagged.discardFilesAt, flagged.settledAt!);

    for (const person of [undefined, "guest"]) {
      const pinned = yield* open(`pinned-${person}`);
      yield* pinned.pin(person);
      const before = yield* pinned.read;
      yield* refused(pinned.settle(yield* pinned.sequence));
      assert.deepStrictEqual(yield* pinned.read, before);
    }
  }).pipe(Effect.provide(harness.layer));
});

it.effect("keeps the first message from starting during blocking worktree setup", () =>
  Effect.gen(function* () {
    const setupStarted = yield* Deferred.make<void>();
    const finishSetup = yield* Deferred.make<void>();
    const harness = makeHarness({
      runSetup: ({ worktreePath, waitForCompletion }) =>
        Effect.gen(function* () {
          assert.isTrue(waitForCompletion);
          yield* Deferred.succeed(setupStarted, undefined);
          yield* Deferred.await(finishSetup);
          return {
            status: "completed",
            scriptId: "prepare",
            scriptName: "Prepare",
            scriptCommand: "node setup.cjs",
            terminalId: "prepare-terminal",
            cwd: worktreePath,
            async: false,
          } as const;
        }),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { threadId } = yield* launches.launch({
        ...launchInput({
          command: "command:launch:empty-worktree",
          thread: "thread:launch:empty-worktree",
          workspace: { type: "worktree", baseRef: "main" },
        }),
        createdBy: "agent",
        creationSource: "mcp",
      });
      yield* Deferred.await(setupStarted);
      const send = (attempt: string) =>
        threads.sendToThread({
          commandId: CommandId.make(`command:launch:empty-worktree:${attempt}`),
          scope: { person: null, purpose: "control" },
          threadId,
          messageId: MessageId.make(`message:launch:empty-worktree:${attempt}`),
          text: "Use the files prepared by setup",
          attachments: [],
          mode: "queue",
          createdBy: "agent",
          creationSource: "mcp",
        });
      assert.isTrue(Exit.isFailure(yield* Effect.exit(send("during-setup"))));
      assert.deepEqual((yield* threads.getThreadProjection(threadId)).runs, []);

      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      yield* Deferred.succeed(finishSetup, undefined);
      yield* tracker.awaitWorkspaceRelease(threadId);
      yield* send("after-setup");
      assert.equal((yield* threads.getThreadProjection(threadId)).runs[0]?.status, "starting");
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("finishes an empty worktree launch retried after a server restart", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "empty-worktree-restart-" });
    const databaseLayer = SqlitePersistence.layerFromPath(
      path.join(directory, "statev2.sqlite"),
    ).pipe(Layer.provide(NodeServices.layer));
    const setupStarted = yield* Deferred.make<void>();
    const beforeRestart = makeHarness({
      databaseLayer,
      runSetup: () => Deferred.succeed(setupStarted, undefined).pipe(Effect.andThen(Effect.never)),
    });
    const input = {
      ...launchInput({
        command: "command:launch:empty-worktree-restart",
        thread: "thread:launch:empty-worktree-restart",
        workspace: { type: "worktree", baseRef: "main", branch: "feature/restart" },
      }),
      createdBy: "agent" as const,
      creationSource: "mcp" as const,
    };
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      yield* launches.launch(input);
      yield* Deferred.await(setupStarted);
    }).pipe(Effect.provide(beforeRestart.layer));

    const afterRestart = makeHarness({ databaseLayer });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const retry = yield* launches.launch(input);
      assert.equal(retry.threadId, input.threadId);
      yield* tracker.awaitWorkspaceRelease(retry.threadId);
      assert.isNull(yield* tracker.workspaceFailure(retry.threadId));
      const { thread } = yield* threads.getThreadProjection(retry.threadId);
      assert.equal(thread.worktreePath, "/repo-worktrees/feature");
    }).pipe(Effect.provide(afterRestart.layer));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("does not run a message in the project root after an empty worktree launch fails", () => {
  const harness = makeHarness({
    createWorktree: (input) =>
      Effect.fail(
        new GitCommandError({
          operation: "GitVcsDriver.createWorktree",
          command: "git worktree add",
          cwd: input.cwd,
          detail: "fatal: could not create work tree dir",
          exitCode: 128,
        }),
      ),
  });
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const { threadId } = yield* launches.launch({
      ...launchInput({
        command: "command:launch:empty-worktree-failure",
        thread: "thread:launch:empty-worktree-failure",
        workspace: { type: "worktree", baseRef: "main", branch: "feature/failed" },
      }),
      createdBy: "agent",
      creationSource: "mcp",
    });
    yield* tracker.awaitWorkspaceRelease(threadId);
    const sent = yield* Effect.exit(
      threads.sendToThread({
        commandId: CommandId.make("command:send:empty-worktree-failure"),
        scope: { person: null, purpose: "control" },
        threadId,
        messageId: MessageId.make("message:empty-worktree-failure"),
        text: "Work on the feature",
        attachments: [],
        mode: "queue",
        createdBy: "agent",
        creationSource: "mcp",
      }),
    );
    if (Exit.isFailure(sent)) return;
    const { thread, runs } = yield* threads.getThreadProjection(threadId);
    // The worktree was never made, so the message must not start in the project's own checkout.
    assert.isFalse(
      thread.worktreePath === null && runs.some((run) => run.status === "starting"),
      "the message starts in the project root although its worktree launch failed",
    );
  }).pipe(Effect.provide(harness.layer));
});

it.effect("replays a server-allocated launch", () =>
  Effect.gen(function* () {
    const setupEntered = yield* Deferred.make<void>();
    const allowSetup = yield* Deferred.make<void>();
    const harness = makeHarness({
      runSetup: () =>
        Deferred.succeed(setupEntered, undefined).pipe(
          Effect.andThen(Deferred.await(allowSetup)),
          Effect.as({ status: "no-script" as const }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { threadId: _unusedThreadId, ...rest } = launchInput({
        command: "command:layerLaunch:allocated-retry",
        thread: "unused",
        message: "Only once",
        workspace: { type: "worktree", baseRef: "main" },
      });
      const first = yield* launches.launch(rest);
      // One commit holds the thread and its first run, so no client sees the thread idle between.
      const launchCommits = yield* threads
        .streamStoredEventsFrom({ threadId: first.threadId })
        .pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "thread.created" || stored.event.type === "run.created",
          ),
          Stream.take(2),
          Stream.runCollect,
        );
      assert.deepEqual(
        Array.from(launchCommits, (stored) => stored.commandId),
        [rest.commandId, rest.commandId],
      );
      yield* Deferred.await(setupEntered);
      const retry = yield* launches.launch(rest);
      assert.equal(first.threadId, retry.threadId);
      assert.isFalse(first.resumed);
      assert.isTrue(retry.resumed);
      // Clients drop their pending copy once the thread reaches the message's commit.
      assert.isNumber(first.sequence);
      assert.equal(retry.sequence, first.sequence);
      assert.equal(harness.runSetup.mock.calls.length, 1);
      assert.equal(retry.projection.messages.length, 1);
      assert.equal(retry.projection.runs.length, 1);
      assert.equal(retry.projection.messages[0]?.id, first.projection.messages[0]?.id);
      assert.equal(retry.projection.runs[0]?.id, first.projection.runs[0]?.id);
      yield* Deferred.succeed(allowSetup, undefined);
      yield* threads.streamStoredEventsFrom({ threadId: first.threadId }).pipe(
        Stream.filter(
          (stored) =>
            stored.commandId === CommandId.make(`${rest.commandId}:release`) &&
            stored.event.type === "run.updated",
        ),
        Stream.runHead,
      );
      const settled = yield* launches.launch(rest);
      assert.equal(settled.threadId, first.threadId);
      assert.isTrue(settled.resumed);
      assert.equal(settled.projection.messages[0]?.id, first.projection.messages[0]?.id);
      assert.equal(settled.projection.runs[0]?.id, first.projection.runs[0]?.id);
      assert.equal(harness.runSetup.mock.calls.length, 1);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("replays an accepted launch after the project disables the instance", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const settings = yield* ServerSettings.ServerSettingsService;
    const input = launchInput({
      command: "command:launch:retry-after-disable",
      thread: "thread:launch:retry-after-disable",
      message: "Hello",
    });
    const first = yield* launches.launch(input);

    yield* settings.updateSettings({
      projectSettingsOverrides: {
        [projectId]: { providerInstances: { [modelSelection.instanceId]: { enabled: false } } },
      },
    });

    const retry = yield* launches.launch(input);
    assert.equal(retry.threadId, first.threadId);
    assert.isTrue(retry.resumed);

    const fresh = yield* launches
      .launch(
        launchInput({
          command: "command:launch:fresh-after-disable",
          thread: "thread:launch:fresh-after-disable",
          message: "Hello",
        }),
      )
      .pipe(Effect.flip);
    if (fresh._tag !== "ThreadManagementProviderInstanceDisabledError") {
      assert.fail(`expected ThreadManagementProviderInstanceDisabledError, got ${fresh._tag}`);
    }
  }).pipe(Effect.provide(harness.layer));
});

it.effect("an agent's launch never starts work above the modes it asks for", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    // The first launch, at full access, creates the thread without a message.
    const created = yield* launches.launch(
      launchInput({ command: "command:launch:narrowed-retry", thread: "thread:narrowed" }),
    );
    // The same key comes back from a narrower agent, now carrying a message,
    // as a retry or a concurrent launch that lost the create would.
    const failed = yield* launches
      .launch({
        ...launchInput({
          command: "command:launch:narrowed-retry",
          thread: "thread:narrowed",
          message: "Run this",
        }),
        runtimeMode: "approval-required",
        interactionMode: "plan",
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(Effect.flip);
    if (failed._tag !== "ThreadLaunchError") {
      assert.fail(`expected ThreadLaunchError, got ${failed._tag}`);
    }
    assert.equal(failed.operation, "dispatch-message");
    const projection = yield* threads.getThreadProjection(created.threadId);
    assert.equal(projection.runs.length, 0);
    assert.equal(projection.messages.length, 0);
  }).pipe(Effect.provide(harness.layer));
});

it.effect("bounds concurrent first launches to one thread per command", () =>
  Effect.gen(function* () {
    const setupEntered = yield* Deferred.make<void>();
    const allowSetup = yield* Deferred.make<void>();
    const harness = makeHarness({
      runSetup: () =>
        Deferred.succeed(setupEntered, undefined).pipe(
          Effect.andThen(Deferred.await(allowSetup)),
          Effect.as({ status: "no-script" as const }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { threadId: _unusedThreadId, ...rest } = launchInput({
        command: "command:layerLaunch:concurrent-allocated",
        thread: "unused",
        message: "Race me",
        workspace: { type: "worktree", baseRef: "main" },
      });
      const results = yield* Effect.all(
        [launches.launch(rest).pipe(Effect.exit), launches.launch(rest).pipe(Effect.exit)],
        { concurrency: "unbounded" },
      );
      const winner = results.find(Exit.isSuccess);
      assert.isDefined(winner);
      const threadId = winner!.value.threadId;
      for (const result of results) {
        if (Exit.isSuccess(result)) {
          assert.equal(result.value.threadId, threadId);
          continue;
        }
        const error = Cause.findErrorOption(result.cause).pipe(Option.getOrThrow);
        if (error._tag !== "ThreadLaunchError") {
          assert.fail(`expected ThreadLaunchError, got ${error._tag}`);
        }
        assert.equal(error.operation, "create-thread");
        assert.include(String(error.cause), "cannot be replayed");
        const retried = yield* launches.launch(rest);
        assert.equal(retried.threadId, threadId);
      }
      const projectThreads = yield* threads.listScopedThreads({
        scope: { person: null, purpose: "control" },
        includeSubagents: false,
      });
      assert.equal(projectThreads.length, 1);
      const projection = yield* threads.getThreadProjection(threadId);
      assert.equal(projection.messages.length, 1);
      assert.equal(projection.runs.length, 1);
      yield* Deferred.await(setupEntered);
      assert.equal(harness.runSetup.mock.calls.length, 1);
      yield* Deferred.succeed(allowSetup, undefined);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect(
  "schedules an accepted preparing message exactly once, from its accepted worktree base",
  () =>
    Effect.gen(function* () {
      const setupEntered = yield* Deferred.make<void>();
      const allowSetup = yield* Deferred.make<void>();
      const fetched: Array<string> = [];
      const harness = makeHarness({
        // Preparation fetches the accepted base before pinning it.
        fetchWorktreeBaseCommit: ({ remote }) =>
          Effect.sync(() => {
            fetched.push(remote?.branchName ?? "");
            return fetchedOriginBase;
          }),
        hasCommit: ({ refName }) => Effect.succeed(refName === "main"),
        runSetup: () =>
          Deferred.succeed(setupEntered, undefined).pipe(
            Effect.andThen(Deferred.await(allowSetup)),
            Effect.as({ status: "no-script" as const }),
          ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const input = launchInput({
          command: "command:launch:accepted-before-fork",
          thread: "thread:launch:accepted-before-fork",
          message: "Resume preparation",
          workspace: { type: "worktree", baseRef: "main" },
        });
        const messageId = MessageId.make("message:launch:accepted-before-fork");

        yield* threads.dispatch({
          type: "thread.create",
          commandId: input.commandId,
          threadId: input.threadId,
          projectId: input.projectId,
          title: input.title,
          modelSelection: input.modelSelection,
          runtimeMode: input.runtimeMode,
          interactionMode: input.interactionMode,
          branch: null,
          worktreePath: null,
          workspaceRoot: process.cwd(),
          createdBy: input.createdBy,
          creationSource: input.creationSource,
        });
        yield* threads.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`${input.commandId}:initial-message`),
          threadId: input.threadId,
          messageId,
          text: "Resume preparation",
          attachments: [],
          modelSelection: input.modelSelection,
          dispatchMode: {
            type: "defer_start",
            workspaceStrategy: { type: "worktree", baseRef: "main", startFromOrigin: true },
          },
          createdBy: input.createdBy,
          creationSource: input.creationSource,
        });
        const preparing = yield* threads.getThreadProjection(input.threadId);
        assert.equal(preparing.runs[0]?.status, "preparing");

        const [first, second] = yield* Effect.all(
          [launches.launch(input), launches.launch(input)],
          {
            concurrency: "unbounded",
          },
        );
        yield* Deferred.await(setupEntered);
        assert.isTrue(first.resumed);
        assert.isTrue(second.resumed);
        assert.equal(harness.runSetup.mock.calls.length, 1);
        assert.deepEqual(fetched, ["main"]);
        yield* Deferred.succeed(allowSetup, undefined);
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect("prepares a launch whose caller goes away after its first message commits", () =>
  Effect.gen(function* () {
    const messageCommitted = yield* Deferred.make<void>();
    const finishDispatch = yield* Deferred.make<void>();
    const setupEntered = yield* Deferred.make<void>();
    const harness = makeHarness({
      runSetup: () =>
        Deferred.succeed(setupEntered, undefined).pipe(Effect.as({ status: "no-script" as const })),
      dispatch: (command, dispatch) =>
        dispatch(command).pipe(
          Effect.tap((result) =>
            result.storedEvents.some((stored) => stored.event.type === "run.created")
              ? Deferred.succeed(messageCommitted, undefined).pipe(
                  Effect.andThen(Deferred.await(finishDispatch)),
                )
              : Effect.void,
          ),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const launch = yield* Effect.forkChild(
        launches.launch(
          launchInput({
            command: "command:launch:caller-gone",
            thread: "thread:launch:caller-gone",
            message: "Prepare without the caller",
            workspace: { type: "worktree", baseRef: "main" },
          }),
        ),
      );
      yield* Deferred.await(messageCommitted);
      yield* Effect.sync(() => launch.interruptUnsafe());
      yield* Deferred.succeed(finishDispatch, undefined);
      yield* Fiber.await(launch);
      yield* Deferred.await(setupEntered);
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("creates a strong provider-thread mapping for an imported native session", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const input = {
      ...launchInput({
        command: "command:layerLaunch:imported-native-session",
        thread: "thread:layerLaunch:imported-native-session",
      }),
      importedNativeThread: {
        ref: {
          driver: ProviderDriverKind.make("codex"),
          nativeId: "native-session-42",
          strength: "strong" as const,
        },
        metadata: {
          title: "Native session",
          updatedAt: "2026-08-23T00:00:00Z",
        },
      },
    };

    const launched = yield* launches.launch(input);

    assert.deepInclude(launched.projection.providerThreads[0], {
      id: IdAllocator.derive.providerThread({
        driver: input.importedNativeThread.ref.driver,
        providerInstanceId: modelSelection.instanceId,
        nativeThreadId: input.importedNativeThread.ref.nativeId,
      }),
      driver: input.importedNativeThread.ref.driver,
      providerInstanceId: modelSelection.instanceId,
      appThreadId: input.threadId,
      nativeThreadRef: input.importedNativeThread.ref,
      status: "not_loaded",
      nativeMetadata: input.importedNativeThread.metadata,
    });
    assert.equal(
      launched.projection.thread.activeProviderThreadId,
      launched.projection.providerThreads[0]?.id,
    );
  }).pipe(Effect.provide(harness.layer));
});

// A live file used to put the provider's local path in the public answer and every later read.
it.effect.each(["isolated", "ordinary", "message"])(
  "keeps live files provider-only and starts fresh message answers with their question (%s)",
  (mode) => {
    const isolated = mode !== "ordinary";
    const harness = makeHarness();
    const respondToRuntimeRequest: ProviderAdapter.ProviderAdapterSessionRuntime["respondToRuntimeRequest"] =
      vi.fn(() => Effect.void);
    const runtime = Layer.fresh(RuntimeRequest.layer).pipe(
      Layer.provide(
        Layer.mock(ProviderSessionManagerV2)({
          get: () =>
            Effect.succeed(
              Option.some({
                respondToRuntimeRequest,
              } as ProviderAdapter.ProviderAdapterSessionRuntime),
            ),
        }),
      ),
      Layer.provideMerge(harness.layer),
    );
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const { threadId } = yield* launches.launch({
        ...launchInput({ command: "create", thread: "question-thread" }),
        ...(isolated
          ? { applicationAgent: { agentId: "example", sessionId: "installation" } }
          : {}),
      });
      const now = yield* DateTime.now;
      const requestId = RuntimeRequestId.make("request");
      const nodeId = NodeId.make("node");
      const providerSessionId = ProviderSessionId.make("session");
      const base = { threadId, occurredAt: now };
      yield* store.apply({
        ...base,
        id: EventId.make("session"),
        type: "provider-session.attached",
        payload: {
          id: providerSessionId,
          driver: adapter.driver,
          providerInstanceId: modelSelection.instanceId,
          model: modelSelection.model,
          capabilities: CodexProviderCapabilities,
          cwd: "/repo",
          status: "ready",
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
      });
      yield* store.apply({
        ...base,
        id: EventId.make("request"),
        type: "runtime-request.updated",
        payload: {
          id: requestId,
          nodeId,
          kind: "user_input",
          status: "pending",
          nativeRequestRef: null,
          providerTurnId: null,
          responseCapability:
            mode === "message" ? { type: "message" } : { type: "live", providerSessionId },
          createdAt: now,
          resolvedAt: null,
        },
      });
      yield* store.apply({
        ...base,
        id: EventId.make("question"),
        type: "turn-item.updated",
        payload: {
          id: TurnItemId.make("question"),
          type: "user_input_request",
          requestId,
          threadId,
          nodeId,
          questions: [{ id: "card", header: "Card", question: "Which card?", options: [] }],
          runId: null,
          providerTurnId: null,
          providerThreadId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "waiting",
          title: null,
          startedAt: now,
          completedAt: null,
          updatedAt: now,
        },
      });
      const { attachmentsDir } = yield* ServerConfig.ServerConfig;
      const fs = yield* FileSystem.FileSystem;
      const text = 'Żółty "abc"\nsecond line';
      const bytes = new TextEncoder().encode(text);
      const attachment = {
        id: ChatAttachmentId.make(createPendingAttachmentId("txt")),
        type: "file" as const,
        name: "karta.txt",
        mimeType: "text/plain",
        sizeBytes: bytes.length,
      };
      const pending = resolveAttachmentPath({ attachmentsDir, attachment })!;
      yield* fs.makeDirectory(attachmentsDir, { recursive: true });
      const command = {
        type: "runtime-request.respond",
        threadId,
        requestId,
        commandId: CommandId.make("reply"),
        answers: { card: "This one" },
        freshContext: true,
        ...(mode === "message"
          ? {
              createdBy: "agent" as const,
              creationSource: "mcp" as const,
              ...messageSender(
                {
                  environmentId: EnvironmentId.make("home"),
                  client: {
                    linked: true,
                    sessionId: "peer",
                    label: "Other",
                    access: "full-access",
                    senderThread: {
                      environmentId: EnvironmentId.make("other"),
                      threadId: ThreadId.make("source"),
                      title: "Remote",
                    },
                  },
                },
                undefined,
              ),
            }
          : { createdBy: "user" as const }),
        attachmentsByQuestionId: { card: [attachment] },
      } as const;
      if (mode === "isolated") {
        // Invalid UTF-8 must leave the question open for a corrected answer.
        yield* fs.writeFile(pending, new Uint8Array(bytes.length).fill(255));
        const error = yield* dispatchIntakeCommand(command).pipe(Effect.flip);
        assert.match(error.message, /UTF-8/);
        assert.equal((yield* store.getRuntimeRequest(threadId, requestId))?.status, "pending");
      }
      yield* fs.writeFile(pending, bytes);
      const { storedEvents } = yield* dispatchIntakeCommand(command);
      const projection = projectThreadProjectionForWire(
        yield* threads.getThreadProjection(threadId),
      );
      const question = projection.turnItems.find((item) => item.type === "user_input_request");
      const saved = question?.questionAnswer?.attachmentsByQuestionId.card?.[0];
      assert.isDefined(saved);
      assert.notEqual(saved.id, attachment.id);
      assert.equal(saved.name, attachment.name);
      assert.deepEqual(question?.questionAnswer?.answers, command.answers);
      assert.deepEqual(projection.runtimeRequests[0]?.answers, command.answers);
      assert.equal(projection.messages[0]?.text, "Which card?\nThis one");
      if (mode === "message") {
        // An answer by message used to lose its linked sender and arrive as the owner.
        assert.equal(projection.messages[0]?.createdBy, "agent");
        assert.equal(projection.messages[0]?.linkedSender?.threadId, "source");
        assert.equal(
          (yield* threads.getThreadProjection(threadId)).messages[0]?.context?.senderLinkId,
          "peer",
        );
        assert.isUndefined(projection.messages[0]?.context?.senderLinkId);
        // A message answer could reuse a session that changed while the question was open.
        assert.isTrue(projection.runs[0]?.freshContext);
        assert.equal(projection.runs[0]?.userMessageId, projection.messages[0]?.id);
        return;
      }
      const [effect] = yield* (yield* EffectOutbox.EffectOutboxV2).listByCommandId(
        command.commandId,
      );
      assert(effect?.request.type === "runtime-request.respond");
      const wire = storedEvents
        .map(projectStoredEventForWire)
        .find(
          ({ event }) =>
            event.type === "turn-item.updated" && event.payload.type === "user_input_request",
        );
      assert.deepEqual(wire?.event.payload, question);
      const publicData = JSON.stringify([storedEvents, projection, effect.request]);
      assert.notInclude(publicData, attachmentsDir);
      assert.notInclude(publicData, "second line");
      assert.isDefined(effect.request.answers);
      yield* (yield* RuntimeRequest.RuntimeRequestServiceV2).respond({
        threadId,
        providerSessionId,
        requestId,
        answers: effect.request.answers,
      });
      const answer = vi.mocked(respondToRuntimeRequest).mock.calls[0]?.[0].answers?.card;
      assert.isString(answer);
      const path = resolveAttachmentPath({ attachmentsDir, attachment: saved })!;
      if (isolated) {
        assert.include(answer, JSON.stringify({ name: attachment.name, text }));
        assert.notInclude(answer, attachmentsDir);
      } else {
        assert.include(answer, path);
        assert.equal(yield* fs.readFileString(path), text);
      }
    }).pipe(
      Effect.provide(runtime),
      Effect.provide(DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer))),
    );
  },
);

it.effect("shared intake preserves durable attachment bytes after a lost launch result", () => {
  const harness = makeHarness();
  const layerFiles = ServerConfig.layerTest(process.cwd(), { prefix: "t3-message-intake-" }).pipe(
    Layer.provideMerge(DocumentText.layer.pipe(Layer.provideMerge(NodeServices.layer))),
  );
  return Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const pendingId = createPendingAttachmentId();
    assert.isNotNull(pendingId);
    const attachment: ChatAttachment = {
      type: "image",
      id: ChatAttachmentId.make(pendingId),
      name: "image.png",
      mimeType: "image/png",
      sizeBytes: 4,
    };
    const pendingPath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment,
    });
    assert.isNotNull(pendingPath);
    yield* fs.makeDirectory(config.attachmentsDir, { recursive: true });
    yield* fs.writeFile(pendingPath, new Uint8Array([1, 2, 3, 4]));
    const input = {
      ...launchInput({ command: "intake-launch", thread: "intake-thread" }),
      initialMessage: {
        messageId: MessageId.make("intake-first"),
        text: "First [file](t3-context://v1/file/intake-file)",
        context: {
          version: 1 as const,
          records: [
            {
              version: 1 as const,
              contextId: ComposerContextId.make("intake-file"),
              kind: "file" as const,
              label: attachment.name,
              attachmentId: attachment.id,
              name: attachment.name,
              mimeType: attachment.mimeType,
              sizeBytes: attachment.sizeBytes,
            },
          ],
        },
        attachments: [attachment],
      },
    };
    const failed = yield* ThreadMessageIntake.launchThread(input).pipe(
      Effect.provideService(ThreadLaunch.ThreadLaunchService, {
        launch: (request) =>
          launches.launch(request).pipe(
            Effect.andThen(
              new ThreadLaunch.ThreadLaunchError({
                operation: "create-thread",
                commandId: request.commandId,
                projectId,
                cause: "lost result after acceptance",
              }),
            ),
          ),
        checkWorktreeBase: launches.checkWorktreeBase,
        isNonGitProject: launches.isNonGitProject,
        prepareWorktreeForAttachment: launches.prepareWorktreeForAttachment,
        childWorktreeRepositories: launches.childWorktreeRepositories,
        resolveClientWorkspaceStrategy: launches.resolveClientWorkspaceStrategy,
        retryPreparation: launches.retryPreparation,
        prepareRun: launches.prepareRun,
      }),
      Effect.flip,
    );
    assert.equal(failed._tag, "ThreadLaunchError");
    const accepted = yield* threads.getThreadProjection(input.threadId);
    const stored = accepted.messages.find(
      (message) => message.id === input.initialMessage.messageId,
    );
    assert.isDefined(stored);
    assert.notEqual(stored.attachments[0]?.id, attachment.id);
    const record = stored.context?.records[0];
    assert.isDefined(record);
    assert.equal((record as { attachmentId: string }).attachmentId, stored.attachments[0]?.id);
    const userItem = accepted.turnItems.find(
      (item) => item.type === "user_message" && item.messageId === stored.id,
    );
    assert.ok(userItem?.type === "user_message");
    assert.deepEqual(userItem.context, stored.context);
    const storedPath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: stored.attachments[0]!,
    });
    assert.isNotNull(storedPath);
    assert.deepEqual(yield* fs.readFile(storedPath), new Uint8Array([1, 2, 3, 4]));
    assert.deepEqual(yield* fs.readFile(pendingPath), new Uint8Array([1, 2, 3, 4]));

    const replayed = yield* ThreadMessageIntake.launchThread(input);
    assert.equal(replayed.projection.messages[0]?.id, stored.id);
    assert.deepEqual(replayed.projection.messages[0]?.attachments, stored.attachments);
    const claimedFiles = Effect.map(fs.readDirectory(config.attachmentsDir), (files) =>
      files.filter((name) => !name.startsWith("pending-")),
    );
    assert.equal((yield* claimedFiles).length, 1);

    const duplicate = yield* ThreadMessageIntake.launchThread({
      ...input,
      commandId: CommandId.make("intake-duplicate-create"),
      initialMessage: { ...input.initialMessage, messageId: MessageId.make("intake-duplicate") },
    }).pipe(Effect.result);
    assert.ok(Result.isFailure(duplicate));
    assert.ok(duplicate.failure._tag === "ThreadLaunchError");
    assert.equal(duplicate.failure.operation, "create-thread");
    assert.propertyVal(duplicate.failure.cause, "_tag", "OrchestratorThreadAlreadyExistsError");
    assert.equal((yield* claimedFiles).length, 1);
    assert.deepEqual(yield* fs.readFile(storedPath), new Uint8Array([1, 2, 3, 4]));
    assert.deepEqual(yield* fs.readFile(pendingPath), new Uint8Array([1, 2, 3, 4]));

    const missingProject = yield* ThreadMessageIntake.launchThread({
      ...input,
      commandId: CommandId.make("intake-no-project"),
      projectId: ProjectId.make("missing-project"),
    }).pipe(Effect.flip);
    assert.equal(missingProject._tag, "ThreadLaunchError");
    assert.equal((yield* claimedFiles).length, 1);
    const missingThread = yield* dispatchIntakeCommand({
      type: "message.dispatch",
      commandId: CommandId.make("intake-no-thread"),
      threadId: ThreadId.make("missing-thread"),
      messageId: MessageId.make("intake-missing"),
      text: "Missing",
      attachments: [attachment],
      dispatchMode: { type: "start_immediately" },
      createdBy: "user",
      creationSource: "web",
    }).pipe(Effect.flip);
    assert.equal(missingThread._tag, "OrchestratorProjectionError");
    assert.equal((yield* claimedFiles).length, 1);

    const dispatch = dispatchIntakeCommand({
      type: "message.dispatch",
      commandId: CommandId.make("intake-dispatch"),
      threadId: input.threadId,
      messageId: MessageId.make("intake-second"),
      text: "Second",
      attachments: [attachment],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });
    yield* dispatch;
    yield* dispatch;
    const queuedProjection = yield* threads.getThreadProjection(input.threadId);
    const queuedRun = queuedProjection.runs.find(
      (run) => run.userMessageId === MessageId.make("intake-second"),
    );
    assert.isDefined(queuedRun);
    assert.equal(queuedRun.status, "queued");
    const queuedMessage = queuedProjection.messages.find(
      (message) => message.id === queuedRun.userMessageId,
    );
    assert.isDefined(queuedMessage);
    const file: ChatAttachment = {
      type: "file",
      id: ChatAttachmentId.make(createPendingAttachmentId("pdf")),
      name: "queued.pdf",
      mimeType: "application/pdf",
      sizeBytes: 4,
    };
    const filePath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: file,
    });
    assert.isNotNull(filePath);
    yield* fs.writeFile(filePath, new Uint8Array([5, 6, 7, 8]));
    const edit = dispatchIntakeCommand({
      type: "queued-run.edit",
      commandId: CommandId.make("intake-edit"),
      threadId: input.threadId,
      runId: queuedRun.id,
      text: "Edited with a file",
      attachments: [...queuedMessage.attachments, file],
    });
    yield* edit;
    yield* edit;
    const editedProjection = yield* threads.getThreadProjection(input.threadId);
    const editedMessage = editedProjection.messages.find(
      (message) => message.id === queuedRun.userMessageId,
    );
    assert.isDefined(editedMessage);
    assert.equal(editedMessage.attachments.length, 2);
    assert.deepEqual(editedMessage.attachments[0], queuedMessage.attachments[0]);
    assert.notEqual(editedMessage.attachments[1]?.id, file.id);
    const durableFilePath = resolveAttachmentPath({
      attachmentsDir: config.attachmentsDir,
      attachment: editedMessage.attachments[1]!,
    });
    assert.isNotNull(durableFilePath);
    assert.deepEqual(yield* fs.readFile(durableFilePath), new Uint8Array([5, 6, 7, 8]));
    assert.deepEqual(yield* fs.readFile(filePath), new Uint8Array([5, 6, 7, 8]));
    const beforeRejectedEdit = (yield* claimedFiles).length;
    const rejectedEdit = yield* dispatchIntakeCommand({
      type: "queued-run.edit",
      commandId: CommandId.make("intake-edit-rejected"),
      threadId: input.threadId,
      runId: queuedRun.id,
      text: "",
      attachments: [file],
    }).pipe(Effect.flip);
    assert.equal(rejectedEdit._tag, "OrchestratorCommandRejectedError");
    assert.equal((yield* claimedFiles).length, beforeRejectedEdit);
    assert.deepEqual(yield* fs.readFile(filePath), new Uint8Array([5, 6, 7, 8]));
    const sendAttachments = yield* ThreadMessageIntake.makeAttachmentSender;
    const send = sendAttachments({
      retryable: false,
      commandId: CommandId.make("intake-send"),
      scope: { person: null, purpose: "control" },
      threadId: input.threadId,
      messageId: MessageId.make("intake-third"),
      text: "Third",
      attachments: [attachment],
      mode: "queue",
      createdBy: "agent",
      creationSource: "mcp",
    });
    yield* send;
    yield* send;
    assert.equal((yield* claimedFiles).length, 4);
    const final = yield* threads.getThreadProjection(input.threadId);
    assert.equal(final.messages.length, 3);
    for (const message of final.messages) {
      const path = resolveAttachmentPath({
        attachmentsDir: config.attachmentsDir,
        attachment: message.attachments[0]!,
      });
      assert.isNotNull(path);
      assert.deepEqual(yield* fs.readFile(path), new Uint8Array([1, 2, 3, 4]));
    }
  }).pipe(Effect.provide(Layer.mergeAll(harness.layer, layerFiles)));
});

it.effect("cancels tracked setup before provider work is released", () =>
  Effect.gen(function* () {
    const entered = yield* Deferred.make<void>();
    const renamed = yield* Deferred.make<void>();
    const harness = makeHarness({
      renameBranch: (input) =>
        Deferred.succeed(renamed, undefined).pipe(Effect.as({ branch: input.newBranch })),
      runSetup: () =>
        Deferred.await(renamed).pipe(
          Effect.andThen(Deferred.succeed(entered, undefined)),
          Effect.andThen(Effect.never),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const input = launchInput({
        command: "layerLaunch:cancel-tracked",
        thread: "thread:cancel-tracked",
        message: "Start",
        workspace: { type: "worktree", baseRef: "main" },
      });
      const launched = yield* launches.launch(input);
      yield* Deferred.await(entered);
      assert.equal((yield* tracker.get(launched.threadId))?.phase, "running");
      assert.isTrue(yield* tracker.cancel(launched.threadId));
      assert.equal((yield* tracker.get(launched.threadId))?.phase, "cancelled");
      const projection = yield* threads.getThreadProjection(launched.threadId);
      assert.equal(projection.runs[0]?.status, "failed");
      assert.isNull(projection.thread.worktreePath);
      assert.isNull(projection.thread.workspaceRoot);
      assert.equal(harness.removeWorktree.mock.calls.length, 1);
      assert.deepEqual(harness.deleteLocalBranch.mock.calls[0]?.[0], {
        cwd: "/repo",
        refName: "generated-branch",
        force: true,
      });
      assert.isEmpty(yield* outbox.listByCommandId(CommandId.make(`${input.commandId}:release`)));
    }).pipe(Effect.provide(harness.layer));
  }),
);

// A project whose approved layout command leaves a line in `ran` each time it runs.
const withLayoutProject = <A, E>(
  test: (context: {
    readonly ran: Effect.Effect<string>;
    readonly harness: ReturnType<typeof makeHarness>;
  }) => Effect.Effect<A, E, Layer.Success<ReturnType<typeof makeHarness>["layer"]>>,
  options: Omit<HarnessOptions, "taskFolders"> = {},
) => {
  const state: TaskFoldersTestState = { workspaceRoot: "/unset", trackedFolders: [], thread: null };
  const layerGit = GitVcsDriver.layer.pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-layout-" })),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  const layerTaskFolders = layerTaskFoldersWithGit(state).pipe(
    Layer.provide(layerGit),
    Layer.orDie,
  );
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const git = yield* GitVcsDriver.GitVcsDriver;
    const tmp = yield* fileSystem.realPath(
      yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-launch-layout-" }),
    );
    const shop = path.join(tmp, "shop");
    const ran = path.join(tmp, "ran");
    yield* fileSystem.makeDirectory(shop);
    for (const args of [
      ["init", "-b", "main"],
      ["config", "user.email", "launch@example.test"],
      ["config", "user.name", "Launch"],
      ["commit", "--allow-empty", "-m", "initial"],
    ]) {
      yield* git.execute({ operation: "launch-test", cwd: shop, args });
    }
    yield* fileSystem.writeFileString(
      path.join(shop, "t3.json"),
      JSON.stringify({
        worktreeLayout: {
          create: `echo create >> "${ran}" && git worktree add -q -b "$SESZAT_WORKTREE_BRANCH" "$SESZAT_WORKTREE_PROJECT_PATH"`,
        },
      }),
    );
    state.workspaceRoot = shop;
    yield* Effect.gen(function* () {
      yield* approveLayoutCommands;
      // The one service the approval was recorded with, not a second one with its own records.
      const harness = makeHarness({
        ...options,
        taskFolders: Layer.succeed(TaskFolders.TaskFolders, yield* TaskFolders.TaskFolders),
      });
      return yield* test({
        ran: fileSystem.readFileString(ran).pipe(Effect.orElseSucceed(() => "")),
        harness,
      }).pipe(Effect.provide(harness.layer));
    }).pipe(Effect.provide(layerTaskFolders));
  }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, layerGit)), Effect.scoped);
};

it.live(
  "a thread started through a link below full access gets no worktree from a project's layout command",
  () =>
    withLayoutProject(({ ran }) =>
      Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const launch = Effect.fnUntraced(function* (
          name: string,
          access: "full-access" | "auto-accept-edits",
        ) {
          const launched = yield* launches.launch({
            ...launchInput({
              command: `launch:${name}`,
              thread: `thread:${name}`,
              message: "Start",
              workspace: { type: "worktree", baseRef: "main", branch: `feature/${name}` },
            }),
            createdBy: "agent",
            creationSource: "mcp",
            linkOrigin: { sessionId: "mcp-session:linked", label: "Linked laptop", access },
          });
          return yield* preparationSettled(launched.threadId);
        });

        const limited = yield* launch("limited", "auto-accept-edits");
        assert.equal(limited.runs[0]?.status, "failed");
        assert.isNull(limited.thread.worktreePath);
        assert.equal(yield* ran, "");

        // Preparing the same run again reads the link from the thread, not from a request.
        const threads = yield* ThreadManagement.ThreadManagementService;
        yield* launches.retryPreparation({
          commandId: CommandId.make("launch:limited:retry"),
          threadId: limited.thread.id,
          runId: limited.runs[0]!.id,
        });
        yield* threads.streamStoredEventsFrom({ threadId: limited.thread.id }).pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" &&
              (stored.commandId?.endsWith(":release") === true ||
                stored.event.payload.status === "failed"),
          ),
          Stream.take(2),
          Stream.runDrain,
        );
        assert.equal(yield* ran, "");

        // A first message sent into an empty thread the link started names no link; the
        // thread's own link still decides.
        const emptyThreadId = ThreadId.make("thread:limited-empty");
        yield* threads.dispatch({
          type: "thread.create",
          commandId: CommandId.make("launch:limited-empty:create"),
          threadId: emptyThreadId,
          projectId,
          title: "Linked",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          workspaceRoot: "/repo",
          createdBy: "agent",
          creationSource: "mcp",
          linkOrigin: {
            sessionId: "mcp-session:linked",
            label: "Linked laptop",
            access: "auto-accept-edits",
          },
        });
        yield* launches.launch({
          ...launchInput({
            command: "launch:limited-empty",
            thread: emptyThreadId,
            message: "Start",
            workspace: { type: "worktree", baseRef: "main", branch: "feature/limited-empty" },
          }),
          reuseExistingThread: true,
        });
        const reused = yield* preparationSettled(emptyThreadId);
        assert.equal(reused.runs[0]?.status, "failed");
        assert.isNull(reused.thread.worktreePath);
        assert.equal(yield* ran, "");

        const full = yield* launch("full", "full-access");
        assert.equal(full.runs[0]?.status, "starting");
        assert.equal(yield* ran, "create\n");
      }),
    ),
);

it.live(
  "an agent's launch runs a project's approved layout command only when the thread that asked is in Full access",
  () =>
    withLayoutProject(({ ran }) =>
      Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const asker = Effect.fnUntraced(function* (
          name: string,
          runtimeMode: "full-access" | "auto",
        ) {
          const threadId = ThreadId.make(`thread:asker-${name}`);
          yield* threads.dispatch({
            type: "thread.create",
            commandId: CommandId.make(`asker:${name}`),
            threadId,
            projectId,
            title: "Asker",
            modelSelection,
            runtimeMode,
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            workspaceRoot: "/repo",
            createdBy: "user",
            creationSource: "web",
          });
          return threadId;
        });
        const launch = Effect.fnUntraced(function* (
          name: string,
          runtimeMode: "full-access" | "auto",
          senderThreadId?: ThreadId,
        ) {
          const input = launchInput({
            command: `launch:${name}`,
            thread: `thread:${name}`,
            message: "Start",
            workspace: { type: "worktree", baseRef: "main", branch: `feature/${name}` },
          });
          const launched = yield* launches.launch({
            ...input,
            runtimeMode,
            initialMessage: {
              ...input.initialMessage!,
              ...(senderThreadId === undefined ? {} : { senderThreadId }),
            },
            createdBy: "agent",
            creationSource: "mcp",
          });
          return yield* preparationSettled(launched.threadId);
        });

        // No thread asked, so the new thread's own modes stand in for whoever did.
        const unnamed = yield* launch("unnamed", "auto");
        assert.equal(unnamed.runs[0]?.status, "failed");
        assert.isNull(unnamed.thread.worktreePath);
        assert.equal(yield* ran, "");

        // The thread that asked decides, whatever modes it gave the new one.
        const below = yield* launch("below", "full-access", yield* asker("below", "auto"));
        assert.equal(below.runs[0]?.status, "failed");
        assert.equal(yield* ran, "");

        // Preparing the run again is still that thread's request.
        yield* launches.retryPreparation({
          commandId: CommandId.make("launch:below:retry"),
          threadId: below.thread.id,
          runId: below.runs[0]!.id,
        });
        yield* threads.streamStoredEventsFrom({ threadId: below.thread.id }).pipe(
          Stream.filter(
            (stored) =>
              stored.event.type === "run.updated" &&
              (stored.commandId?.endsWith(":release") === true ||
                stored.event.payload.status === "failed"),
          ),
          Stream.take(2),
          Stream.runDrain,
        );
        assert.equal(yield* ran, "");

        // A thread that asked and can no longer be read is not replaced by the new one.
        const gone = yield* launch("gone", "full-access", ThreadId.make("thread:asker-gone"));
        assert.equal(gone.runs[0]?.status, "failed");
        assert.equal(yield* ran, "");

        // A Full access thread may start a narrower one in a worktree.
        const above = yield* launch("above", "auto", yield* asker("above", "full-access"));
        assert.equal(above.runs[0]?.status, "starting");
        assert.equal(yield* ran, "create\n");
      }),
    ),
);

it.effect(
  "a worktree launch runs the project's setup script only with project command permission",
  () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const launch = Effect.fnUntraced(function* (
        name: string,
        runtimeMode: "full-access" | "approval-required",
        access?: "auto-accept-edits" | "full-access",
      ) {
        const launched = yield* launches.launch({
          ...launchInput({
            command: `launch:${name}`,
            thread: `thread:${name}`,
            message: "Start",
            workspace: { type: "worktree", baseRef: "main", branch: `feature/${name}` },
          }),
          runtimeMode,
          createdBy: "agent",
          creationSource: "mcp",
          ...(access === undefined
            ? {}
            : { linkOrigin: { sessionId: "mcp-session:linked", label: "Linked laptop", access } }),
        });
        yield* preparationSettled(launched.threadId);
        return (yield* tracker.get(launched.threadId))?.stages.find(
          (stage) => stage.id === "setup-script",
        )?.status;
      });

      assert.equal(yield* launch("supervised", "approval-required"), "skipped");
      assert.equal(yield* launch("limited-link", "full-access", "auto-accept-edits"), "skipped");
      assert.equal(harness.runSetup.mock.calls.length, 0);

      yield* launch("full", "full-access", "full-access");
      assert.equal(harness.runSetup.mock.calls.length, 1);
    }).pipe(Effect.provide(harness.layer));
  },
);

const concurrentTaskFolderUses = [
  "side chat",
  "side chat without a run",
  "independent launch",
] as const;

it.live.each(concurrentTaskFolderUses)("cancels task folder setup with %s", (concurrent) => {
  const state: TaskFoldersTestState = { workspaceRoot: "/unset", trackedFolders: [], thread: null };
  const layerGit = GitVcsDriver.layer.pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-launch-folders-" })),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  const layerTaskFolders = layerTaskFoldersWithGit(state).pipe(
    Layer.provide(layerGit),
    Layer.orDie,
  );
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const git = yield* GitVcsDriver.GitVcsDriver;
    const run = (cwd: string, ...args: ReadonlyArray<string>) =>
      git
        .execute({ operation: "launch-test", cwd, args })
        .pipe(Effect.map((result) => result.stdout.trim()));
    // A project folder that is not a repository, holding two that are.
    const shop = yield* fileSystem.realPath(
      yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-launch-folders-" }),
    );
    const repositories = [path.join(shop, "api"), path.join(shop, "web")];
    for (const folder of repositories) {
      yield* fileSystem.makeDirectory(folder);
      yield* run(folder, "init", "-b", "main");
      yield* run(folder, "config", "user.email", "launch@example.test");
      yield* run(folder, "config", "user.name", "Launch");
      yield* fileSystem.writeFileString(path.join(folder, "README.md"), "start\n");
      yield* run(folder, "add", ".");
      yield* run(folder, "commit", "-m", "initial");
    }
    state.workspaceRoot = shop;
    state.trackedFolders = repositories.map((folder) => ({
      path: folder,
      name: path.basename(folder),
    }));
    const entered = yield* Deferred.make<void>();
    const parentId = ThreadId.make("thread:task-folder");
    const harness = makeHarness({
      taskFolders: layerTaskFolders,
      runSetup: ({ threadId }) =>
        threadId === parentId
          ? Deferred.succeed(entered, undefined).pipe(Effect.andThen(Effect.never))
          : Effect.succeed({ status: "no-script" }),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const taskFolders = yield* TaskFolders.TaskFolders;
      const launched = yield* launches.launch(
        launchInput({
          command: "launch:task-folder",
          thread: parentId,
          ...(concurrent === "side chat without a run" ? {} : { message: "Start" }),
          workspace: { type: "worktree", baseRef: "main", branch: "feature/launch" },
        }),
      );
      yield* Deferred.await(entered);

      const { thread, runs } = yield* threads.getThreadProjection(launched.threadId);
      if (concurrent === "side chat without a run") {
        assert.isEmpty(runs);
      } else {
        assert.equal(runs[0]?.status, "preparing");
        assert.equal(runs[0]?.workspacePreparation?.type, "worktree");
      }
      const taskFolder = yield* taskFolders.find(thread.worktreePath!);
      assert.equal(thread.worktreePath, taskFolder?.projectPath);
      assert.equal(thread.branch, "feature/launch");
      assert.sameMembers(
        taskFolder!.repositories.map((repository) => repository.repositoryPath),
        repositories,
      );
      for (const repository of taskFolder!.repositories) {
        assert.equal(
          yield* run(repository.worktreePath, "symbolic-ref", "--short", "HEAD"),
          "feature/launch",
        );
      }
      const stages = (yield* tracker.get(launched.threadId))!.stages;
      assert.deepEqual(
        stages.map((stage) => [stage.id, stage.status]),
        [
          ["fetch", "skipped"],
          ["checkout", "done"],
          ["submodules", "skipped"],
          ["setup-script", "running"],
          ["agent", "pending"],
        ],
      );
      assert.match(stages[1]?.detail ?? "", /\(2 of 2\)$/);

      if (concurrent === "independent launch") {
        const checkoutPath = taskFolder!.repositories[0]!.worktreePath;
        const sentinel = path.join(checkoutPath, "sentinel.txt");
        const shared = yield* launches.launch(
          launchInput({
            command: "launch:existing-checkout",
            thread: "thread:existing-checkout",
            workspace: { type: "existing_worktree", worktreePath: checkoutPath },
          }),
        );
        assert.equal(shared.projection.thread.worktreePath, checkoutPath);
        yield* fileSystem.writeFileString(sentinel, "edit");
        assert.isTrue(yield* tracker.cancel(launched.threadId));
        assert.equal(yield* fileSystem.readFileString(sentinel), "edit");
        assert.equal((yield* taskFolders.find(taskFolder!.root))?.root, taskFolder!.root);
        assert.equal(
          (yield* threads.getThreadProjection(launched.threadId)).thread.worktreePath,
          taskFolder!.projectPath,
        );
        const sideChatId = yield* forkSideChat(threads, launched.threadId, "after-cancellation");
        assert.equal(
          (yield* threads.getThreadProjection(sideChatId)).thread.worktreePath,
          taskFolder!.projectPath,
        );
        return;
      }
      const refused = yield* forkSideChat(threads, launched.threadId, "during-setup").pipe(
        Effect.flip,
      );
      assert.equal(refused._tag, "OrchestratorDispatchError");
      assert.isTrue(yield* tracker.cancel(launched.threadId));

      assert.isNull((yield* threads.getThreadProjection(launched.threadId)).thread.worktreePath);
      assert.isNull(yield* taskFolders.find(taskFolder!.root));
      assert.isFalse(yield* fileSystem.exists(taskFolder!.root));
      for (const folder of repositories) {
        assert.equal(yield* run(folder, "branch", "--list", "feature/launch"), "");
        assert.notInclude(yield* run(folder, "worktree", "list", "--porcelain"), taskFolder!.root);
      }
    }).pipe(Effect.provide(harness.layer));
  }).pipe(Effect.provide(layerGit), Effect.scoped);
});

it.effect(
  "deletes a claimed worktree's branch when setup is cancelled before checkout returns",
  () =>
    Effect.gen(function* () {
      const claimed = yield* Deferred.make<void>();
      const harness = makeHarness({
        createWorktree: (_input, options) =>
          (options?.progress?.onWorktreeClaimed?.("/repo-worktrees/feature") ?? Effect.void).pipe(
            Effect.andThen(Deferred.succeed(claimed, undefined)),
            Effect.andThen(Effect.never),
          ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
        const launched = yield* launches.launch(
          launchInput({
            command: "launch:cancel-claimed",
            thread: "thread:cancel-claimed",
            message: "Start",
            workspace: { type: "worktree", baseRef: "main" },
          }),
        );
        yield* Deferred.await(claimed);
        assert.isTrue(yield* tracker.cancel(launched.threadId));
        assert.equal(harness.removeWorktree.mock.calls[0]?.[0].path, "/repo-worktrees/feature");
        assert.equal(
          harness.deleteLocalBranch.mock.calls[0]?.[0].refName,
          harness.createWorktree.mock.calls[0]?.[0].newRefName,
        );
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect("starts the agent of a new worktree thread only after its branch is renamed", () =>
  Effect.gen(function* () {
    const branchNameStarted = yield* Deferred.make<void>();
    const allowBranchName = yield* Deferred.make<void>();
    const releasedAtRename = yield* Deferred.make<boolean>();
    let releaseEffects: Effect.Effect<ReadonlyArray<unknown>> = Effect.succeed([]);
    const harness = makeHarness({
      generateBranchName: () =>
        Deferred.succeed(branchNameStarted, undefined).pipe(
          Effect.andThen(Deferred.await(allowBranchName)),
          Effect.as({ branch: "generated-branch" }),
        ),
      renameBranch: (input) =>
        Effect.suspend(() => releaseEffects).pipe(
          Effect.flatMap((effects) => Deferred.succeed(releasedAtRename, effects.length > 0)),
          Effect.as({ branch: input.newBranch }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const input = launchInput({
        command: "launch:release-after-rename",
        thread: "thread:release-after-rename",
        message: "Start",
        workspace: { type: "worktree", baseRef: "main" },
      });
      releaseEffects = outbox
        .listByCommandId(CommandId.make(`${input.commandId}:release`))
        .pipe(Effect.orDie);
      const launched = yield* launches.launch(input);
      yield* Deferred.await(branchNameStarted);
      yield* tracker.stream({ threadId: launched.threadId }).pipe(
        Stream.filter(
          (snapshot) =>
            snapshot?.stages.some(
              (stage) => stage.id === "setup-script" && stage.status === "skipped",
            ) === true,
        ),
        Stream.runHead,
      );
      yield* Deferred.succeed(allowBranchName, undefined);
      assert.isFalse(
        yield* Deferred.await(releasedAtRename),
        "the agent's run was released while its branch still had the temporary name",
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("names a new worktree thread's branch while its worktree is being created", () =>
  Effect.gen(function* () {
    const branchNameStarted = yield* Deferred.make<void>();
    const renamedTo = yield* Deferred.make<string>();
    const harness = makeHarness({
      generateBranchName: () =>
        Deferred.succeed(branchNameStarted, undefined).pipe(
          Effect.as({ branch: "generated-branch" }),
        ),
      createWorktree: (input) =>
        Deferred.await(branchNameStarted).pipe(
          Effect.as({
            worktree: {
              path: "/repo-worktrees/feature",
              refName: input.newRefName,
              headSha: "abc",
            },
          } as never),
        ),
      renameBranch: (input) =>
        Deferred.succeed(renamedTo, input.newBranch).pipe(Effect.as({ branch: input.newBranch })),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      yield* launches.launch(
        launchInput({
          command: "launch:name-during-checkout",
          thread: "thread:name-during-checkout",
          message: "Start",
          workspace: { type: "worktree", baseRef: "main" },
        }),
      );
      assert.equal(yield* Deferred.await(renamedTo), "generated-branch");
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("starts the agent on the temporary branch when branch naming hangs", () =>
  Effect.gen(function* () {
    const branchNameStarted = yield* Deferred.make<void>();
    const harness = makeHarness({
      // A rate-limited provider retries until the CLI's own timeout, minutes later.
      generateBranchName: (input) =>
        Deferred.succeed(branchNameStarted, undefined).pipe(
          Effect.andThen(Effect.never),
          TextGenerationOperations.timeoutResponse({
            operation: "generateBranchName",
            responseTimeout: input.responseTimeout,
          }),
        ),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const launched = yield* launches.launch(
        launchInput({
          command: "launch:rename-hangs",
          thread: "thread:rename-hangs",
          message: "Start",
          workspace: { type: "worktree", baseRef: "main" },
        }),
      );
      yield* Deferred.await(branchNameStarted);
      yield* TestClock.adjust("20 seconds");
      yield* tracker.stream({ threadId: launched.threadId }).pipe(
        Stream.filter((snapshot) => snapshot?.phase === "done"),
        Stream.runHead,
      );
      assert.equal(harness.renameBranch.mock.calls.length, 0);
      const projection = yield* threads.getThreadProjection(launched.threadId);
      const notice = projection.turnItems.find((item) => item.type === "system_notice");
      assert.include(
        notice?.type === "system_notice" ? notice.message : "",
        `stays ${projection.thread.branch}. Text generation failed in generateBranchName: Timed out after 20 seconds.`,
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect.each([0, 1])("waits for required async setup with exit %s", (exitCode) =>
  Effect.gen(function* () {
    const entered = yield* Deferred.make<void>();
    const completion = yield* Deferred.make<void>();
    const harness = makeHarness({
      runSetup: (input) =>
        Effect.gen(function* () {
          assert.isTrue(input.waitForCompletion);
          yield* Deferred.succeed(entered, undefined);
          yield* Deferred.await(completion);
          if (exitCode !== 0)
            return yield* new ProjectSetupScriptRunner.ProjectSetupScriptExecutionError({
              threadId: input.threadId,
              worktreePath: input.worktreePath,
              terminalId: "setup",
              scriptName: "setup",
              detail: "exit 1",
            });
          return {
            status: "completed" as const,
            async: false,
            scriptId: "setup",
            scriptName: "Setup",
            scriptCommand: "vp install",
            terminalId: "setup",
            cwd: input.worktreePath,
          };
        }),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const launched = yield* launches.launch(
        launchInput({
          command: `command:layerLaunch:async-${exitCode}`,
          thread: `thread:layerLaunch:async-${exitCode}`,
          message: "Wait for setup",
          workspace: { type: "worktree", baseRef: "main" },
        }),
      );
      yield* Deferred.await(entered);
      assert.equal(
        (yield* threads.getThreadProjection(launched.threadId)).runs[0]?.status,
        "preparing",
      );
      yield* Deferred.succeed(completion, undefined);
      yield* tracker.stream({ threadId: launched.threadId }).pipe(
        Stream.filter((snapshot) => snapshot?.phase === (exitCode === 0 ? "done" : "failed")),
        Stream.runHead,
      );
      assert.deepInclude(
        (yield* tracker.get(launched.threadId))?.stages.find((stage) => stage.id === "submodules"),
        { status: "skipped", detail: "none" },
      );
      yield* threads.streamStoredEventsFrom({ threadId: launched.threadId }).pipe(
        Stream.filter(
          (stored) =>
            stored.event.type === "run.updated" &&
            stored.event.payload.status === (exitCode === 0 ? "starting" : "failed"),
        ),
        Stream.runHead,
      );
      if (exitCode === 0) {
        const worktreePath = (yield* threads.getThreadProjection(launched.threadId)).thread
          .worktreePath;
        assert.isNotNull(worktreePath);
        const sideChatId = yield* forkSideChat(threads, launched.threadId, "after-async-setup");
        assert.equal(
          (yield* threads.getThreadProjection(sideChatId)).thread.worktreePath,
          worktreePath,
        );
      }
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect.each(["origin/master"])(
  "refuses a worktree in a non-Git project before checking base %s",
  (baseRef) =>
    Effect.gen(function* () {
      const harness = makeHarness({
        git: { repositoryRoot: () => Effect.succeed(null) },
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const result = yield* launches
          .checkWorktreeBase({
            projectId,
            workspaceStrategy: { type: "worktree", baseRef, startFromOrigin: true },
          })
          .pipe(Effect.result);
        assert.isTrue(Result.isFailure(result));
        if (Result.isFailure(result)) {
          assert.instanceOf(result.failure, ThreadLaunch.ThreadLaunchNotRepositoryError);
          assert.deepInclude(result.failure, {
            projectId,
            projectTitle: project.title,
            workspaceRoot: project.workspaceRoot,
          });
        }
        yield* launches.checkWorktreeBase({ projectId, workspaceStrategy: { type: "root" } });
        yield* launches.checkWorktreeBase({
          projectId,
          workspaceStrategy: { type: "existing_worktree", worktreePath: "/existing-worktree" },
        });
      }).pipe(Effect.provide(harness.layer));
    }),
);

it.effect("runs a person's worktree request in a plain folder with nothing to check out", () =>
  Effect.gen(function* () {
    const harness = makeHarness({
      isGitRepository: (cwd) => Effect.succeed(cwd !== project.workspaceRoot),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const worktree = { type: "worktree", baseRef: "HEAD" } as const;
      assert.deepEqual(
        yield* launches.resolveClientWorkspaceStrategy({ projectId, workspaceStrategy: worktree }),
        { type: "root" },
      );
      // A repository keeps its worktree, and naming repositories still goes through the checks.
      assert.deepEqual(
        yield* launches.resolveClientWorkspaceStrategy({
          projectId: otherProjectId,
          workspaceStrategy: worktree,
        }),
        worktree,
      );
      const chosen = { ...worktree, repositories: [{ path: "/repo/api" }] };
      assert.deepEqual(
        yield* launches.resolveClientWorkspaceStrategy({ projectId, workspaceStrategy: chosen }),
        chosen,
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect.each([
  { name: "is missing", baseRef: "t3/renamed", startFromOrigin: false, origin: true },
])("refuses a new worktree whose base ref $name", (testCase) =>
  Effect.gen(function* () {
    const harness = makeHarness({
      hasCommit: ({ refName }) => Effect.succeed(refName === "HEAD"),
      fetchWorktreeBaseCommit: () => Effect.succeed(null),
      git: {
        resolveWorktreeBaseRemote: () =>
          Effect.succeed(testCase.origin ? { remoteName: "origin", branchName: "main" } : null),
        hasRefNamed: () => Effect.succeed(false),
      },
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const error = yield* launches
        .checkWorktreeBase({
          projectId,
          workspaceStrategy: {
            type: "worktree",
            baseRef: testCase.baseRef,
            startFromOrigin: testCase.startFromOrigin,
          },
        })
        .pipe(Effect.flip);
      assert.deepInclude(error, {
        _tag: "ThreadLaunchBaseRefError",
        projectId,
        baseRef: testCase.baseRef,
      });
      assert.equal(
        error.message,
        `Base ref "${testCase.baseRef}" does not resolve to a commit in project "Project" (/repo).`,
      );
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("accepts a base ref only a selected repository inside a Git project folder has", () =>
  Effect.gen(function* () {
    const app = "/repo/app";
    const harness = makeHarness({
      hasCommit: ({ cwd, refName }) =>
        Effect.succeed(refName === "HEAD" || (cwd === app && refName === "origin/release")),
      fetchWorktreeBaseCommit: () => Effect.succeed(null),
      git: { hasRefNamed: ({ cwd }) => Effect.succeed(cwd === app) },
      taskFolders: Layer.mock(TaskFolders.TaskFolders)({
        plan: () =>
          Effect.succeed({
            projectId,
            projectRoot: project.workspaceRoot,
            projectIsRepository: true,
            anchor: project.workspaceRoot,
            repositories: [{ path: app, name: "app" }],
            trackedRepositories: [app],
            laysOutFolder: false,
          }),
      }),
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      yield* launches.checkWorktreeBase({
        projectId,
        workspaceStrategy: {
          type: "worktree",
          baseRef: "origin/release",
          startFromOrigin: true,
          branch: "fix/example",
          repositories: [{ path: app }],
        },
      });
    }).pipe(Effect.provide(harness.layer));
  }),
);

it.effect("refuses a new worktree whose explicit branch already exists", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const git = yield* GitVcsDriver.GitVcsDriver;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "launch-branch-exists-" });
    const cwd = `${directory}/repo`;
    const temporaryBranch = "t3code/0b5e7a1c-3f2d-4e8a-9b6c-1d2e3f4a5b6c";
    yield* fs.makeDirectory(cwd);
    const command = (args: string[]) => git.execute({ operation: "launch-test", cwd, args });
    yield* command(["init", "-b", "main"]);
    yield* command(["config", "user.name", "Test"]);
    yield* command(["config", "user.email", "test@example.test"]);
    yield* command(["commit", "--allow-empty", "-m", "initial"]);
    yield* command(["branch", "feature/idle"]);
    yield* command(["branch", temporaryBranch]);
    // Resolves as `refs/heads/feature/tagged` although no such branch exists.
    yield* command(["tag", "refs/heads/feature/tagged"]);
    yield* command(["worktree", "add", "-b", "feature/taken", `${directory}/taken`]);
    const harness = makeHarness({
      hasCommit: ({ refName }) =>
        command(["rev-parse", "--verify", `${refName}^{commit}`]).pipe(
          Effect.as(true),
          Effect.orElseSucceed(() => false),
        ),
      git: { listLocalBranchNames: () => git.listLocalBranchNames(cwd) },
    });
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const check = (branch: string, baseRef = "main") =>
        launches
          .checkWorktreeBase({
            projectId,
            workspaceStrategy: { type: "worktree", baseRef, branch },
          })
          .pipe(
            Effect.match({
              onSuccess: () => [branch, "accepted"],
              onFailure: (error) => [branch, error._tag],
            }),
          );
      assert.deepEqual(
        yield* Effect.forEach(
          ["feature/idle", "feature/taken", temporaryBranch, "feature/fresh", "feature/tagged"],
          (branch) => check(branch),
        ),
        [
          ["feature/idle", "ThreadLaunchBranchExistsError"],
          ["feature/taken", "ThreadLaunchBranchExistsError"],
          [temporaryBranch, "ThreadLaunchBranchExistsError"],
          ["feature/fresh", "accepted"],
          ["feature/tagged", "accepted"],
        ],
      );
      // A `:/text` base skips the base check but not the branch check.
      assert.deepEqual(yield* check("feature/taken", ":/initial"), [
        "feature/taken",
        "ThreadLaunchBranchExistsError",
      ]);
    }).pipe(Effect.provide(harness.layer));
  }).pipe(
    Effect.provide(
      GitVcsDriver.layer.pipe(
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "launch-branch-exists-" })),
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
  ),
);

it.effect.each([{ requested: "werkstatt/baseline", blocking: "werkstatt" }])(
  "refuses a new worktree branch $requested that collides with branch $blocking",
  (testCase) =>
    Effect.gen(function* () {
      const harness = makeHarness({
        hasCommit: () => Effect.succeed(true),
        git: { listLocalBranchNames: () => Effect.succeed(["main", "werkstatt", "foo/bar"]) },
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const workspace = {
          type: "worktree" as const,
          baseRef: "main",
          branch: testCase.requested,
        };
        const commandId = CommandId.make("launch:branch-conflict");
        const check = (branch: string) =>
          launches.checkWorktreeBase({
            commandId,
            projectId,
            workspaceStrategy: { ...workspace, branch },
          });
        yield* check("werkstatt-baseline");
        const error = yield* check(testCase.requested).pipe(Effect.flip);
        assert.deepInclude(error, {
          _tag: "ThreadLaunchBranchConflictError",
          branch: testCase.requested,
          conflictingBranch: testCase.blocking,
        });
        yield* launches.launch(
          launchInput({ command: commandId, thread: "thread:branch-conflict", workspace }),
        );
        yield* check(testCase.requested);
      }).pipe(Effect.provide(harness.layer));
    }),
);

// An OIDC person's scheduled task launching a new thread must keep senderSubject on its first message.
it.effect("carries personSubject onto the initial message of a scheduled thread launch", () =>
  Effect.gen(function* () {
    const harness = makeHarness();
    yield* Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const scheduledTaskId = ScheduledTaskId.make("scheduled-task:oidc-new-thread");
      const messageId = MessageId.make("scheduled-task-message:oidc-new-thread");
      const launched = yield* launches.launch({
        ...launchInput({
          command: "launch:oidc-scheduled",
          thread: "thread:oidc-scheduled",
        }),
        personSubject: "krzysztof",
        initialMessage: {
          messageId,
          scheduledTaskId,
          text: "Morning check",
          attachments: [],
        },
      });
      const projection = yield* threads.getThreadProjection(launched.threadId);
      const stored = projection.messages.find((message) => message.id === messageId);
      assert.isDefined(stored);
      assert.equal(projection.thread.ownerSubject, "krzysztof");
      assert.equal(stored.senderSubject, "krzysztof");
      assert.equal(stored.scheduledTaskId, scheduledTaskId);
      assert.isFalse(LocalGuidance.messageExcludesOwnerLibrary(projection.thread, stored));
      assert.equal(LocalGuidance.turnSender(projection.thread, stored), "owner");
    }).pipe(Effect.provide(harness.layer));
  }),
);
