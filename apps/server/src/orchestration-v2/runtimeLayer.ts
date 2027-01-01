import { ServerSettingsService } from "../serverSettings.ts";
import * as HostAttachments from "../hostAttachments.ts";
import * as Effect from "effect/Effect";
import * as ApplicationAgents from "./ApplicationAgents.ts";
import * as AutomaticWorkAdmission from "../maintenance/AutomaticWorkAdmission.ts";
import * as WorkspaceStorageReservations from "../maintenance/WorkspaceStorageReservations.ts";
import * as ThreadRetentionService from "./ThreadRetentionService.ts";
import * as WorkspaceMaintenance from "../maintenance/WorkspaceMaintenanceService.ts";
import { ProviderHistoryMaintenanceLive } from "../maintenance/ProviderHistoryRuntime.ts";
import { ConversationContextLive } from "../conversationLocations/runtimeLayer.ts";
import {
  ConversationChangesLive,
  SourceLocationRestoreLive,
} from "../sourceRecording/runtimeLayer.ts";
import { layer as sourceLocationRestoreQueueLayer } from "../sourceRecording/SourceLocationRestoreQueue.ts";
import { layer as sourceLocationStoreLayer } from "../sourceRecording/SourceLocationStore.ts";
import { layer as conversationLocationServiceLayer } from "../conversationLocations/ConversationLocationService.ts";
import { layer as repositoryCheckoutsLayer } from "../conversationLocations/RepositoryCheckouts.ts";
import { layer as workingLocationPreparationLayer } from "../workspace/WorkingLocationPreparation.ts";
import { layer as gitVcsDriverLayer } from "../vcs/GitVcsDriver.ts";
import { layer as projectFileLoaderLayer } from "../project/T3ProjectFileLoader.ts";
import { layer as modelRoutingLayer } from "./ModelRoutingService.ts";
import { layer as modelRoutingEffectsLayer } from "./ModelRoutingEffects.ts";
import * as WorktreeBranchSync from "./WorktreeBranchSync.ts";
import * as GuestShareService from "../guest/GuestShareService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as Layer from "effect/Layer";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as OrchestrationCommandReceipts from "../persistence/OrchestrationCommandReceipts.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as McpAppModelContext from "../mcpApps/McpAppModelContext.ts";
import * as PreviewAgentActivity from "../preview/PreviewAgentActivity.ts";
import * as McpAppRequests from "../mcpApps/McpAppRequests.ts";
import * as McpSignInNotices from "../mcp/McpSignInNotices.ts";
import * as McpSignIn from "../mcpApps/McpSignIn.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as ProviderAuthService from "../provider/ProviderAuthService.ts";
import * as ProviderInstallationGate from "../provider/ProviderInstallationGate.ts";
import * as AgentSessionImporter from "../project/AgentSessionImporter.ts";
import * as AgentSessionScanner from "../project/AgentSessionScanner.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ThreadWorkspaceService from "../project/ThreadWorkspaceService.ts";
import * as BackgroundCompactionService from "./BackgroundCompactionService.ts";
import * as CheckpointCaptureService from "./CheckpointCaptureService.ts";
import * as CheckpointService from "./CheckpointService.ts";
import * as CheckpointRollbackService from "./CheckpointRollbackService.ts";
import * as CommandPolicy from "./CommandPolicy.ts";
import * as CommandReceiptStore from "./CommandReceiptStore.ts";
import * as ContextHandoffService from "./ContextHandoffService.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as ThreadViewers from "./ThreadViewers.ts";
import * as EventStore from "./EventStore.ts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectionMaintenance from "./ProjectionMaintenance.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderContinuationRequests from "@seszat/provider-core/server/ProviderContinuationRequests";
import * as ProviderContinuationService from "./ProviderContinuationService.ts";
import * as ThreadTitleRegenerationService from "./ThreadTitleRegenerationService.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as CommandOutputHub from "./CommandOutputHub.ts";
import * as ProviderRuntimeRecoveryService from "./ProviderRuntimeRecoveryService.ts";
import * as ProviderSwitchService from "./ProviderSwitchService.ts";
import * as ProviderTurnControlService from "./ProviderTurnControlService.ts";
import * as ProviderTurnStartService from "./ProviderTurnStartService.ts";
import { layerThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import * as RunExecutionService from "./RunExecutionService.ts";
import * as RunFinalizationService from "./RunFinalizationService.ts";
import * as ResourceCleanupService from "./ResourceCleanupService.ts";
import * as OwnerInstructions from "./OwnerInstructions.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as RuntimeRequestService from "./RuntimeRequestService.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ThreadPeople from "./ThreadPeople.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as WorkflowRuntime from "../workflows/WorkflowRuntime.ts";
import * as ThreadIssueService from "./ThreadIssueService.ts";
import * as ThreadImportService from "./ThreadImportService.ts";
import * as ThreadLaunchService from "./ThreadLaunchService.ts";
import * as ThreadLifecycleService from "./ThreadLifecycleService.ts";
import * as ThreadForkService from "./ThreadForkService.ts";
import * as TurnItemPositionStore from "./TurnItemPositionStore.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ConversationLocationStore from "../conversationLocations/ConversationLocationStore.ts";
import * as ManagedPnpmStore from "../workspace/ManagedPnpmStore.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as AgentSourceControlEnvironment from "../sourceControl/AgentSourceControlEnvironment.ts";
import * as TaskFolderStore from "../workspace/TaskFolderStore.ts";

export const layerEventInfrastructure = Layer.mergeAll(
  OrchestrationEventStore.layer,
  OrchestrationCommandReceipts.layer,
);

const layerWorkspaceFoldersProvided = WorkspaceFolders.layer.pipe(
  Layer.provide(Layer.mergeAll(ProjectStore.layer, TaskFolderStore.layer, GitVcsDriver.layer)),
);

export const layerManagedPnpmStore = ManagedPnpmStore.layer.pipe(
  Layer.provide(ConversationLocationStore.layer),
);

const layerRuntimePolicyProvided = RuntimePolicy.layer.pipe(
  Layer.provide(layerManagedPnpmStore),
  Layer.provide(layerWorkspaceFoldersProvided),
  Layer.provide(OwnerInstructions.layer),
  Layer.provide(ApplicationAgents.layer),
  Layer.provide(AgentSourceControlEnvironment.layer),
);

const layerEventStoreProvided = EventStore.layerFromOrchestrationEventStore.pipe(
  Layer.provide(layerEventInfrastructure),
);
const layerCommandReceiptStoreProvided = CommandReceiptStore.layerFromApplicationReceipts.pipe(
  Layer.provide(layerEventInfrastructure),
);

const layerStores = Layer.mergeAll(
  layerEventInfrastructure,
  layerEventStoreProvided,
  ProjectStore.layer,
  layerCommandReceiptStoreProvided,
  EffectOutbox.layer,
  TurnItemPositionStore.layer,
);

// The server provides this same layer to thread subscriptions; memoized, they share one registry.
export const layerEventSink = EventSink.layerFromStores.pipe(
  Layer.provide(Layer.mergeAll(layerStores, ProjectionStore.layer, ThreadViewers.layer)),
);
export const layerProjectionMaintenance = ProjectionMaintenance.layer.pipe(
  Layer.provide(layerStores),
);

export const layerProjectService = ProjectService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(ProjectStore.layer, ProjectionStore.layer, layerEventSink, IdAllocator.layer),
  ),
);

export const layerProviderEventIngestorProvided = ProviderEventIngestor.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerEventSink,
      IdAllocator.layer,
      ThreadCommandExecutor.layer,
      GitVcsDriver.layer,
    ),
  ),
);

const layerCheckpointServiceProvided = CheckpointService.layer.pipe(
  Layer.provide(Layer.merge(IdAllocator.layer, layerWorkspaceFoldersProvided)),
);
const layerContextHandoffServiceProvided = ContextHandoffService.layer.pipe(
  Layer.provide(IdAllocator.layer),
);

const layerProviderSessionManagerProvided = ProviderSessionManager.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerEventSink,
      IdAllocator.layer,
      layerProviderEventIngestorProvided,
      ProviderInstallationGate.layer,
      ThreadCommandExecutor.layer,
      ThreadViewers.layer,
    ),
  ),
);

const layerProviderAuthServiceProvided = ProviderAuthService.layer.pipe(
  Layer.provide(layerProviderSessionManagerProvided),
);

const layerRunExecutionServiceProvided = RunExecutionService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      DelegateLaunches.layer,
      McpAppModelContext.layer,
      PreviewAgentActivity.layer,
      layerCheckpointServiceProvided,
      layerEventSink,
      ThreadViewers.layer,
      IdAllocator.layer,
      layerProviderEventIngestorProvided,
      TurnItemPositionStore.layer,
      ThreadCommandExecutor.layer,
    ),
  ),
);

const layerProviderTurnStartServiceProvided = ProviderTurnStartService.layer.pipe(
  Layer.provide(ApplicationAgents.layer),
  Layer.provide(
    Layer.mergeAll(
      DelegateLaunches.layer,
      EffectOutbox.layer,
      BackgroundCompactionService.layer,
      layerContextHandoffServiceProvided,
      layerEventSink,
      IdAllocator.layer,
      ProjectStore.layer,
      layerProviderSessionManagerProvided,
      layerProviderAuthServiceProvided,
      layerRunExecutionServiceProvided,
      TurnItemPositionStore.layer,
    ),
  ),
);

const layerProviderTurnControlServiceProvided = ProviderTurnControlService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(layerEventSink, McpAppModelContext.layer, layerProviderSessionManagerProvided),
  ),
);
const layerRuntimeRequestServiceProvided = RuntimeRequestService.layer.pipe(
  Layer.provide(layerProviderSessionManagerProvided),
);
const layerCheckpointRollbackServiceProvided = CheckpointRollbackService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      ProjectStore.layer,
      layerCheckpointServiceProvided,
      layerEventStoreProvided,
      sourceLocationStoreLayer,
      layerEventSink,
      IdAllocator.layer,
      layerProviderSessionManagerProvided,
      ThreadCommandExecutor.layer,
    ),
  ),
);
const layerCheckpointCaptureServiceProvided = CheckpointCaptureService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerCheckpointServiceProvided,
      layerEventSink,
      IdAllocator.layer,
      ThreadCommandExecutor.layer,
    ),
  ),
);
const layerRunFinalizationServiceProvided = RunFinalizationService.layer.pipe(
  Layer.provide(layerCheckpointCaptureServiceProvided),
);

const layerManagedProjectFoldersProvided = ManagedProjectFolders.layer.pipe(
  Layer.provide(gitVcsDriverLayer),
);

const layerOrchestratorProvided = Orchestrator.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      BackgroundCompactionService.layer,
      layerCheckpointServiceProvided,
      sourceLocationStoreLayer,
      CommandPolicy.layer,
      layerStores,
      layerEventSink,
      layerCommandReceiptStoreProvided,
      layerContextHandoffServiceProvided,
      IdAllocator.layer,
      ProjectStore.layer,
      TaskFolderStore.layer,
      layerProviderEventIngestorProvided,
      layerProviderSessionManagerProvided,
      ProviderSwitchService.layer,
      layerRunExecutionServiceProvided,
      ThreadForkService.layer,
    ),
  ),
);

// One scanner serves the wizard's scan and imports, so imports can reuse its candidates.
const layerAgentSessionScannerProvided = AgentSessionScanner.layer.pipe(
  Layer.provide(Layer.merge(ProviderSessionRuntime.layer, ProjectStore.layer)),
);
const layerAgentSessionImporterProvided = AgentSessionImporter.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerAgentSessionScannerProvided,
      layerOrchestratorProvided,
      layerEventSink,
      IdAllocator.layer,
      ProviderSessionRuntime.layer,
      ThreadCommandExecutor.layer,
      layerProjectionMaintenance,
    ),
  ),
  Layer.provide(layerProjectService),
);

const layerThreadManagementProvided = ThreadManagementService.layerWithWorktreeRestore.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerOrchestratorProvided,
      layerCommandReceiptStoreProvided,
      layerProviderSessionManagerProvided,
    ),
  ),
);
export const layerProjectSetupScriptRunner = ProjectSetupScriptRunner.layer.pipe(
  Layer.provide(layerManagedPnpmStore),
  Layer.provide(Layer.merge(layerProjectService, projectFileLoaderLayer)),
  // Whether a thread came from a linked environment, which skips setup.
  Layer.provide(ProjectionStore.layer),
);
const layerWorkingLocationPreparation = workingLocationPreparationLayer.pipe(
  Layer.provide(Layer.merge(layerProjectSetupScriptRunner, gitVcsDriverLayer)),
);
const layerThreadLaunch = ThreadLaunchService.layer.pipe(
  Layer.provide(modelRoutingLayer),
  Layer.provide(
    Layer.mergeAll(
      layerProjectSetupScriptRunner,
      layerWorkingLocationPreparation,
      layerThreadManagementProvided,
      layerCommandReceiptStoreProvided,
      layerEventSink,
      IdAllocator.layer,
    ).pipe(Layer.provideMerge(layerProjectService)),
  ),
  Layer.provide(layerProjectService),
);
const layerThreadLifecycleProvided = ThreadLifecycleService.layer.pipe(
  Layer.provide(layerThreadManagementProvided),
);
const layerThreadImportProvided = ThreadImportService.layer.pipe(
  Layer.provide(Layer.merge(layerEventSink, layerThreadManagementProvided)),
);
const layerWorkflowsProvided = WorkflowRuntime.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerThreadLaunch,
      layerThreadManagementProvided,
      ThreadIssueService.layer.pipe(Layer.provide(layerOrchestratorProvided)),
    ).pipe(Layer.provideMerge(layerProjectService)),
  ),
  // Layers memoize by reference, so these are the links Settings and agents use.
  Layer.provide(PeerMcpClient.layer.pipe(Layer.provideMerge(PeerLinks.layer))),
);
const layerSecretRequestsProvided = SecretRequests.layer.pipe(
  Layer.provide(layerThreadManagementProvided),
);
const layerScheduledTaskProvided = ScheduledTaskService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerThreadLaunch,
      layerThreadManagementProvided,
      layerSecretRequestsProvided,
      ProcessRunner.layer,
      ProjectionStore.layer,
    ),
  ),
);
const layerThreadWorkspaceServiceProvided = ThreadWorkspaceService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(layerThreadManagementProvided, layerScheduledTaskProvided).pipe(
      Layer.provideMerge(layerProjectService),
    ),
  ),
);
export const layerProviderContinuationWorkerProvided = ProviderContinuationService.layer.pipe(
  Layer.provide(Layer.merge(layerThreadManagementProvided, IdAllocator.layer)),
);
const layerThreadTitleRegenerationProvided = ThreadTitleRegenerationService.layer.pipe(
  Layer.provide(Layer.merge(layerThreadManagementProvided, ProjectStore.layer)),
);
const layerStorageReservations = Layer.effect(
  WorkspaceStorageReservations.WorkspaceStorageReservations,
  Effect.gen(function* () {
    const settings = yield* ServerSettingsService;
    const maintenance = yield* WorkspaceMaintenance.WorkspaceMaintenanceService;
    return yield* WorkspaceStorageReservations.make({
      setupBytes: settings.getSettings.pipe(
        Effect.map(({ storageCleanup }) =>
          storageCleanup.setupReserveGiB === undefined
            ? WorkspaceStorageReservations.DEFAULT_WORKSPACE_SETUP_BYTES
            : storageCleanup.setupReserveGiB * 1024 ** 3,
        ),
        Effect.orElseSucceed(() => WorkspaceStorageReservations.DEFAULT_WORKSPACE_SETUP_BYTES),
      ),
      recover: (preparing) =>
        Effect.gen(function* () {
          const { storageCleanup } = yield* settings.getSettings;
          yield* maintenance.run({
            apply: true,
            managedOnly: true,
            preparing,
            ...(storageCleanup.managedRetention && { retention: storageCleanup.managedRetention }),
            budgetGiB: storageCleanup.managedBudgetGiB,
          });
        }).pipe(
          Effect.catch(() =>
            Effect.logWarning("Unable to reclaim managed workspace storage before setup."),
          ),
        ),
    });
  }),
);

const layerThreadRetentionProvided = ThreadRetentionService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerStores,
      layerThreadLifecycleProvided,
      layerCheckpointServiceProvided,
      ProjectStore.layer,
      ProviderHistoryMaintenanceLive,
    ),
  ),
);
const layerRepositoryCheckouts = repositoryCheckoutsLayer.pipe(
  Layer.provide(Layer.mergeAll(ProjectStore.layer, sourceLocationStoreLayer, gitVcsDriverLayer)),
);
const layerConversationLocationsProvided = conversationLocationServiceLayer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerRepositoryCheckouts,
      layerThreadManagementProvided,
      layerProviderTurnControlServiceProvided,
      layerWorkingLocationPreparation,
      gitVcsDriverLayer,
      EffectOutbox.layer,
    ),
  ),
  Layer.provide(layerProjectService),
);
const layerSourceLocationRestoreQueueProvided = sourceLocationRestoreQueueLayer.pipe(
  Layer.provide(EffectOutbox.layer),
);
const layerModelRoutingProvided = modelRoutingLayer;

const layerEffectExecutorProvided = EffectWorker.layerExecutor.pipe(
  Layer.provide(
    Layer.mergeAll(
      EffectOutbox.layer,
      layerRunFinalizationServiceProvided,
      layerCheckpointRollbackServiceProvided,
      layerProviderSessionManagerProvided,
      layerProviderTurnControlServiceProvided,
      layerProviderTurnStartServiceProvided,
      layerRuntimeRequestServiceProvided,
      layerThreadTitleRegenerationProvided,
      layerThreadManagementProvided,
      layerProjectionMaintenance,
    ),
  ),
);
const layerEffectWorkerProvided = EffectWorker.layer.pipe(
  Layer.provide(Layer.merge(layerStores, layerEffectExecutorProvided)),
);
const layerProviderRuntimeRecoveryProvided = ProviderRuntimeRecoveryService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      DelegateLaunches.layer,
      layerEffectWorkerProvided,
      layerStores,
      layerEventSink,
      IdAllocator.layer,
    ),
  ),
);

const layerLocationEffectExecutorProvided = EffectWorker.layerExecutorWithLocations.pipe(
  Layer.provide(
    Layer.mergeAll(
      EffectOutbox.layer,
      layerRunFinalizationServiceProvided,
      layerCheckpointRollbackServiceProvided,
      layerProviderSessionManagerProvided,
      layerProviderTurnControlServiceProvided,
      layerProviderTurnStartServiceProvided,
      layerRuntimeRequestServiceProvided,
      layerThreadTitleRegenerationProvided,
      layerThreadManagementProvided,
      layerConversationLocationsProvided,
      SourceLocationRestoreLive,
      layerProjectionMaintenance,
    ),
  ),
);
const layerRoutingEffectExecutorProvided = modelRoutingEffectsLayer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerLocationEffectExecutorProvided,
      EffectOutbox.layer,
      layerModelRoutingProvided,
      layerThreadManagementProvided,
      layerProviderTurnStartServiceProvided,
      layerConversationLocationsProvided,
    ),
  ),
);
const layerProductionEffectWorkerProvided = EffectWorker.layer.pipe(
  Layer.provide(Layer.merge(layerStores, layerRoutingEffectExecutorProvided)),
);
const layerProductionProviderRuntimeRecoveryProvided = ProviderRuntimeRecoveryService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      DelegateLaunches.layer,
      layerProductionEffectWorkerProvided,
      layerStores,
      layerEventSink,
      IdAllocator.layer,
    ),
  ),
);

// WebSocket and MCP attribute thread commands to people through this one service.
const layerThreadPeopleProvided = ThreadPeople.layer.pipe(Layer.provide(ProjectionStore.layer));

const layerMcpAppRequestsProvided = McpAppRequests.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      McpAppModelContext.layer,
      layerOrchestratorProvided,
      layerThreadManagementProvided,
      layerProviderSessionManagerProvided,
    ),
  ),
);

const layerMcpSignInProvided = McpSignIn.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerThreadManagementProvided,
      layerProviderSessionManagerProvided,
      McpSignInNotices.layer.pipe(Layer.provide(Layer.merge(layerEventSink, IdAllocator.layer))),
    ),
  ),
);

export const layerCore = Layer.mergeAll(
  DelegateLaunches.layer,
  ApplicationAgents.layer,
  BackgroundCompactionService.layer,
  layerThreadTitleRegenerationProvided,
  layerOrchestratorProvided,
  layerMcpAppRequestsProvided,
  layerMcpSignInProvided,
  layerThreadManagementProvided,
  layerThreadPeopleProvided,
  layerProviderSessionManagerProvided,
  layerProviderAuthServiceProvided,
  layerProjectionMaintenance,
);

export const layerWorker = Layer.merge(
  layerEffectWorkerProvided,
  layerProviderRuntimeRecoveryProvided,
);

// Restart replays exercise the continuation retry budget. A scripted refusal is permanent,
// so retrying the same outbox effect five times per start adds no new outcome.
const routedReplayWorker = EffectWorker.layerWithOptions({ maxAttempts: 1 }).pipe(
  Layer.provide(
    Layer.merge(
      layerStores,
      modelRoutingEffectsLayer.pipe(
        Layer.provide(
          Layer.mergeAll(
            EffectOutbox.layer,
            layerEffectExecutorProvided,
            layerThreadManagementProvided,
            layerProviderTurnStartServiceProvided,
          ),
        ),
      ),
    ),
  ),
);
export const layerRoutedWorker = Layer.merge(
  routedReplayWorker,
  ProviderRuntimeRecoveryService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        DelegateLaunches.layer,
        routedReplayWorker,
        layerStores,
        layerEventSink,
        IdAllocator.layer,
      ),
    ),
  ),
);

const layerLeaves = Layer.mergeAll(
  layerManagedProjectFoldersProvided,
  ProviderAdapterRegistry.layerFromProviderInstanceRegistry,
  // The adapters' drivers take this same layer, so memoization shares one queue.
  ProviderContinuationRequests.layer,
  layerRuntimePolicyProvided,
  ProjectionStore.layer,
  CommandOutputHub.layer.pipe(Layer.provide(Layer.merge(layerEventSink, ProjectionStore.layer))),
  TextGeneration.layer.pipe(Layer.provide(ProviderInstallationGate.layer)),
  // Terminal launch restores through it, so turn start still runs setup.
  layerThreadWorktreeRestore,
);

export const layer = Layer.merge(layerCore, layerWorker).pipe(Layer.provideMerge(layerLeaves));

export const layerScheduledTask = layerScheduledTaskProvided.pipe(Layer.provide(layerLeaves));

export const layerProduction = Layer.mergeAll(
  layerCore,
  layerProviderContinuationWorkerProvided,
  layerProductionEffectWorkerProvided,
  layerProductionProviderRuntimeRecoveryProvided,
  WorktreeBranchSync.layer.pipe(
    Layer.provide(Layer.merge(layerThreadManagementProvided, ProjectionStore.layer)),
  ),
  layerThreadLaunch,
  layerThreadLifecycleProvided,
  layerThreadRetentionProvided,
  layerConversationLocationsProvided,
  SourceLocationRestoreLive,
  ConversationChangesLive,
  layerSourceLocationRestoreQueueProvided,
  layerWorkingLocationPreparation,
  layerRepositoryCheckouts,
  layerThreadImportProvided,
  layerScheduledTaskProvided,
  layerWorkflowsProvided,
  layerThreadWorkspaceServiceProvided,
  layerSecretRequestsProvided,
  GuestShareService.layer.pipe(Layer.provide(layerOrchestratorProvided)),
  UsageLimitRecoveryWorker.layer.pipe(
    Layer.provide(Layer.merge(layerThreadManagementProvided, layerOrchestratorProvided)),
  ),
  layerAgentSessionScannerProvided,
  layerAgentSessionImporterProvided,
  EffectOutbox.layerPruneWorker.pipe(Layer.provide(EffectOutbox.layer)),
).pipe(
  Layer.provide(
    ResourceCleanupService.layer.pipe(
      Layer.provide(layerScheduledTaskProvided),
      Layer.provide(HostAttachments.layer),
    ),
  ),
  Layer.provide(AutomaticWorkAdmission.layerRecovering),
  // One instance: every preparation must see the storage the others hold.
  Layer.provideMerge(layerStorageReservations),
  Layer.provideMerge(WorkspaceMaintenance.layer),
  Layer.provideMerge(layerModelRoutingProvided),
  Layer.provideMerge(layerLeaves),
  Layer.provideMerge(layerProjectService),
  Layer.provide(Scheduler.layer),
  Layer.provideMerge(layerEventInfrastructure),
  Layer.provideMerge(ConversationContextLive),
);
