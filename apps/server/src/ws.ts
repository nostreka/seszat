import { SourceRecordingService } from "./sourceRecording/SourceRecordingService.ts";
import { normalizeProjectPathForComparison } from "@seszat/shared/path";
import { ConversationLocationService } from "./conversationLocations/ConversationLocationService.ts";
import { SourceLocationRestoreService } from "./sourceRecording/SourceLocationRestoreService.ts";
import { ConversationChangesService } from "./review/ConversationChangesService.ts";
import { makeThreadReader } from "./review/ThreadResources.ts";
import { SourceLocationRestoreQueue } from "./sourceRecording/SourceLocationRestoreQueue.ts";
import { ModelRoutingService } from "./orchestration-v2/ModelRoutingService.ts";
import { SettingsSyncError } from "@seszat/contracts";
import * as SettingsSync from "./settingsSync.ts";
import { AgentToolsListError, OrchestrationDispatchCommandError } from "@seszat/contracts";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- A synchronous digest inside the pure provider mapping.
import * as NodeCrypto from "node:crypto";
import * as ApplicationAgents from "./orchestration-v2/ApplicationAgents.ts";
import * as FeatureFlags from "@seszat/shared/FeatureFlags";
import * as HostProcess from "@seszat/shared/HostProcess";
import {
  KEYBINDINGS_DEFAULTS_DIGEST,
  extractKeybindingOverrides,
} from "@seszat/shared/keybindings";
import * as Context from "effect/Context";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as AgentMcpServers from "./mcp/AgentMcpServers.ts";
import * as OwnerMcpServers from "./mcp/OwnerMcpServers.ts";
import {
  type BrowserApproval,
  authorizeOwnerBrowser,
  desktopHost,
  browserTabSession,
  makeBrowserVerifier,
} from "./mcp/BrowserTabs.ts";
import { PreviewAutomationBroker } from "./mcp/PreviewAutomationBroker.ts";
import { browserDevServers } from "./mcp/BrowserDevServers.ts";
import { PreviewTunnel } from "./preview/PreviewTunnel.ts";
import {
  makeThreadReadVerifier,
  threadReadAuthorization,
  type ThreadReadProof,
} from "./auth/ThreadRead.ts";
import { listAgentTools } from "./mcp/resolveAgentTools.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import { retryDelivery } from "./orchestration-v2/FileDeliveryWorker.ts";
import { ProjectionStoreV2 } from "./orchestration-v2/ProjectionStore.ts";
import { CanRememberProjectApproval } from "./orchestration-v2/CommandPolicy.ts";
import * as PeerClientPairing from "./peer/PeerClientPairing.ts";
import * as PeerLinkRequests from "./peer/PeerLinkRequests.ts";
import * as PeerLinks from "./peer/PeerLinks.ts";
import * as PeerThreadRelay from "./peer/PeerThreadRelay.ts";
import * as ThreadHandoff from "./peer/handoff/ThreadHandoff.ts";

import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Base64 from "effect/encoding/Base64";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Struct from "effect/Struct";
import { rpcInitialItems } from "./rpcInitialItems.ts";
import { subscribeChatGptHandoff } from "./provider/CodexChatGptHandoff.ts";
import {
  AcpRegistryOperationError,
  CommandId,
  authScopeResponse,
  AuthAccessStreamError,
  type AuthAccessStreamEvent,
  AuthFilesystemWriteScope,
  AuthOrchestrationOperateScope,
  AuthTerminalOperateScope,
  AuthProvidersManageScope,
  AuthSettingsWriteScope,
  type AuthEnvironmentScope,
  ProviderDriverKind,
  type ScheduledTaskListResult,
  WorkflowRequestError,
  AuthSessionId,
  type DiscoveredLocalServerList,
  type EditorId,
  type ExecutionEnvironmentCapabilities,
  type FileManagerRevealKind,
  threadVisibleTo,
  type GitActionProgressEvent,
  GitCommandError,
  type GitManagerServiceError,
  type MessageId,
  type AcpRegistryDeleteSessionInput,
  type AcpRegistryDisableProviderInput,
  type AcpRegistryListProvidersInput,
  type AcpRegistryListSessionsInput,
  type AcpRegistrySetProviderInput,
  OrchestrationGetFullThreadDiffError,
  OrchestrationV2SearchThreadError,
  type OrchestrationV2SearchThreadInput,
  type OrchestrationV2ThreadProjection,
  OrchestrationGetTurnDiffError,
  EditorSessionLocationError,
  ConversationLocationError,
  ORCHESTRATION_V2_WS_METHODS,
  type EditorSessionOpenInput,
  ORCHESTRATION_PROTOCOL_QUERY_PARAM,
  CLIENT_CAPABILITIES_QUERY_PARAM,
  HTTP_USAGE_LIMIT_SOURCES_CAPABILITY,
  SETTINGS_SECRET_REFERENCES_CAPABILITY,
  ORCHESTRATION_PROTOCOL_VERSION,
  PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES,
  OrchestrationV2DispatchCommandError,
  OrchestrationV2GetShellSnapshotError,
  OrchestrationV2GetThreadProjectionError,
  OrchestrationV2ThreadLaunchError,
  type OrchestrationProjectShell,
  type OrchestrationV2GetArchivedShellSnapshotInput,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ShellStreamItem,
  type OrchestrationV2ThreadStreamItem,
  type ApplicationStoredEvent,
  type ProjectEntriesFailure,
  type ProjectFileFailure,
  type ProjectFileOperation,
  type ProjectMutation,
  ProjectListEntriesError,
  ProjectReadFileError,
  ProjectSearchContentsError,
  ProjectSearchEntriesError,
  ProjectWriteFileError,
  ProjectMutationError,
  ProviderSetupError,
  UsageLimitSourceError,
  type CompactServerConfig,
  type ResolvedKeybindingsConfig,
  SERVER_SETTINGS_DEFAULTS_DIGEST,
  type ServerConfig as ClientServerConfig,
  type ServerConfigStreamEvent,
  type ServerDirectEndpoint,
  type ServerLifecycleStreamEvent,
  type ServerProvider,
  PROVIDER_DISPLAY_NAMES,
  type ServerSettings as ContractServerSettings,
  compactProviderModelCapabilities,
  diffServerSettingsWire,
  encodeSparseServerSettings,
  serverProviderCheckStamps,
  serverProviderDeltas,
  type UsageLimitSourceSnapshot,
  usageLimitSourceCheckStamps,
  type FilesystemBrowseFailure,
  FilesystemBrowseError,
  AssetWorkspaceContextNotFoundError,
  AssetWorkspaceContextResolutionError,
  SOURCE_CONTROL_MEDIA_ASSET,
  ChatAttachmentId,
  PersistChatAttachmentsError,
  RpcClientId,
  EnvironmentAuthorizationError,
  GuidanceError,
  type ProviderInstanceId,
  ThreadId,
  type TerminalMetadataStreamEvent,
  type PullRequestRef,
  WS_METHODS,
  WsRpcGroup,
  WsServerRpcGroup,
  WsPullRequestRpcGroup,
  WsWorkspaceRpcGroup,
  WsSessionRpcGroup,
  WsSeszatRpcGroup,
} from "@seszat/contracts";
import {
  HttpRouter,
  HttpServerRequest,
  HttpServerRespondable,
  HttpServerResponse,
} from "effect/http";
import { RpcSerialization, RpcServer } from "effect/rpc";

import * as CheckpointDiffQuery from "./checkpointing/CheckpointDiffQuery.ts";
import * as CheckpointStore from "./checkpointing/CheckpointStore.ts";
import * as NativeChildWorkQuery from "./orchestration-v2/NativeChildWorkQuery.ts";
import * as ServerConfig from "./config.ts";
import * as EnvironmentTheme from "./environmentTheme.ts";
import * as HomeWidgets from "./homeWidgets.ts";
import * as Keybindings from "./keybindings.ts";
import * as ExternalLauncher from "./process/externalLauncher.ts";
import * as ThreadManagementService from "./orchestration-v2/ThreadManagementService.ts";
import * as ThreadViewers from "./orchestration-v2/ThreadViewers.ts";
import * as CommandOutputHub from "./orchestration-v2/CommandOutputHub.ts";
import * as McpAppRequests from "./mcpApps/McpAppRequests.ts";
import * as McpSignIn from "./mcpApps/McpSignIn.ts";
import * as ProviderSessionManager from "./orchestration-v2/ProviderSessionManager.ts";
import * as ThreadLaunchService from "./orchestration-v2/ThreadLaunchService.ts";
import * as ThreadMessageIntake from "./orchestration-v2/ThreadMessageIntake.ts";
import * as ThreadPeople from "./orchestration-v2/ThreadPeople.ts";
import * as LocalGuidance from "./orchestration-v2/LocalGuidance.ts";
import * as DocumentText from "./provider/DocumentText.ts";
import * as ScheduledTasks from "./scheduledTasks/ScheduledTaskService.ts";
import * as Workflows from "./workflows/Workflows.ts";
import * as WorkflowRuntime from "./workflows/WorkflowRuntime.ts";
import * as SecretRequests from "./secrets/SecretRequests.ts";
import * as GuestShareService from "./guest/GuestShareService.ts";
import * as DevLinks from "./preview/DevLinks.ts";
import {
  SHELL_EVENT_BATCH_SIZE,
  applyShellStreamWireOptions,
  bufferShellLiveStream,
  coalesceShellApplicationEvents,
  composeShellStreamWithEnrichment,
  dedupeShellEnrichment,
  loadOlderSettledThreadsPage,
  loadShellSnapshotParts,
  guardShellChains,
  shellStreamItemFromEnrichmentRefresh,
  shellStreamItemFromThreadShell,
  shellStreamItemsFromInitialSnapshot,
  loadSubscriberShellSnapshot,
  planShellResume,
  resumeIdentityRoots,
  shellStreamItemsFromResumeSnapshot,
  shellStreamSeenBy,
  shouldPublishShellApplicationEvent,
  skipUnchangedThreadShells,
  toShellApplicationEvent,
  type ShellApplicationEvent,
} from "./orchestration-v2/ShellStream.ts";
import { shellReplayFromChanges } from "./orchestration-v2/ShellChangeLog.ts";
import {
  ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION,
  ProjectionStoreThreadNotFoundError,
} from "./orchestration-v2/ProjectionStore.ts";
import {
  coalesceLiveUpdatedEvents,
  coalesceThreadLiveStream,
} from "./orchestration-v2/ThreadLiveEventCoalescer.ts";
import {
  buildBoundedThreadStreamSnapshot,
  decideThreadResume,
  isThreadReplayRawPayloadSafe,
  threadReplayEncodedBytes,
  THREAD_RESUME_MAX_REPLAY_EVENTS,
  withLiveTextDeltas,
} from "./orchestration-v2/ThreadStream.ts";
import {
  buildBoundedThreadProjection,
  THREAD_HISTORY_PAGE_POLICY,
  THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
} from "./orchestration-v2/threadHistoryPaging.ts";
import {
  compactThreadStreamItemForWire,
  makeLiveBodyDeduper,
  omitProjectionCheckpointFilesForWire,
  projectDomainEventForWire,
  projectThreadProjectionForWire,
  threadStreamEventItem,
} from "./orchestration-v2/WireProjection.ts";
import { dedupeSnapshotBodies } from "@seszat/shared/orchestrationV2DedupedBodies";
import * as ProjectStore from "./orchestration-v2/ProjectStore.ts";
import * as ThreadSearch from "./orchestration-v2/ThreadSearch.ts";
import * as OrchestrationEventStore from "./persistence/OrchestrationEventStore.ts";
import { userFacingDispatchErrorMessage } from "./orchestration-v2/UserFacingErrors.ts";
import * as ProviderRegistry from "./provider/ProviderRegistry.ts";
import * as SecretCheck from "./secrets/SecretCheck.ts";
import * as AcpRegistrySessions from "./provider/AcpRegistrySessions.ts";
import * as ProviderInstanceRegistry from "./provider/ProviderInstanceRegistry.ts";
import * as AcpRegistrySupport from "@seszat/provider-acp-registry/server/AcpRegistrySupport";
import * as AcpRegistryRuntimeCoordinator from "@seszat/provider-acp-registry/server/AcpRegistryRuntimeCoordinator";
import * as ProviderMaintenanceRunner from "./provider/providerMaintenanceRunner.ts";
import * as ProviderAuthService from "./provider/ProviderAuthService.ts";
import * as ProviderInstallation from "./provider/providerInstallation.ts";
import * as ServerLifecycleEvents from "./serverLifecycleEvents.ts";
import * as ServerRuntimeStartup from "./serverRuntimeStartup.ts";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as SecretResolver from "@seszat/secret-provider-core/server/SecretResolver";
import * as ManagedProviders from "./policy/managedProviders.ts";
import * as ServerSettings from "./serverSettings.ts";
import * as EditorSessionService from "./editor/EditorSessionService.ts";
import { invalidateSettingsSecrets } from "./sourceControl/sourceControlHostSecrets.ts";
import * as DatabaseStorage from "./persistence/DatabaseStorage.ts";
import * as StorageCleanup from "./storageCleanup.ts";
import * as TerminalManager from "./terminal/Manager.ts";
import { makePrepareTerminalLaunch } from "./workspace/restoreMissingWorktree.ts";
import { terminalOutputStream, withOutputWindow } from "./terminal/OutputProtocol.ts";
import { withSocketHeartbeat } from "./socketHeartbeat.ts";
import * as ServerBrowser from "./preview/ServerBrowser.ts";
import { resolveSharedPreviewThreadId } from "./preview/SharedThreadScope.ts";
import * as DeviceService from "./device/DeviceService.ts";
import { remoteSshDeviceHosts } from "./device/localSshDeviceHost.ts";
import * as PreviewManager from "./preview/Manager.ts";
import { issueAssetUrl } from "./assets/AssetAccess.ts";
import {
  attachmentRelativePath,
  chatAttachmentStableKey,
  createDeterministicAttachmentId,
} from "./attachmentStore.ts";
import { parseBase64DataUrl } from "./imageMime.ts";
import { deletePendingAttachment, issueAttachmentUploadUrl } from "./assets/AttachmentUpload.ts";
import * as PortScanner from "./preview/PortScanner.ts";
import * as WorkspaceEntries from "./workspace/WorkspaceEntries.ts";
import * as WorkspaceFolders from "./workspace/WorkspaceFolders.ts";
import * as LayoutCommandApprovalWrites from "./workspace/LayoutCommandApprovalWrites.ts";
import * as TaskFolders from "./workspace/TaskFolders.ts";
import * as KnownWorkspaces from "./workspace/KnownWorkspaces.ts";
import * as WorkspaceFileSystem from "./workspace/WorkspaceFileSystem.ts";
import { readWorkflowScript } from "./orchestration-v2/workflowScriptQuery.ts";
import * as WorkspacePaths from "./workspace/WorkspacePaths.ts";
import * as VcsStatusBroadcaster from "./vcs/VcsStatusBroadcaster.ts";
import * as VcsProvisioningService from "./vcs/VcsProvisioningService.ts";
import * as GitWorkflowService from "./git/GitWorkflowService.ts";
import { assertCheckoutIdle } from "./git/sharedCheckoutGuard.ts";
import { refreshPushedPullRequests } from "./git/refreshPushedPullRequests.ts";
import { linkCreatedPullRequest } from "./git/linkCreatedPullRequest.ts";
import * as ReviewService from "./review/ReviewService.ts";
import * as ProjectEnrichmentService from "./project/ProjectEnrichmentService.ts";
import * as ProjectService from "./project/ProjectService.ts";
import { threadWorkspaceRoot } from "./project/threadWorkspaceRoot.ts";
import * as ManagedProjectFolders from "./project/ManagedProjectFolders.ts";
import * as ThreadWorkspaceService from "./project/ThreadWorkspaceService.ts";
import { mutateProjectWithClone } from "./project/ProjectMutation.ts";
import * as ProjectCloneTracker from "./project/ProjectCloneTracker.ts";
import * as RepositoryIdentityResolver from "./project/RepositoryIdentityResolver.ts";
import * as WorktreeSetupTracker from "./project/WorktreeSetupTracker.ts";
import * as ServerEnvironment from "./environment/ServerEnvironment.ts";
import * as PeerConnections from "./peerConnections/PeerConnections.ts";
import * as DirectEndpoints from "./environment/DirectEndpoints.ts";
import * as RemoteOpenTargets from "./environment/RemoteOpenTargets.ts";
import * as DefectReporter from "./observability/DefectReporter.ts";
import * as EventLoopMonitor from "./observability/EventLoopMonitor.ts";
import * as BackgroundPolicy from "./background/BackgroundPolicy.ts";
import * as EnvironmentAuth from "./auth/EnvironmentAuth.ts";
import * as ServerSecretStore from "./auth/ServerSecretStore.ts";
import { requiredScopeForDeviceList, rpcAuthorizationError } from "./auth/RpcAuthorization.ts";
import * as RpcAuthorization from "./auth/RpcAuthorization.ts";
import * as RpcInstrumentation from "./observability/RpcInstrumentation.ts";
import * as ProcessDiagnostics from "./diagnostics/ProcessDiagnostics.ts";
import * as ProcessResourceMonitor from "./diagnostics/ProcessResourceMonitor.ts";
import * as ResourceTelemetry from "./resourceTelemetry/ResourceTelemetry.ts";
import * as HostResources from "./resourceTelemetry/HostResources.ts";
import * as UsageService from "./usage/UsageService.ts";
import * as TraceDiagnostics from "./diagnostics/TraceDiagnostics.ts";
import * as PullRequestService from "./pullRequest/PullRequestService.ts";
import * as IssueService from "./issue/IssueService.ts";
import * as ThreadIssueService from "./orchestration-v2/ThreadIssueService.ts";
import * as IssueTrackerConnections from "./issue/IssueTrackerConnections.ts";
import * as PullRequestReviewGuideService from "./pullRequest/PullRequestReviewGuideService.ts";
import { listLinkedPullRequestThreads } from "./pullRequest/linkedThreads.ts";
import { pullRequestSyncKey } from "./pullRequest/pullRequestSyncKey.ts";
import * as SqlClient from "effect/sql/SqlClient";
import * as PullRequestSyncReactor from "./orchestration-v2/PullRequestSyncReactor.ts";
import * as SourceControlDiscovery from "./sourceControl/SourceControlDiscovery.ts";
import { makeRunEphemeral } from "./textGeneration/EphemeralRun.ts";
import * as TextGenerators from "./textGeneration/TextGenerators.ts";
import * as SourceControlRepositoryService from "./sourceControl/SourceControlRepositoryService.ts";
import * as SourceControlSignIn from "./sourceControl/SourceControlSignIn.ts";
import * as SourceControlBuiltInDrivers from "./sourceControl/builtInDrivers.ts";
import * as SourceControlProviderRegistry from "./sourceControl/SourceControlProviderRegistry.ts";
import * as GitVcsDriver from "./vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "./vcs/VcsDriverRegistry.ts";
import * as VcsProjectConfig from "./vcs/VcsProjectConfig.ts";
import * as PairingGrantStore from "./auth/PairingGrantStore.ts";
import * as SessionStore from "./auth/SessionStore.ts";
import { failEnvironmentAuthInvalid, failEnvironmentInternal } from "./auth/http.ts";
import {
  isDirectRouteRequest,
  isLoopbackPeerRequest,
  isTailscalePeerRequest,
} from "./auth/utils.ts";
import * as SourceControlRateLimit from "@seszat/source-control-core/server/SourceControlRateLimit";
import { isNetworkPath } from "@seszat/shared/path";
import {
  parseSocketAckWindow,
  SOCKET_ACK_WINDOW_QUERY_PARAM,
  SOCKET_FRAME_PARTS_QUERY_PARAM,
  splitLargeSocketFrames,
} from "@seszat/shared/socketFrameParts";
import { sameUsageLimitCommandCoverage, withUsageLimitsCommands } from "@seszat/shared/usageLimits";
import * as AgentSessionScanner from "./project/AgentSessionScanner.ts";
import * as AgentSessionImporter from "./project/AgentSessionImporter.ts";
import * as UsageLimitSources from "./usage/UsageLimitSources.ts";
import { requestUrl } from "./requestUrl.ts";

const CONFIG_DISCOVERY_TIMEOUT = Duration.seconds(5);
const isConversationLocationError = Schema.is(ConversationLocationError);
const isOrchestratorThreadAlreadyExistsError = Schema.is(
  Orchestrator.OrchestratorThreadAlreadyExistsError,
);

const resolveDiscoveryForConfig = <A, E, R>(
  discovery: Effect.Effect<A, E, R>,
  onTimeout: () => A,
) =>
  discovery.pipe(
    Effect.timeoutOption(CONFIG_DISCOVERY_TIMEOUT),
    Effect.map(Option.getOrElse(onTimeout)),
  );

export const resolveAvailableEditorsForConfig = <A, E, R>(
  discovery: Effect.Effect<ReadonlyArray<A>, E, R>,
) => resolveDiscoveryForConfig(discovery, () => []);

// A supplied location id must belong to this conversation and match the editor's directory.
const resolveEditorLocationCwd = (
  conversationLocations: ConversationLocationService["Service"],
  input: EditorSessionOpenInput,
): Effect.Effect<string, EditorSessionLocationError> => {
  const locationId = input.locationId;
  if (!locationId) return Effect.succeed(input.cwd);
  return conversationLocations.attachedCwd(input.threadId, locationId).pipe(
    Effect.orElseSucceed(() => null),
    Effect.flatMap((cwd) => {
      if (cwd === null) {
        return Effect.fail(
          new EditorSessionLocationError({
            reason: "not-attached",
            locationId,
            cwd: input.cwd,
          }),
        );
      }
      return normalizeProjectPathForComparison(cwd) === normalizeProjectPathForComparison(input.cwd)
        ? Effect.succeed(cwd)
        : Effect.fail(
            new EditorSessionLocationError({
              reason: "cwd-mismatch",
              locationId,
              cwd: input.cwd,
            }),
          );
    }),
  );
};

const resolveFileManagerRevealKindForConfig = <E, R>(
  discovery: Effect.Effect<FileManagerRevealKind | undefined, E, R>,
) => resolveDiscoveryForConfig(discovery, () => undefined);

type EditorDiscovery = Pick<
  ExternalLauncher.ExternalLauncher["Service"],
  "resolveAvailableEditors" | "resolveFileManagerRevealKind"
>;

const resolveEditorConfig = Effect.fn("ws.resolveEditorConfig")(function* <E, R>(
  availableEditors: ReadonlyArray<EditorId>,
  revealKind: Effect.Effect<FileManagerRevealKind | undefined, E, R>,
) {
  const fileManagerRevealKind = availableEditors.includes("file-manager")
    ? yield* revealKind
    : undefined;
  return {
    availableEditors,
    ...(fileManagerRevealKind === undefined
      ? {}
      : {
          shellRevealInFileManager: true,
          shellRevealInFileManagerKind: fileManagerRevealKind,
        }),
  };
});

export const withLateConfigDiscovery = <E, R>(
  config: ClientServerConfig,
  liveUpdates: Stream.Stream<ServerConfigStreamEvent, E, R>,
  launcher: EditorDiscovery,
  remoteOpenTargets: Pick<RemoteOpenTargets.RemoteOpenTargets["Service"], "resolveTargets">,
  directEndpoints: Pick<DirectEndpoints.DirectEndpoints["Service"], "resolve">,
  environmentLabel: Effect.Effect<string>,
  scratchRoot: Effect.Effect<Option.Option<string>>,
  options?: { readonly discoveryDeltas?: boolean },
) => {
  const discoveryDeltas = options?.discoveryDeltas === true;
  // A settings change can rename the environment; its label rides along to the accumulator.
  const labelledUpdates = liveUpdates.pipe(
    Stream.mapEffect(
      (
        event,
      ): Effect.Effect<
        | ServerConfigStreamEvent
        | {
            readonly type: "settingsUpdatedWithLabel";
            readonly event: Extract<ServerConfigStreamEvent, { type: "settingsUpdated" }>;
            readonly label: string;
          }
      > =>
        event.type === "settingsUpdated"
          ? Effect.map(environmentLabel, (label) => ({
              type: "settingsUpdatedWithLabel" as const,
              event,
              label,
            }))
          : Effect.succeed(event),
    ),
  );
  const lateEditorConfig = Stream.fromEffect(launcher.resolveAvailableEditors()).pipe(
    Stream.filter(
      (editors) =>
        editors.join() !== config.availableEditors.join() ||
        (editors.includes("file-manager") && config.shellRevealInFileManagerKind === undefined),
    ),
    // Unbounded, unlike the snapshot: this exists to deliver a probe that
    // outlasts the snapshot's timeout.
    Stream.mapEffect((editors) =>
      resolveEditorConfig(editors, launcher.resolveFileManagerRevealKind()),
    ),
    Stream.filter(
      (editorConfig) =>
        editorConfig.availableEditors.join() !== config.availableEditors.join() ||
        editorConfig.shellRevealInFileManagerKind !== config.shellRevealInFileManagerKind,
    ),
    Stream.map((editorConfig) => ({ type: "editorsResolved" as const, editorConfig })),
  );

  const lateRemoteOpenTargets = Stream.fromEffect(remoteOpenTargets.resolveTargets()).pipe(
    Stream.filter(
      (targets) => JSON.stringify(targets) !== JSON.stringify(config.remoteOpenTargets ?? []),
    ),
    Stream.map((targets) => ({ type: "remoteOpenTargetsResolved" as const, targets })),
  );

  const lateDirectEndpoints = Stream.fromEffect(directEndpoints.resolve()).pipe(
    Stream.catchCause(() => Stream.empty),
    Stream.map((endpoints) => ({ type: "directEndpointsResolved" as const, endpoints })),
  );

  // A Git check that timed out during the snapshot left scratch off; deliver it once Git answers.
  const lateScratchRoot =
    config.scratchWorkspaceRoot === undefined
      ? Stream.fromEffect(scratchRoot).pipe(
          Stream.catchCause(() => Stream.empty),
          Stream.filter(Option.isSome),
          Stream.map((root) => ({ type: "scratchRootResolved" as const, root: root.value })),
        )
      : Stream.empty;

  return Stream.merge(
    labelledUpdates,
    Stream.merge(
      lateEditorConfig,
      Stream.merge(lateRemoteOpenTargets, Stream.merge(lateDirectEndpoints, lateScratchRoot)),
    ),
  ).pipe(
    Stream.mapAccum(
      (): ClientServerConfig => config,
      (current, event): readonly [ClientServerConfig, ReadonlyArray<ServerConfigStreamEvent>] => {
        switch (event.type) {
          case "editorsResolved": {
            const {
              availableEditors: _editors,
              shellRevealInFileManager: _reveal,
              shellRevealInFileManagerKind: _revealKind,
              ...rest
            } = current;
            const next = { ...rest, ...event.editorConfig };
            return [
              next,
              [
                discoveryDeltas
                  ? { version: 1, type: "discoveryUpdated", payload: event.editorConfig }
                  : { version: 1, type: "snapshot", config: next },
              ],
            ];
          }
          case "remoteOpenTargetsResolved": {
            const next = { ...current, remoteOpenTargets: event.targets };
            return [
              next,
              [
                discoveryDeltas
                  ? {
                      version: 1,
                      type: "discoveryUpdated",
                      payload: { remoteOpenTargets: event.targets },
                    }
                  : { version: 1, type: "snapshot", config: next },
              ],
            ];
          }
          case "directEndpointsResolved": {
            if (JSON.stringify(current.directEndpoints ?? []) === JSON.stringify(event.endpoints)) {
              return [current, []];
            }
            const next = { ...current, directEndpoints: event.endpoints };
            return [
              next,
              [
                discoveryDeltas
                  ? {
                      version: 1,
                      type: "discoveryUpdated",
                      payload: { directEndpoints: event.endpoints },
                    }
                  : { version: 1, type: "snapshot", config: next },
              ],
            ];
          }
          case "scratchRootResolved": {
            const next = { ...current, scratchWorkspaceRoot: event.root };
            return [next, [{ version: 1, type: "snapshot", config: next }]];
          }
          case "keybindingsUpdated":
            return [{ ...current, ...event.payload }, [event]];
          case "providerStatuses":
            return [{ ...current, providers: event.payload.providers }, [event]];
          case "settingsUpdatedWithLabel": {
            const updated = { ...current, settings: event.event.payload.settings };
            if (event.label === current.environment.label) return [updated, [event.event]];
            // Clients read the environment's label from snapshots, so a rename resends one.
            const next = {
              ...updated,
              environment: { ...current.environment, label: event.label },
            };
            return [next, [{ version: 1, type: "snapshot", config: next }]];
          }
          // Themes and usage-limit sources survive snapshots because snapshots never include them.
          default:
            return [current, [event]];
        }
      },
    ),
  );
};

// Discoveries run side by side so the slowest one, not their sum, bounds the
// server config snapshot. Each degrades on timeout rather than failing it.
const resolveOpenDiscoveryForConfig = <T, D, E1, R1, E2, R2, E3, R3, E4, R4>(discovery: {
  readonly editors: Effect.Effect<ReadonlyArray<EditorId>, E1, R1>;
  readonly fileManagerRevealKind: Effect.Effect<FileManagerRevealKind | undefined, E2, R2>;
  readonly remoteOpenTargets: Effect.Effect<ReadonlyArray<T>, E3, R3>;
  readonly directEndpoints: Effect.Effect<ReadonlyArray<D>, E4, R4>;
}) =>
  Effect.all(
    {
      editorConfig: resolveAvailableEditorsForConfig(discovery.editors).pipe(
        Effect.flatMap((availableEditors) =>
          resolveEditorConfig(
            availableEditors,
            resolveFileManagerRevealKindForConfig(discovery.fileManagerRevealKind),
          ),
        ),
      ),
      // Same discovery-with-timeout treatment as editors: a slow probe must
      // not stall server.getConfig, so it degrades to an empty list.
      remoteOpenTargets: resolveAvailableEditorsForConfig(discovery.remoteOpenTargets),
      directEndpoints: resolveAvailableEditorsForConfig(discovery.directEndpoints),
    },
    { concurrency: "unbounded" },
  ).pipe(Effect.map(({ editorConfig, ...endpoints }) => ({ ...editorConfig, ...endpoints })));
// A failed scan leaves no cwd snapshot, so a client without the machine catalog gets it
// as a pending snapshot, which it shows while it retries the scan.
function workspaceSnapshotOrCatalog(
  provider: ServerProvider,
  cwd: string,
  catalogOnDemand: boolean,
) {
  const snapshots = (provider.workspaceSnapshots ?? []).filter((snapshot) => snapshot.cwd === cwd);
  if (snapshots.length > 0 || !catalogOnDemand) return snapshots;
  return [
    {
      cwd,
      checkedAt: provider.checkedAt,
      slashCommands: provider.slashCommands,
      slashCommandsPending: true,
      skills: provider.skills,
    },
  ];
}

// What an on-demand catalog client keeps of the machine catalog: full entries come from the
// cwd snapshot it fetches, and skill names and labels keep skill links working without one.
function machineCatalogNames(provider: Pick<ServerProvider, "slashCommands" | "skills">) {
  return {
    slashCommands: provider.slashCommands.map(({ name }) => ({ name })),
    skills: provider.skills.map(({ description: _d, shortDescription: _s, ...skill }) => skill),
  };
}

// Stable across restarts, so a client's cached lists stay current until the catalog changes.
// It covers the full entries: a changed description or input hint must reach the client too.
const machineCatalogDigests = new WeakMap<
  ServerProvider["slashCommands"],
  WeakMap<ServerProvider["skills"], string>
>();
function machineCatalogDigest({
  slashCommands,
  skills,
}: Pick<ServerProvider, "slashCommands" | "skills">) {
  let bySkills = machineCatalogDigests.get(slashCommands);
  if (bySkills === undefined) {
    bySkills = new WeakMap();
    machineCatalogDigests.set(slashCommands, bySkills);
  }
  const cached = bySkills.get(skills);
  if (cached !== undefined) return cached;
  const digest = NodeCrypto.createHash("sha256")
    .update(JSON.stringify([slashCommands, skills]))
    .digest("hex")
    .slice(0, 16);
  bySkills.set(skills, digest);
  return digest;
}

// Names, or the digest that stands for them, still change the config when the machine catalog
// does, so the client refetches its cwd snapshot.
function withoutWorkspaceSnapshots(
  providers: ReadonlyArray<ServerProvider>,
  catalogsPerCwd: ReadonlySet<string> = new Set(),
  catalogDigests = false,
): ServerProvider[] {
  return providers.map(({ workspaceSnapshots: _workspaceSnapshots, ...provider }) => {
    if (!catalogsPerCwd.has(provider.instanceId)) return provider;
    return catalogDigests
      ? {
          ...provider,
          // Kept so clients can offer compaction before they load the catalog.
          slashCommands: provider.slashCommands
            .filter(({ name }) => name === "compact")
            .map(({ name }) => ({ name })),
          skills: [],
          catalogDigest: machineCatalogDigest(provider),
        }
      : { ...provider, ...machineCatalogNames(provider) };
  });
}

// Project before computing deltas. A person can choose models and see a limit
// refusal without learning which subscription or hub the owner uses.
function conversationProvider(
  provider: ServerProvider,
  _index: number,
  providers: readonly ServerProvider[],
): ServerProvider {
  const { driver, auth, usageLimits } = provider;
  // The key can contain a home path. Clients only compare membership, so use
  // the first public instance ID in each group instead.
  const groupKey = provider.continuation?.groupKey;
  const group = groupKey && providers.find((p) => p.continuation?.groupKey === groupKey);
  return {
    ...Struct.pick(provider, [
      "instanceId",
      "driver",
      "applicationOnly",
      "enabled",
      "installed",
      "version",
      "checkedAt",
      "status",
      "availability",
      "models",
      "modelsRetained",
      "modelsIncomplete",
      "showInteractionModeToggle",
      "reportsContextWindow",
      "supportedRuntimeModes",
      "supportsConversationRollback",
      "supportsRepositoryFree",
      "supportsMultipleLocations",
      "supportsTextGeneration",
      "investigatesCheckout",
      "slashCommands",
      "skills",
      "workspaceSnapshots",
      "workspaceRescannedAt",
    ]),
    displayName: PROVIDER_DISPLAY_NAMES[driver] ?? driver,
    ...(group && { continuation: { groupKey: group.instanceId } }),
    auth: { status: auth.status },
    subProviders: provider.subProviders?.map(({ name, unavailableReason }) =>
      unavailableReason ? { name, unavailableReason: "Sign-in required" } : { name },
    ),
    ...(usageLimits && {
      usageLimits: {
        checkedAt: usageLimits.checkedAt,
        // OpenCode embeds a Console budget ID. Other drivers use semantic IDs
        // to decide which models are blocked by a window.
        windows: usageLimits.windows.map((window, index) =>
          window.id.startsWith("budget_") ? { ...window, id: `budget_${index}` } : window,
        ),
      },
    }),
  };
}

// A probe that finds nothing new still restamps `checkedAt`. Clients that opt into deltas without
// `checkStampDeltas` get that stamp only once the one they hold is this old, so a quiet provider
// costs a push per interval instead of one per probe.
const CHECKED_AT_ONLY_REFRESH_MS = 5 * 60_000;

const onlyCheckedAtChanged = (
  held: ReadonlyArray<ServerProvider>,
  next: ReadonlyArray<ServerProvider>,
) =>
  held.length === next.length &&
  next.every((provider, index) => {
    const base = held[index];
    if (base === undefined || base.instanceId !== provider.instanceId) return false;
    const elapsed = Date.parse(provider.checkedAt) - Date.parse(base.checkedAt);
    if (!(elapsed >= 0 && elapsed < CHECKED_AT_ONLY_REFRESH_MS)) {
      return false;
    }
    return (
      JSON.stringify({ ...base, checkedAt: "" }) === JSON.stringify({ ...provider, checkedAt: "" })
    );
  });

// Deltas are taken from the state this client last received, which a late snapshot replaces for providers.
const withConfigDeltas = (
  sentProviders: ReadonlyArray<ServerProvider>,
  options: {
    readonly providerStatusDeltas: boolean;
    readonly checkStampDeltas: boolean;
  },
) =>
  Stream.mapAccum(
    () => ({
      providers: sentProviders,
      usageLimitSources: undefined as ReadonlyArray<UsageLimitSourceSnapshot> | undefined,
    }),
    (
      state,
      event: ServerConfigStreamEvent,
    ): readonly [
      {
        readonly providers: ReadonlyArray<ServerProvider>;
        readonly usageLimitSources: ReadonlyArray<UsageLimitSourceSnapshot> | undefined;
      },
      ReadonlyArray<ServerConfigStreamEvent>,
    ] => {
      switch (event.type) {
        case "snapshot":
          return [{ ...state, providers: event.config.providers }, [event]];
        case "providerStatuses": {
          const { providers } = event.payload;
          if (
            options.checkStampDeltas &&
            sameProvidersIgnoringCheckedAt(state.providers, providers)
          ) {
            const stamps = serverProviderCheckStamps(state.providers, providers);
            return [
              { ...state, providers },
              stamps.length === 0
                ? []
                : [{ version: 1, type: "checkStampsUpdated", payload: { providers: stamps } }],
            ];
          }
          if (options.providerStatusDeltas) {
            if (!options.checkStampDeltas && onlyCheckedAtChanged(state.providers, providers)) {
              return [state, []];
            }
            return [
              { ...state, providers },
              [
                {
                  version: 1,
                  type: "providerStatusDeltas",
                  payload: { providers: serverProviderDeltas(state.providers, providers) },
                },
              ],
            ];
          }
          return [{ ...state, providers }, [event]];
        }
        case "usageLimitSourcesUpdated": {
          const { sources } = event.payload;
          if (
            options.checkStampDeltas &&
            state.usageLimitSources !== undefined &&
            sameUsageLimitSourcesIgnoringCheckedAt(state.usageLimitSources, sources)
          ) {
            const stamps = usageLimitSourceCheckStamps(state.usageLimitSources, sources);
            return [
              { ...state, usageLimitSources: sources },
              stamps.length === 0
                ? []
                : [
                    {
                      version: 1,
                      type: "checkStampsUpdated",
                      payload: { usageLimitSources: stamps },
                    },
                  ],
            ];
          }
          return [{ ...state, usageLimitSources: sources }, [event]];
        }
        default:
          return [state, [event]];
      }
    },
  );

const compactKeybindingsResult = <T extends { readonly keybindings: ResolvedKeybindingsConfig }>(
  result: T,
  input: {
    readonly overridesOnly?: boolean;
    readonly keybindingsDefaultsDigest?: string;
  },
) => {
  if (
    input.overridesOnly !== true ||
    input.keybindingsDefaultsDigest !== KEYBINDINGS_DEFAULTS_DIGEST
  ) {
    return result;
  }
  const extracted = extractKeybindingOverrides(result.keybindings);
  return extracted === result.keybindings
    ? result
    : { ...result, keybindings: extracted, overridesOnly: true as const };
};

// Runs outermost after discovery and provider deltas so internal comparisons stay uncompacted.
const withCompactServerConfigStream = (options: {
  readonly keybindingsOverridesOnly: boolean;
  readonly modelCapabilityProfiles: boolean;
  readonly sparseSettings: boolean;
}) =>
  Stream.mapAccum(
    (): ContractServerSettings | undefined => undefined,
    (
      lastSentSettings,
      event: ServerConfigStreamEvent,
    ): readonly [ContractServerSettings | undefined, ReadonlyArray<ServerConfigStreamEvent>] => {
      switch (event.type) {
        case "snapshot": {
          const nextSettings = event.config.settings;
          const extractedKeybindings = options.keybindingsOverridesOnly
            ? extractKeybindingOverrides(event.config.keybindings)
            : event.config.keybindings;
          const keybindingsCompacted =
            options.keybindingsOverridesOnly && extractedKeybindings !== event.config.keybindings;
          const compactedProviders = options.modelCapabilityProfiles
            ? compactProviderModelCapabilities(event.config.providers)
            : { providers: event.config.providers };
          if (
            !keybindingsCompacted &&
            compactedProviders.modelCapabilityProfiles === undefined &&
            !options.sparseSettings
          ) {
            return [nextSettings, [event]];
          }
          const { settings, ...restConfig } = event.config;
          const compactConfig: CompactServerConfig = {
            ...restConfig,
            keybindings: extractedKeybindings,
            ...(keybindingsCompacted ? { keybindingsOverridesOnly: true as const } : {}),
            providers: compactedProviders.providers,
            ...(options.sparseSettings
              ? { sparseSettings: encodeSparseServerSettings(settings) }
              : { settings }),
            ...(compactedProviders.modelCapabilityProfiles === undefined
              ? {}
              : { modelCapabilityProfiles: compactedProviders.modelCapabilityProfiles }),
          };
          return [nextSettings, [{ version: 1, type: "compactSnapshot", config: compactConfig }]];
        }
        case "keybindingsUpdated": {
          if (!options.keybindingsOverridesOnly) return [lastSentSettings, [event]];
          const extracted = extractKeybindingOverrides(event.payload.keybindings);
          if (extracted === event.payload.keybindings) {
            return [lastSentSettings, [event]];
          }
          return [
            lastSentSettings,
            [
              {
                version: 1,
                type: "keybindingsUpdated",
                payload: {
                  keybindings: extracted,
                  issues: event.payload.issues,
                  overridesOnly: true as const,
                },
              },
            ],
          ];
        }
        case "providerStatuses": {
          if (!options.modelCapabilityProfiles) return [lastSentSettings, [event]];
          const compacted = compactProviderModelCapabilities(event.payload.providers);
          return [
            lastSentSettings,
            [
              compacted.modelCapabilityProfiles === undefined
                ? event
                : {
                    version: 1,
                    type: "providerStatuses",
                    payload: {
                      providers: compacted.providers,
                      modelCapabilityProfiles: compacted.modelCapabilityProfiles,
                    },
                  },
            ],
          ];
        }
        case "providerStatusDeltas": {
          if (!options.modelCapabilityProfiles) return [lastSentSettings, [event]];
          const compacted = compactProviderModelCapabilities(event.payload.providers);
          return [
            lastSentSettings,
            [
              compacted.modelCapabilityProfiles === undefined
                ? event
                : {
                    version: 1,
                    type: "providerStatusDeltas",
                    payload: {
                      providers: compacted.providers,
                      modelCapabilityProfiles: compacted.modelCapabilityProfiles,
                    },
                  },
            ],
          ];
        }
        case "settingsUpdated": {
          const nextSettings = event.payload.settings;
          if (!options.sparseSettings || lastSentSettings === undefined) {
            return [nextSettings, [event]];
          }
          return [
            nextSettings,
            [
              {
                version: 1,
                type: "settingsPatched",
                payload: diffServerSettingsWire(lastSentSettings, nextSettings),
              },
            ],
          ];
        }
        default:
          return [lastSentSettings, [event]];
      }
    },
  );

function sameJsonValue(left: unknown, right: unknown, ignoreCheckedAt = false): boolean {
  if (Object.is(left, right)) return true;
  if (typeof left !== "object" || typeof right !== "object" || left === null || right === null) {
    return false;
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) {
      return false;
    }
    for (let index = 0; index < left.length; index += 1) {
      if (!sameJsonValue(left[index], right[index], ignoreCheckedAt)) return false;
    }
    return true;
  }
  const before = left as Record<string, unknown>;
  const after = right as Record<string, unknown>;
  for (const key of Object.keys(before)) {
    if (ignoreCheckedAt && key === "checkedAt") continue;
    if (
      !sameJsonValue(
        before[key],
        Object.hasOwn(after, key) ? after[key] : undefined,
        ignoreCheckedAt,
      )
    ) {
      return false;
    }
  }
  for (const key of Object.keys(after)) {
    if (ignoreCheckedAt && key === "checkedAt") continue;
    if (!Object.hasOwn(before, key) && after[key] !== undefined) {
      return false;
    }
  }
  return true;
}

function sameUsageLimitSourcesIgnoringCheckedAt(
  previous: ReadonlyArray<UsageLimitSourceSnapshot>,
  next: ReadonlyArray<UsageLimitSourceSnapshot>,
): boolean {
  return sameJsonValue(previous, next, true);
}

const PROVIDER_CHECKED_AT_ONLY_KEYS = new Set(["usageLimits", "versionAdvisory"]);

// Keep workspaceSnapshots[].checkedAt sensitive so legacy non-on-demand clients still observe rescans.
function sameProviderObjectIgnoringCheckedAt(
  left: object,
  right: object,
  nested: boolean,
): boolean {
  if (Object.is(left, right)) return true;
  const before = left as Record<string, unknown>;
  const after = right as Record<string, unknown>;
  const compareKey = (key: string): boolean => {
    if (key === "checkedAt") return true;
    const prevValue = Object.hasOwn(before, key) ? before[key] : undefined;
    const nextValue = Object.hasOwn(after, key) ? after[key] : undefined;
    if (Object.is(prevValue, nextValue)) return true;
    if (
      !nested &&
      PROVIDER_CHECKED_AT_ONLY_KEYS.has(key) &&
      typeof prevValue === "object" &&
      typeof nextValue === "object" &&
      prevValue !== null &&
      nextValue !== null &&
      !Array.isArray(prevValue) &&
      !Array.isArray(nextValue)
    ) {
      return sameProviderObjectIgnoringCheckedAt(prevValue, nextValue, true);
    }
    return sameJsonValue(prevValue, nextValue);
  };
  for (const key of Object.keys(before)) {
    if (!compareKey(key)) return false;
  }
  for (const key of Object.keys(after)) {
    if (!Object.hasOwn(before, key) && !compareKey(key)) return false;
  }
  return true;
}

function sameProvidersIgnoringCheckedAt(
  previous: ReadonlyArray<ServerProvider>,
  next: ReadonlyArray<ServerProvider>,
): boolean {
  if (previous === next) return true;
  if (previous.length !== next.length) return false;
  for (let index = 0; index < previous.length; index += 1) {
    if (!sameProviderObjectIgnoringCheckedAt(previous[index]!, next[index]!, false)) {
      return false;
    }
  }
  return true;
}

function unexpectedCompatibilityError(error: never): never {
  throw new Error(`Unhandled compatibility error: ${String(error)}`);
}

const persistChatAttachments = Effect.fn("ws.assets.persistChatAttachments")(function* (input: {
  readonly threadId: ThreadId;
  readonly messageId: MessageId;
  readonly attachments: ReadonlyArray<{
    readonly type: "image";
    readonly name: string;
    readonly mimeType: string;
    readonly sizeBytes: number;
    readonly dataUrl: string;
  }>;
}) {
  const config = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  return yield* Effect.forEach(
    input.attachments.map((attachment, index) => ({ attachment, index })),
    Effect.fn("ws.assets.persistChatAttachment")(function* ({ attachment, index }) {
      const parsed = parseBase64DataUrl(attachment.dataUrl);
      if (parsed === null || parsed.mimeType !== attachment.mimeType.toLowerCase()) {
        return yield* new PersistChatAttachmentsError({
          message: `Attachment ${attachment.name} has an invalid image payload.`,
        });
      }
      const bytes = yield* Effect.fromResult(Base64.decode(parsed.base64)).pipe(
        Effect.mapError(
          (cause) =>
            new PersistChatAttachmentsError({
              message: `Attachment ${attachment.name} is not valid base64.`,
              cause,
            }),
        ),
      );
      if (bytes.byteLength !== attachment.sizeBytes) {
        return yield* new PersistChatAttachmentsError({
          message: `Attachment ${attachment.name} size does not match its payload.`,
        });
      }
      const rawId = createDeterministicAttachmentId(
        input.threadId,
        chatAttachmentStableKey(input.messageId, index, bytes),
      );
      if (rawId === null) {
        return yield* new PersistChatAttachmentsError({
          message: "Could not allocate an attachment identifier.",
        });
      }
      const persisted = {
        type: "image" as const,
        id: ChatAttachmentId.make(rawId),
        name: attachment.name,
        mimeType: attachment.mimeType,
        sizeBytes: attachment.sizeBytes,
      };
      yield* fileSystem
        .writeFile(path.join(config.attachmentsDir, attachmentRelativePath(persisted)!), bytes)
        .pipe(
          Effect.mapError(
            (cause) =>
              new PersistChatAttachmentsError({
                message: `Could not persist attachment ${attachment.name}.`,
                cause,
              }),
          ),
        );
      return persisted;
    }),
    { concurrency: 2 },
  );
});

function projectEntriesFailureContext(error: WorkspaceEntries.WorkspaceEntriesError): {
  readonly failure: ProjectEntriesFailure;
  readonly normalizedCwd?: string;
  readonly timeout?: string;
  readonly detail?: string;
} {
  switch (error._tag) {
    case "WorkspaceRootNotExistsError":
      return {
        failure: "workspace_root_not_found",
        normalizedCwd: error.normalizedWorkspaceRoot,
      };
    case "WorkspaceRootCreateFailedError":
      return {
        failure: "workspace_root_create_failed",
        normalizedCwd: error.normalizedWorkspaceRoot,
      };
    case "WorkspaceRootStatFailedError":
      return {
        failure: "workspace_root_stat_failed",
        normalizedCwd: error.normalizedWorkspaceRoot,
        detail: error.phase,
      };
    case "WorkspaceRootNotDirectoryError":
      return {
        failure: "workspace_root_not_directory",
        normalizedCwd: error.normalizedWorkspaceRoot,
      };
    case "WorkspaceEntriesReadDirectoryError":
      return {
        failure: "directory_list_failed",
        ...(error.cwd !== undefined ? { normalizedCwd: error.cwd } : {}),
        detail: error.message,
      };
    case "WorkspaceSearchIndexCreateFailed":
      return {
        failure: "search_index_create_failed",
        normalizedCwd: error.cwd,
        detail: error.reason,
      };
    case "WorkspaceSearchIndexScanTimedOut":
      return {
        failure: "search_index_scan_timed_out",
        normalizedCwd: error.cwd,
        timeout: error.timeout,
      };
    case "WorkspaceSearchIndexSearchFailed":
      return {
        failure: "search_index_search_failed",
        normalizedCwd: error.cwd,
        detail: error.reason,
      };
    default:
      return unexpectedCompatibilityError(error);
  }
}

function filesystemBrowseFailureContext(error: WorkspaceEntries.WorkspaceEntriesBrowseError): {
  readonly failure: FilesystemBrowseFailure;
  readonly parentPath?: string;
  readonly platform?: string;
  readonly pathMissing?: boolean;
} {
  switch (error._tag) {
    case "WorkspaceEntriesWindowsPathUnsupportedError":
      return { failure: "windows_path_unsupported", platform: error.platform };
    case "WorkspaceEntriesCurrentProjectRequiredError":
      return { failure: "current_project_required" };
    case "WorkspaceEntriesReadDirectoryError":
      return {
        failure: "read_directory_failed",
        parentPath: error.parentPath,
        ...(error.pathMissing ? { pathMissing: true } : {}),
      };
    default:
      return unexpectedCompatibilityError(error);
  }
}

function projectFileFailureContext(
  error:
    | WorkspaceFileSystem.WorkspaceFileSystemError
    | WorkspacePaths.WorkspacePathOutsideRootError
    | KnownWorkspaces.UnknownWorkspaceError,
): {
  readonly failure: ProjectFileFailure;
  readonly message?: string;
  readonly resolvedPath?: string;
  readonly resolvedWorkspaceRoot?: string;
  readonly operation?: ProjectFileOperation;
  readonly operationPath?: string;
} {
  switch (error._tag) {
    case "WorkspacePathOutsideRootError":
    case "UnknownWorkspaceError":
      return { failure: "workspace_path_outside_root" };
    case "ForgeMirrorReadOnlyError":
      return { failure: "operation_failed", resolvedPath: error.path, message: error.message };
    case "WorkspaceFileSystemOperationError":
      return {
        failure: "operation_failed",
        resolvedPath: error.resolvedPath,
        operation: error.operation,
        operationPath: error.operationPath,
      };
    case "WorkspaceFilePathEscapeError":
      return {
        failure: "resolved_path_outside_root",
        resolvedPath: error.resolvedPath,
        resolvedWorkspaceRoot: error.resolvedWorkspaceRoot,
      };
    case "WorkspacePathNotFileError":
      return { failure: "path_not_file", resolvedPath: error.resolvedPath };
    case "WorkspaceBinaryFileError":
      return { failure: "binary_file", resolvedPath: error.resolvedPath };
    default:
      return unexpectedCompatibilityError(error);
  }
}

const PROVIDER_STATUS_DEBOUNCE_MS = 200;

// Middleware added later wraps middleware added earlier, so instrumentation wraps authorization.
const ServerWsRpcGroup = WsRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation);
// Handlers are built per group (see `WsRpcGroup`); the server serves the whole group.
const ServerWsRpcGroups = {
  server: WsServerRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation),
  pullRequest: WsPullRequestRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation),
  workspace: WsWorkspaceRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation),
  session: WsSessionRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation),
  seszat: WsSeszatRpcGroup.middleware(RpcInstrumentation.RpcInstrumentation),
};
function toAuthAccessStreamEvent(
  change: PairingGrantStore.BootstrapCredentialChange | SessionStore.SessionCredentialChange,
  revision: number,
  currentSessionId: AuthSessionId,
): AuthAccessStreamEvent {
  switch (change.type) {
    case "pairingLinkUpserted":
      return {
        version: 1,
        revision,
        type: "pairingLinkUpserted",
        payload: { ...change.pairingLink, ...authScopeResponse(change.pairingLink.scopes) },
      };
    case "pairingLinkRemoved":
      return {
        version: 1,
        revision,
        type: "pairingLinkRemoved",
        payload: { id: change.id },
      };
    case "clientUpserted":
      return {
        version: 1,
        revision,
        type: "clientUpserted",
        payload: {
          ...change.clientSession,
          ...authScopeResponse(change.clientSession.scopes),
          current: change.clientSession.sessionId === currentSessionId,
        },
      };
    case "clientRemoved":
      return {
        version: 1,
        revision,
        type: "clientRemoved",
        payload: { sessionId: change.sessionId },
      };
  }
}

export function hasCompatibleOrchestrationProtocol(url: URL): boolean {
  return (
    url.searchParams.get(ORCHESTRATION_PROTOCOL_QUERY_PARAM) ===
    String(ORCHESTRATION_PROTOCOL_VERSION)
  );
}

/**
 * Config-stream events for live machine state the snapshot never carries, each
 * gated on the subscriber's capability flag: an already-shipped client decodes
 * this stream against the older event union and its whole config subscription
 * dies on an unknown member.
 */
export function capabilityGatedConfigUpdates(
  input: {
    readonly environmentThemes?: boolean | undefined;
    readonly usageLimitSources?: boolean | undefined;
  },
  streams: {
    readonly environmentThemes: EnvironmentTheme.EnvironmentThemeService["Service"]["streamChanges"];
    readonly usageLimitSources: UsageLimitSources.UsageLimitSources["Service"]["streamChanges"];
  },
) {
  const themes = streams.environmentThemes.pipe(
    Stream.map((themes) => ({
      version: 1 as const,
      type: "environmentThemesUpdated" as const,
      payload: { themes },
    })),
  );
  const sources = streams.usageLimitSources.pipe(
    Stream.map((sources) => ({
      version: 1 as const,
      type: "usageLimitSourcesUpdated" as const,
      payload: { sources },
    })),
  );
  return Stream.merge(
    input.environmentThemes === true ? themes : Stream.empty,
    input.usageLimitSources === true ? sources : Stream.empty,
  );
}

function readSettingsClient(url: URL) {
  const capabilities = url.searchParams.get(CLIENT_CAPABILITIES_QUERY_PARAM)?.split(",") ?? [];
  return {
    secretReferences: capabilities.includes(SETTINGS_SECRET_REFERENCES_CAPABILITY),
    httpUsageLimitSources: capabilities.includes(HTTP_USAGE_LIMIT_SOURCES_CAPABILITY),
  };
}

export function shouldUseBoundedThreadSnapshot(input: {
  readonly acceptBoundedSnapshot?: boolean;
  readonly acceptDeferredWork?: boolean;
}): boolean {
  return input.acceptBoundedSnapshot === true;
}

const enrichProjectShells = Effect.fn("ws.orchestrationV2.enrichProjectShells")(
  (projects: ReadonlyArray<OrchestrationProjectShell>) =>
    Effect.flatMap(ProjectEnrichmentService.ProjectEnrichmentService, (projectEnrichment) =>
      Effect.forEach(
        projects,
        (project) =>
          projectEnrichment.getAvailable(project.workspaceRoot).pipe(
            Effect.map((enrichment) => ({
              project: {
                ...project,
                repositoryIdentity: enrichment.repositoryIdentity,
              },
              repositoryIdentityResolved: enrichment.repositoryIdentityResolved,
            })),
          ),
        { concurrency: 16 },
      ).pipe(
        Effect.map((enriched) => ({
          projects: enriched.map((entry) => entry.project),
          resolvedRepositoryIdentityRoots: enriched
            .filter((entry) => entry.repositoryIdentityResolved)
            .map((entry) => entry.project.workspaceRoot),
        })),
      ),
    ),
);

export const subscribeOrchestrationV2Thread = Effect.fn("ws.orchestrationV2.subscribeThread")(
  function* (
    input: {
      readonly threadId: ThreadId;
      readonly afterSequence?: number;
      readonly requestCompletionMarker?: boolean;
      readonly acceptBoundedSnapshot?: boolean;
      readonly acceptDeferredWork?: boolean;
      readonly acceptDeferredTurns?: boolean;
      readonly acceptCompactTurnItems?: boolean;
      readonly acceptDedupedBodies?: boolean;
      readonly acceptCompactIds?: boolean;
      readonly acceptTextDeltas?: boolean;
      readonly acceptCompactItemBodies?: boolean;
      readonly acceptPrunedOffWindowMessages?: boolean;
      readonly acceptHistoryGap?: boolean;
    },
    preloadAdapter?: ProviderRegistry.ProviderRegistry["Service"]["preloadAdapter"],
  ) {
    const threadManagement = yield* ThreadManagementService.ThreadManagementService;
    const dedupeBodies = input.acceptDedupedBodies === true;
    const textDeltas = input.acceptTextDeltas === true;
    const compactItemBodies = input.acceptCompactItemBodies === true;
    const pruneOffWindowMessages =
      input.acceptBoundedSnapshot === true && input.acceptPrunedOffWindowMessages === true;
    // Replay, snapshot, and live tail share one encoder and deduper: each must see every delivered record.
    // Compact after delta encoding: a settling item's final chunk must match its full streamed text.
    const withLiveDedupe = <E, R>(stream: Stream.Stream<OrchestrationV2ThreadStreamItem, E, R>) => {
      const withDeltas = textDeltas ? withLiveTextDeltas(stream) : stream;
      const compacted = compactItemBodies
        ? Stream.map(withDeltas, compactThreadStreamItemForWire)
        : withDeltas;
      return dedupeBodies
        ? Stream.suspend(() => Stream.map(compacted, makeLiveBodyDeduper()))
        : compacted;
    };
    const applicationEvents = yield* OrchestrationEventStore.OrchestrationEventStore;

    yield* Effect.annotateCurrentSpan({
      "orchestration_v2.thread_id": input.threadId,
    });
    const eventStreamFrom = (afterSequence: number) =>
      threadManagement
        .streamStoredEventsFrom({
          threadId: input.threadId,
          afterSequence,
        })
        .pipe(
          Stream.map(threadStreamEventItem),
          coalesceThreadLiveStream,
          Stream.mapError(
            (cause) =>
              new OrchestrationV2GetThreadProjectionError({
                threadId: input.threadId,
                message: `Failed while streaming orchestration V2 thread ${input.threadId}`,
                cause,
              }),
          ),
        );

    const loadReplayThrough = (afterSequence: number, throughSequence: number) =>
      applicationEvents
        .readAgentEvents({
          threadId: input.threadId,
          afterSequence,
          throughSequence,
          limit: THREAD_RESUME_MAX_REPLAY_EVENTS + 1,
          // Downgrades can leave unknown rows; skip them and resume live from highWater so later events survive.
          skipUnknownEventTypes: true,
        })
        .pipe(
          Stream.map((stored) => ({
            kind: "event" as const,
            sequence: stored.sequence,
            event: projectDomainEventForWire(stored.event),
          })),
          Stream.runCollect,
          Effect.map((items) => Array.from(items)),
          Effect.mapError(
            (cause) =>
              new OrchestrationV2GetThreadProjectionError({
                threadId: input.threadId,
                message: `Failed while replaying orchestration V2 thread ${input.threadId}`,
                cause,
              }),
          ),
        );

    // The marker shares the initial chunk, so RPC sends it without waiting for an Ack.
    const initialThenLive = (
      items: ReadonlyArray<OrchestrationV2ThreadStreamItem>,
      liveAfterSequence: number,
    ) =>
      rpcInitialItems(
        input.requestCompletionMarker === true
          ? [...items, { kind: "synchronized" as const }]
          : items,
      ).pipe(Stream.concat(eventStreamFrom(liveAfterSequence)), withLiveDedupe);

    const snapshotThenLive = Effect.fn("ws.orchestrationV2.threadSnapshotThenLive")(function* () {
      const useBoundedSnapshot = shouldUseBoundedThreadSnapshot(input);
      const snapshot = yield* (
        useBoundedSnapshot
          ? threadManagement.getThreadSnapshotWindow(input.threadId, {
              rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
              deferWork:
                input.acceptDeferredWork === true
                  ? input.acceptDeferredTurns === true
                    ? "turn"
                    : true
                  : false,
              pruneOffWindowMessages,
              detachPrompt: input.acceptHistoryGap === true,
              userTurnLimit: THREAD_HISTORY_PAGE_POLICY.maxUserTurns,
            })
          : threadManagement.getThreadSnapshot(input.threadId)
      ).pipe(
        Effect.mapError(
          (cause) =>
            new OrchestrationV2GetThreadProjectionError({
              threadId: input.threadId,
              message: `Failed to load orchestration V2 thread ${input.threadId}`,
              cause,
            }),
        ),
      );
      if (preloadAdapter)
        yield* preloadAdapter(snapshot.projection.thread.modelSelection.instanceId);
      const { snapshotSequence } = snapshot;
      const snapshotItem = useBoundedSnapshot
        ? buildBoundedThreadStreamSnapshot({
            ...snapshot,
            compactTurnItems: input.acceptCompactTurnItems === true,
            dedupeBodies,
            compactIds: input.acceptCompactIds === true,
            compactItemBodies,
            pruneOffWindowMessages,
          })
        : (() => {
            const projection = projectThreadProjectionForWire(snapshot.projection, {
              compactItemBodies,
            });
            return {
              kind: "snapshot" as const,
              snapshotSequence,
              projection: dedupeBodies ? dedupeSnapshotBodies(projection) : projection,
            };
          })();
      return initialThenLive([snapshotItem], snapshotSequence);
    });

    // Subscribe before reading persisted events to retain concurrent publishes; clients dedupe overlap by sequence.
    if (input.afterSequence !== undefined) {
      const highWater = yield* applicationEvents.latestAgentSequence(input.threadId).pipe(
        Effect.mapError(
          (cause) =>
            new OrchestrationV2GetThreadProjectionError({
              threadId: input.threadId,
              message: `Failed to prepare orchestration V2 thread ${input.threadId} replay`,
              cause,
            }),
        ),
      );
      const prunedThrough = yield* applicationEvents.prunedThroughSequence.pipe(
        Effect.mapError(
          (cause) =>
            new OrchestrationV2GetThreadProjectionError({
              threadId: input.threadId,
              message: `Failed to prepare orchestration V2 thread ${input.threadId} replay`,
              cause,
            }),
        ),
      );
      // An idle thread's cursor sits at its own high-water: nothing was missed, so replay nothing.
      if (
        input.afterSequence > highWater ||
        (input.afterSequence < highWater && input.afterSequence < prunedThrough)
      ) {
        return yield* snapshotThenLive();
      }
      const stats = yield* applicationEvents
        .getAgentReplayStats({
          threadId: input.threadId,
          afterSequence: input.afterSequence,
          throughSequence: highWater,
          maxEvents: THREAD_RESUME_MAX_REPLAY_EVENTS,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2GetThreadProjectionError({
                threadId: input.threadId,
                message: `Failed to measure orchestration V2 thread ${input.threadId} replay`,
                cause,
              }),
          ),
        );
      // Bound stored and projected payload bytes separately; neither bounds process memory.
      if (
        stats.eventCount > THREAD_RESUME_MAX_REPLAY_EVENTS ||
        !isThreadReplayRawPayloadSafe(stats.rawPayloadBytes)
      ) {
        return yield* snapshotThenLive();
      }
      if (stats.hasCreateEvent) {
        const shell = yield* threadManagement.getThreadShell(input.threadId).pipe(
          Effect.mapError(
            (cause) =>
              new OrchestrationV2GetThreadProjectionError({
                threadId: input.threadId,
                message: `Failed to locate recreated orchestration V2 thread ${input.threadId}`,
                cause,
              }),
          ),
        );
        // Retained creation events may describe deleted threads; replace replay only if a snapshot exists.
        if (shell !== null) return yield* snapshotThenLive();
      }
      const replayed = yield* loadReplayThrough(input.afterSequence, highWater);
      // Pruning publishes its boundary before deleting, so a pass during the read shows up here.
      if (
        input.afterSequence < highWater &&
        input.afterSequence <
          (yield* applicationEvents.prunedThroughSequence.pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetThreadProjectionError({
                  threadId: input.threadId,
                  message: `Failed to prepare orchestration V2 thread ${input.threadId} replay`,
                  cause,
                }),
            ),
          ))
      ) {
        return yield* snapshotThenLive();
      }
      // A deleted thread reads as gone: its replay starts at the deletion.
      const deletion = replayed.findLastIndex((item) => item.event.type === "thread.deleted");
      const replay = coalesceLiveUpdatedEvents(
        deletion === -1 ? replayed : replayed.slice(deletion),
      );
      const plan = decideThreadResume({
        afterSequence: input.afterSequence,
        highWater,
        replayEventCount: replay.length,
        replayEncodedBytes: threadReplayEncodedBytes(replay),
      });
      if (plan.mode === "snapshot") {
        return yield* snapshotThenLive();
      }
      return initialThenLive(replay, highWater);
    }

    return yield* snapshotThenLive();
  },
);

// Subscribers receive the same committed object. Share the compact identity, so
// neither slow consumers nor reads waiting on SQLite keep transcript bodies alive.
const liveShellEvents = new WeakMap<ApplicationStoredEvent, ShellApplicationEvent>();
const projectLiveShellEvent = (stored: ApplicationStoredEvent) => {
  const existing = liveShellEvents.get(stored);
  if (existing) return existing;
  const compact = toShellApplicationEvent(stored);
  liveShellEvents.set(stored, compact);
  return compact;
};
type ShellRead = ReturnType<
  ThreadManagementService.ThreadManagementService["Service"]["getThreadShell"]
>;
const shellReads = new WeakMap<
  Extract<ShellApplicationEvent, { event: unknown }>["event"],
  ShellRead
>();

export const subscribeOrchestrationV2Shell = Effect.fn("ws.orchestrationV2.subscribeShell")(
  function* (input: {
    readonly afterSequence?: number;
    readonly httpSnapshotFallback?: true;
    readonly knownProjectIdentities?: string;
    readonly requestCompletionMarker?: boolean;
    readonly omitIdleSubagents?: boolean;
    readonly omitOlderSettled?: boolean;
    readonly compactShell?: boolean;
    readonly compactIds?: boolean;
    readonly acceptShellDeltas?: boolean;
  }) {
    const sql = yield* SqlClient.SqlClient;
    const threadManagement = yield* ThreadManagementService.ThreadManagementService;
    const applicationEvents = yield* OrchestrationEventStore.OrchestrationEventStore;
    const projects = yield* ProjectStore.ProjectStoreV2;
    const projectService = yield* ProjectService.ProjectService;
    const projectEnrichment = yield* ProjectEnrichmentService.ProjectEnrichmentService;
    let subagentThreadIds = new Set<string>();
    const filterSubagentTranscript = (stored: ApplicationStoredEvent) =>
      shouldPublishShellApplicationEvent(stored, subagentThreadIds);

    const enrichmentChanges = yield* projectEnrichment.subscribeChanges;
    const loadProjectMetadataSnapshot = Effect.fn("ws.orchestrationV2.loadProjectMetadataSnapshot")(
      function* (snapshotSequence: number) {
        const enriched = yield* enrichProjectShells(yield* projects.listShells());
        return {
          snapshot: {
            schemaVersion: ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION,
            snapshotSequence,
            projects: enriched.projects,
            threads: [],
            archivedThreads: [],
          } as OrchestrationV2ShellSnapshot,
          resolvedRepositoryIdentityRoots: enriched.resolvedRepositoryIdentityRoots,
        };
      },
    );
    const loadSnapshot = Effect.fn("ws.orchestrationV2.loadShellSnapshot")(function* () {
      const forSubscriber = yield* loadSubscriberShellSnapshot({
        sql,
        listShellIndex: threadManagement.listActiveShellIndex(),
        readThreads: (threadIds) =>
          threadManagement.readShellSnapshot({
            location: "active",
            ...(threadIds === undefined ? {} : { threadIds }),
          }),
        listProjects: projects.listShells(),
        latestSequence: applicationEvents.latestApplicationSequence,
        options: {
          omitIdleSubagents: input.omitIdleSubagents === true,
          omitOlderSettled: input.omitOlderSettled === true,
        },
      });
      subagentThreadIds = forSubscriber.subagentThreadIds;
      const enriched = yield* enrichProjectShells(forSubscriber.snapshot.projects);
      return {
        snapshot: {
          ...forSubscriber.snapshot,
          projects: enriched.projects,
        } as OrchestrationV2ShellSnapshot,
        resolvedRepositoryIdentityRoots: enriched.resolvedRepositoryIdentityRoots,
      };
    });
    const projectItem = Effect.fn("ws.orchestrationV2.projectShellItem")(function* (
      stored: Extract<ShellApplicationEvent, { readonly aggregateKind: "project" }>,
    ) {
      if (stored.type === "project.deleted") {
        return {
          kind: "project.removed" as const,
          sequence: stored.sequence,
          projectId: stored.aggregateId,
        };
      }
      const project = yield* projectService.getShell(stored.aggregateId);
      return Option.match(project, {
        onNone: () => ({
          kind: "project.removed" as const,
          sequence: stored.sequence,
          projectId: stored.aggregateId,
        }),
        onSome: (value) => ({
          kind: "project.updated" as const,
          sequence: stored.sequence,
          project: value,
        }),
      });
    });

    const projectShellItems = Effect.fn("ws.orchestrationV2.projectShellItems")(function* (
      events: ReadonlyArray<ShellApplicationEvent>,
    ) {
      const coalesced = coalesceShellApplicationEvents(events);
      const missing = coalesced.flatMap((stored) =>
        "event" in stored && !shellReads.has(stored.event) ? [stored.event] : [],
      );
      // Share work only for this exact commit. Each socket still filters and
      // coalesces independently, and a new commit gets its own read immediately.
      if (missing.length > 0) {
        const threadIds = missing.map(({ threadId }) => threadId);
        const readBatch = yield* Effect.cached(
          threadIds.length > 1
            ? threadManagement.getShellSnapshot({ threadIds }).pipe(
                Effect.map(
                  (batch) =>
                    new Map(
                      [...batch.threads, ...batch.archivedThreads].map(
                        (shell) => [shell.id, shell] as const,
                      ),
                    ),
                ),
                Effect.orElseSucceed(() => null),
              )
            : Effect.succeed(null),
        );
        for (const key of missing) {
          if (shellReads.has(key)) continue;
          const read = yield* Effect.cached(
            readBatch.pipe(
              Effect.flatMap((batch) =>
                batch === null
                  ? threadManagement.getThreadShell(key.threadId)
                  : Effect.succeed(batch.get(key.threadId) ?? null),
              ),
            ),
          );
          shellReads.set(key, read);
        }
      }
      return yield* Effect.forEach(
        coalesced,
        (stored) =>
          Effect.gen(function* () {
            if ("aggregateKind" in stored) {
              return yield* projectItem(stored);
            }
            const shell = yield* shellReads.get(stored.event)!;
            return shellStreamItemFromThreadShell({ stored, shell });
          }),
        { concurrency: 8 },
      );
    });

    const toShellStream = <E, R>(stream: Stream.Stream<ShellApplicationEvent, E, R>) =>
      stream.pipe(
        Stream.groupedWithin(SHELL_EVENT_BATCH_SIZE, Duration.millis(50)),
        Stream.mapEffect((events) => projectShellItems(Array.from(events))),
        Stream.flatMap(Stream.fromIterable),
      );

    const liveFrom = (afterSequence: number) =>
      bufferShellLiveStream(
        toShellStream(
          applicationEvents.streamProjectedApplicationEvents({
            afterSequence,
            project: projectLiveShellEvent,
            filter: filterSubagentTranscript,
          }),
        ),
      );

    const enrichmentRefreshes = Stream.fromSubscription(enrichmentChanges).pipe(
      Stream.filter((change) => change.repositoryIdentityResolved),
      Stream.groupedWithin(64, Duration.millis(25)),
      Stream.mapEffect((changes) =>
        Effect.gen(function* () {
          const identities = new Map(
            Array.from(changes, (change) => [
              change.workspaceRoot,
              change.enrichment.repositoryIdentity,
            ]),
          );
          const snapshotSequence = yield* applicationEvents.latestApplicationSequence;
          const changedProjects = (yield* projects.listShells({
            workspaceRoots: [...identities.keys()],
          })).map((project) => ({
            ...project,
            repositoryIdentity: identities.get(project.workspaceRoot) ?? null,
          }));
          return shellStreamItemFromEnrichmentRefresh({
            snapshot: {
              schemaVersion: ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION,
              snapshotSequence,
              projects: changedProjects,
              threads: [],
              archivedThreads: [],
            } as OrchestrationV2ShellSnapshot,
            changes: Array.from(changes),
          });
        }),
      ),
    );

    // Subscribe before loading for racing enrichments; initial refresh covers pre-subscription completions and cold HTTP snapshots.
    const completionMarker = (throughSequence?: number) =>
      input.requestCompletionMarker === true
        ? Stream.make({
            kind: "synchronized" as const,
            ...(throughSequence === undefined ? {} : { throughSequence }),
          })
        : Stream.empty;
    const initialSnapshotItems = (loaded: {
      readonly snapshot: OrchestrationV2ShellSnapshot;
      readonly resolvedRepositoryIdentityRoots: ReadonlyArray<string>;
    }) =>
      rpcInitialItems(
        shellStreamItemsFromInitialSnapshot({
          snapshot: loaded.snapshot,
          resolvedRepositoryIdentityRoots: loaded.resolvedRepositoryIdentityRoots,
        }),
      );
    const initialEnrichmentItems = (loaded: {
      readonly snapshot: OrchestrationV2ShellSnapshot;
      readonly resolvedRepositoryIdentityRoots: ReadonlyArray<string>;
    }) =>
      rpcInitialItems(
        shellStreamItemsFromResumeSnapshot({
          snapshot: loaded.snapshot,
          resolvedRepositoryIdentityRoots: loaded.resolvedRepositoryIdentityRoots,
        }),
      );
    // Drain initial frames before merging enrichment with live events so marked refreshes cannot precede the initial frame.
    const completionThenLive = (
      afterSequence: number,
      replayed?: ReadonlyArray<ShellApplicationEvent>,
    ) => {
      // A verified replay advances the cursor even when every event was filtered out.
      const marker = completionMarker(replayed === undefined ? undefined : afterSequence);
      const live = liveFrom(afterSequence);
      if (!replayed?.length) return Stream.concat(marker, live);

      // Batch only the finite replay and its marker. Waiting for a live event would stall sync.
      const initial = Stream.concat(toShellStream(Stream.fromIterable(replayed)), marker);
      return Stream.concat(
        input.requestCompletionMarker === true && replayed.length <= SHELL_EVENT_BATCH_SIZE
          ? Stream.rechunk(initial, SHELL_EVENT_BATCH_SIZE + 1)
          : initial,
        live,
      );
    };

    const stream = yield* Effect.gen(function* () {
      if (input.afterSequence === undefined) {
        const loaded = yield* loadSnapshot();
        return composeShellStreamWithEnrichment({
          initial: initialSnapshotItems(loaded),
          tail: completionThenLive(loaded.snapshot.snapshotSequence),
          enrichment: enrichmentRefreshes,
        });
      }

      const snapshotRequired: Stream.Stream<OrchestrationV2ShellStreamItem> = Stream.make({
        kind: "snapshot-required",
      });
      const fromSnapshot =
        input.httpSnapshotFallback === true
          ? Effect.succeed(snapshotRequired)
          : Effect.gen(function* () {
              const loaded = yield* loadSnapshot();
              return composeShellStreamWithEnrichment({
                initial: initialSnapshotItems(loaded),
                tail: completionThenLive(loaded.snapshot.snapshotSequence),
                enrichment: enrichmentRefreshes,
              });
            });
      const resume = yield* planShellResume(
        applicationEvents,
        input.afterSequence,
        yield* applicationEvents.latestApplicationSequence,
      );
      yield* Effect.annotateCurrentSpan({
        "orchestration_v2.shell_resume": resume.kind,
        ...(resume.kind === "changes" && {
          "orchestration_v2.shell_resume_changes": resume.changes.length,
        }),
      });
      if (resume.kind === "snapshot") {
        return yield* fromSnapshot;
      }

      const highWater = resume.throughSequence;
      const projectMetadata = yield* Effect.forkChild(loadProjectMetadataSnapshot(highWater), {
        startImmediately: true,
      });
      subagentThreadIds = new Set(yield* threadManagement.listActiveSubagentThreadIds());
      let replayed: ReadonlyArray<ShellApplicationEvent> | undefined;
      if (input.afterSequence < highWater) {
        if (resume.kind === "changes") {
          replayed = shellReplayFromChanges(resume.changes, input.afterSequence, subagentThreadIds);
        } else {
          // Read before replying: the range is budgeted above, and a prune pass during the read
          // publishes its boundary first, so the recheck below catches deleted rows.
          const events = yield* applicationEvents
            .readApplicationEvents({
              afterSequence: input.afterSequence,
              throughSequence: highWater,
              // A row a newer build wrote (e.g. after a downgrade) must not fail every
              // resubscribe. The live tail resumes from highWater regardless.
              skipUnknownEventTypes: true,
            })
            .pipe(Stream.filter(filterSubagentTranscript), Stream.runCollect);
          if (input.afterSequence < (yield* applicationEvents.prunedThroughSequence)) {
            yield* Fiber.interrupt(projectMetadata);
            return yield* fromSnapshot;
          }
          replayed = events.map(toShellApplicationEvent);
        }
      }
      const loaded = yield* Fiber.join(projectMetadata);
      return composeShellStreamWithEnrichment({
        initial: initialEnrichmentItems({
          snapshot: loaded.snapshot,
          resolvedRepositoryIdentityRoots: resumeIdentityRoots({
            projects: loaded.snapshot.projects,
            resolvedRepositoryIdentityRoots: loaded.resolvedRepositoryIdentityRoots,
            knownProjectIdentities: input.knownProjectIdentities,
          }),
        }),
        tail: completionThenLive(highWater, replayed),
        enrichment: enrichmentRefreshes,
      });
    }).pipe(
      Effect.mapError(
        (cause) =>
          new OrchestrationV2GetShellSnapshotError({
            message: "Failed to prepare the application shell stream",
            cause,
          }),
      ),
    );

    // Trimmed snapshots leave out chains that a child waking later needs again.
    const guarded =
      input.omitIdleSubagents === true || input.omitOlderSettled === true
        ? stream.pipe(
            guardShellChains(
              loadSnapshot().pipe(
                Effect.map((loaded) => loaded.snapshot),
                Effect.provideService(
                  ProjectEnrichmentService.ProjectEnrichmentService,
                  projectEnrichment,
                ),
              ),
            ),
          )
        : stream;
    const deduped = (
      input.acceptShellDeltas === true ? guarded : skipUnchangedThreadShells(guarded)
    ).pipe(dedupeShellEnrichment);
    return applyShellStreamWireOptions(deduped, {
      compactShell: input.compactShell === true,
      compactIds: input.compactIds === true,
      acceptShellDeltas: input.acceptShellDeltas === true,
    }).pipe(
      Stream.mapError(
        (cause) =>
          new OrchestrationV2GetShellSnapshotError({
            message: "Failed while streaming the application shell",
            cause,
          }),
      ),
    );
  },
);

// A project's layout command is its owner's code: only a session that may already run
// commands on the host has it run from a worktree request.
export const projectCommandsForScopes = (
  scopes: ReadonlyArray<AuthEnvironmentScope>,
): TaskFolders.ProjectCommands =>
  scopes.includes(AuthOrchestrationOperateScope) || scopes.includes(AuthTerminalOperateScope)
    ? "permitted"
    : "request-not-permitted";

export const layerWsRpc = (
  currentSession: EnvironmentAuth.AuthenticatedSession,
  serverBrowser: ServerBrowser.ServerBrowser["Service"],
  reportProfiles: ServerBrowser.ProfileReporter,
  settingsClient: ServerSettings.SettingsClient,
  /** Set for a socket from this machine or over Tailscale: its uploads may pass the usual cap. */
  directFileAttachments?: ExecutionEnvironmentCapabilities["fileAttachments"],
  browserBroker?: PreviewAutomationBroker["Service"],
  loopback = false,
  browserApproval?: BrowserApproval,
  threadReadProof?: ThreadReadProof,
  previewTunnel?: {
    readonly service: PreviewTunnel["Service"];
    readonly servedPort: number | undefined;
  },
) =>
  Layer.effectContext(
    Effect.gen(function* () {
      const currentSessionId = currentSession.sessionId;
      const sql = yield* SqlClient.SqlClient;
      const threadManagement = yield* ThreadManagementService.ThreadManagementService;
      const intakeContext = yield* Effect.context<
        | ConversationLocationService
        | ProjectService.ProjectService
        | ManagedProjectFolders.ManagedProjectFolders
        | TaskFolders.TaskFolders
        | GitWorkflowService.GitWorkflowService
        | ThreadManagementService.ThreadManagementService
        | ThreadLaunchService.ThreadLaunchService
        | FileSystem.FileSystem
        | ServerConfig.ServerConfig
        | ServerSettings.ServerSettingsService
        | DocumentText.DocumentText
      >();
      const applicationEvents = yield* OrchestrationEventStore.OrchestrationEventStore;
      const projectStore = yield* ProjectStore.ProjectStoreV2;
      const projectEnrichment = yield* ProjectEnrichmentService.ProjectEnrichmentService;
      const projectService = yield* ProjectService.ProjectService;
      const managedFolders = yield* ManagedProjectFolders.ManagedProjectFolders;
      const threadWorkspace = yield* ThreadWorkspaceService.ThreadWorkspaceService;
      const eventLoopMonitor = yield* EventLoopMonitor.EventLoopMonitor;
      const threadSearch = yield* ThreadSearch.ThreadSearch;

      const mcpAppRequests = yield* McpAppRequests.McpAppRequests;
      const mcpSignIn = yield* McpSignIn.McpSignIn;
      const agentMcpServers = yield* AgentMcpServers.AgentMcpServers;
      const ownerMcpServers = yield* OwnerMcpServers.OwnerMcpServers;
      const threadLaunch = yield* ThreadLaunchService.ThreadLaunchService;
      const threadPeople = yield* ThreadPeople.ThreadPeople;
      // Whom this connection's commands act for; null is the environment owner.
      const person = yield* threadPeople.personForSession(currentSession);
      const guidanceOwner = LocalGuidance.sessionOwner(
        currentSession,
        person,
        person !== null &&
          (yield* threadPeople.describe(person)).people.some((entry) => entry.subject === person),
      );
      const applicationAgents = yield* ApplicationAgents.ApplicationAgents;
      const applications = applicationAgents.connection(
        currentSessionId,
        person,
        threadManagement.dispatch,
        guidanceOwner,
      );
      const seenByPerson = <T extends Parameters<typeof threadVisibleTo>[0]>(
        threads: ReadonlyArray<T>,
      ): ReadonlyArray<T> =>
        person === null ? threads : threads.filter((thread) => threadVisibleTo(thread, person));
      const conversationLocations = yield* ConversationLocationService;
      const sourceRestores = yield* SourceLocationRestoreService;
      const conversationChanges = yield* ConversationChangesService;
      const readThreadResource = yield* makeThreadReader;
      const sourceRestoreQueue = yield* SourceLocationRestoreQueue;
      const commandOutputHub = yield* CommandOutputHub.CommandOutputHub;
      const threadViewers = yield* ThreadViewers.ThreadViewers;
      const providerSessionManager = yield* ProviderSessionManager.ProviderSessionManagerV2;
      const scheduledTasks = yield* ScheduledTasks.ScheduledTaskService;
      const workflows = yield* Workflows.Workflows;
      const workflowDefinitions = yield* WorkflowRuntime.WorkflowDefinitions;
      // The service's messages are built from its own attributes, so they are safe to send.
      const toWorkflowRequestError = (error: Workflows.WorkflowError) =>
        new WorkflowRequestError({ message: error.message });
      const secretRequests = yield* SecretRequests.SecretRequests;
      const guestShares = yield* GuestShareService.GuestShareService;
      const devLinks = yield* DevLinks.DevLinks;
      const pullRequests = yield* PullRequestService.PullRequestService;
      const issues = yield* IssueService.IssueService;
      const threadIssues = yield* ThreadIssueService.ThreadIssueService;
      const issueTrackers = yield* IssueTrackerConnections.IssueTrackerConnections;
      const reviewGuides = yield* PullRequestReviewGuideService.PullRequestReviewGuideService;
      const pullRequestSync = yield* PullRequestSyncReactor.PullRequestSyncReactor;
      const deviceService = yield* DeviceService.DeviceService;
      const deviceHostContext =
        yield* Effect.context<Effect.Services<ReturnType<typeof remoteSshDeviceHosts>>>();
      const orchestrationEngine = yield* Orchestrator.OrchestratorV2;
      const projections = yield* ProjectionStoreV2;
      const random = yield* SecureRandom.SecureRandom;
      // RPC client ids are only unique within one socket; terminals share viewers across sockets.
      const terminalViewerPrefix = yield* random.uuidV4();
      const terminalViewerId = (metadata: { readonly client: { readonly id: number } }) =>
        `${terminalViewerPrefix}:${metadata.client.id}`;
      const serverCommandId = (tag: string) =>
        random.uuidV4().pipe(
          Effect.orDie,
          Effect.map((id) => CommandId.make(`server:${tag}:${id}`)),
        );
      const resolvePullRequestSyncKey = (reference: PullRequestRef) =>
        reference.host !== undefined && reference.repository.includes("/")
          ? Effect.succeed(pullRequestSyncKey(reference))
          : projectService.getShell(reference.projectId, { includeDeleted: true }).pipe(
              Effect.map((project) =>
                pullRequestSyncKey(reference, Option.getOrUndefined(project)?.repositoryIdentity),
              ),
              Effect.orElseSucceed(() => null),
            );
      const usage = yield* UsageService.UsageService;
      const usageLimitSources = yield* UsageLimitSources.UsageLimitSources;
      const worktreeSetupTracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
      const projectCloneTracker = yield* ProjectCloneTracker.ProjectCloneTracker;
      const repositoryIdentityResolver =
        yield* RepositoryIdentityResolver.RepositoryIdentityResolver;
      const agentSessionScanner = yield* AgentSessionScanner.AgentSessionScanner;
      const agentSessionImporter = yield* AgentSessionImporter.AgentSessionImporter;
      const checkpointDiffQuery = yield* CheckpointDiffQuery.CheckpointDiffQuery;
      const nativeChildWork = yield* NativeChildWorkQuery.NativeChildWorkQuery;
      const keybindings = yield* Keybindings.Keybindings;
      const featureFlags = yield* FeatureFlags.FeatureFlags;
      const environmentTheme = yield* EnvironmentTheme.EnvironmentThemeService;
      const externalLauncher = yield* ExternalLauncher.ExternalLauncher;
      const remoteOpenTargets = yield* RemoteOpenTargets.RemoteOpenTargets;
      const directEndpoints = yield* DirectEndpoints.DirectEndpoints;
      const gitWorkflow = yield* GitWorkflowService.GitWorkflowService;
      const review = yield* ReviewService.ReviewService;
      const vcsProvisioning = yield* VcsProvisioningService.VcsProvisioningService;
      const vcsStatusBroadcaster = yield* VcsStatusBroadcaster.VcsStatusBroadcaster;
      const terminalManager = yield* TerminalManager.TerminalManager;
      const editorSessions = yield* EditorSessionService.EditorSessionService;
      const prepareTerminalLaunch = yield* makePrepareTerminalLaunch(
        threadManagement.getThreadShell,
      );
      const previewManager = yield* PreviewManager.PreviewManager;
      const portDiscovery = yield* PortScanner.PortDiscovery;
      const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
      const providerInstances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
      const requireGuidanceOwner = Effect.fnUntraced(function* (
        instanceId: ProviderInstanceId,
        threadId: ThreadId | undefined,
      ) {
        const denied = new EnvironmentAuthorizationError({
          message: "Personal guidance is unavailable for this conversation.",
          requiredScope: AuthOrchestrationOperateScope,
        });
        if (
          guidanceOwner === undefined ||
          (threadId === undefined && LocalGuidance.requiresThread)
        ) {
          return yield* denied;
        }
        if (threadId !== undefined) {
          const { thread } = yield* threadManagement
            .getThreadRecords(threadId, [])
            .pipe(Effect.mapError(() => denied));
          if (
            (thread.ownerSubject ?? null) !== guidanceOwner ||
            !LocalGuidance.privateThread(thread, yield* serverEnvironment.getEnvironmentId)
          ) {
            return yield* denied;
          }
        }
        const driver = yield* LocalGuidance.availableDriver(providerInstances, instanceId);
        if (!driver) {
          return yield* new GuidanceError({
            message: "Choose an enabled, installed Codex or Claude Code instance.",
          });
        }
        return { owner: guidanceOwner, driver };
      });
      const acpRegistryCatalog = yield* AcpRegistrySupport.AcpRegistryCatalog;
      const acpRegistryRuntimeCoordinator =
        yield* AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator;
      const acpRegistrySessions = yield* AcpRegistrySessions.AcpRegistrySessions;
      const providerMaintenanceRunner = yield* ProviderMaintenanceRunner.ProviderMaintenanceRunner;
      const providerAuth = yield* ProviderAuthService.ProviderAuthService;
      const providerInstallation = yield* ProviderInstallation.ProviderInstallation;
      const config = yield* ServerConfig.ServerConfig;
      const lifecycleEvents = yield* ServerLifecycleEvents.ServerLifecycleEvents;
      const storageCleanup = yield* StorageCleanup.StorageCleanup;
      const databaseStorage = yield* DatabaseStorage.DatabaseStorage;
      const serverSettings = yield* ServerSettings.ServerSettingsService;
      const settingsSync = yield* SettingsSync.SettingsSync;
      const modelRouting = yield* ModelRoutingService;
      const secretResolver = yield* SecretResolver.SecretResolver;
      const peerLinks = yield* PeerLinks.PeerLinks;
      const peerLinkRequests = yield* PeerLinkRequests.PeerLinkRequests;
      const peerThreadRelay = yield* PeerThreadRelay.PeerThreadRelay;
      const peerClientPairing = yield* PeerClientPairing.PeerClientPairing;
      const threadHandoff = yield* ThreadHandoff.ThreadHandoff;
      const startup = yield* ServerRuntimeStartup.ServerRuntimeStartup;
      const workspaceEntries = yield* WorkspaceEntries.WorkspaceEntries;
      const workspaceFolders = yield* WorkspaceFolders.WorkspaceFolders;
      const taskFolders = yield* TaskFolders.TaskFolders;
      const layoutCommandApprovalWrites =
        yield* LayoutCommandApprovalWrites.LayoutCommandApprovalWrites;
      const workspaceFileSystem = yield* WorkspaceFileSystem.WorkspaceFileSystem;
      const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
      const peerConnections = yield* PeerConnections.PeerConnections;
      const backgroundPolicy = yield* BackgroundPolicy.BackgroundPolicy;
      const rpcClientIds = yield* Ref.make(new Set<RpcClientId>());
      yield* Effect.addFinalizer(() =>
        Ref.get(rpcClientIds).pipe(
          Effect.flatMap((clientIds) =>
            Effect.forEach(
              clientIds,
              (clientId) => backgroundPolicy.removeRpcClient(currentSessionId, clientId),
              {
                discard: true,
              },
            ),
          ),
          Effect.ignore,
        ),
      );
      const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
      const sourceControlDiscovery = yield* SourceControlDiscovery.SourceControlDiscovery;
      const secretCheck = yield* SecretCheck.SecretCheck;
      const textGenerators = yield* TextGenerators.TextGenerators;
      const runEphemeral = yield* makeRunEphemeral;
      const sourceControlRepositories =
        yield* SourceControlRepositoryService.SourceControlRepositoryService;
      const sourceControlSignIn = yield* SourceControlSignIn.SourceControlSignIn;
      const withPullRequestViewer = pullRequests.withRoutingCredential;
      // The panel's reads for a pull request the user opened go out during a rate-limit pause.
      const openedPullRequestRead = Effect.provideService(SourceControlRateLimit.Interactive, true);
      const bootstrapCredentials = yield* PairingGrantStore.PairingGrantStore;
      const sessions = yield* SessionStore.SessionStore;
      const processDiagnostics = yield* ProcessDiagnostics.ProcessDiagnostics;
      const hostResources = yield* HostResources.HostResources;
      const homeWidgets = yield* HomeWidgets.HomeWidgetService;
      const checkpointStore = yield* CheckpointStore.CheckpointStore;
      const connectionScope = yield* Effect.scope;
      const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
      const canManageProviders =
        person === null && currentSession.scopes.includes(AuthProvidersManageScope);
      const providersForClient = (providers: ReadonlyArray<ServerProvider>) =>
        person === null ? providers : providers.map(conversationProvider);
      const settingsForClient = Effect.fnUntraced(function* (settings: ContractServerSettings) {
        if (person === null)
          return ServerSettings.redactServerSettingsForClient(settings, settingsClient);
        if (Object.keys(settings.projectSettingsOverrides).length === 0)
          return ServerSettings.conversationSettings(settings);
        const root = yield* managedFolders.scratchRoot;
        if (Option.isNone(root)) return ServerSettings.conversationSettings(settings);
        const project = yield* projectService
          .getByWorkspaceRoot(root.value)
          .pipe(Effect.orElseSucceed(() => Option.none()));
        return ServerSettings.conversationSettings(settings, Option.getOrUndefined(project)?.id);
      });
      const withMcpFailures = (
        providers: ReadonlyArray<ServerProvider>,
        failures: Effect.Success<typeof mcpSessions.startupFailures>,
      ) =>
        failures.length === 0
          ? providers
          : providers.map((provider) => {
              const mcpStartupFailures = failures.flatMap(({ instanceId, ...failure }) =>
                instanceId === provider.instanceId ? [failure] : [],
              );
              return mcpStartupFailures.length === 0
                ? provider
                : { ...provider, mcpStartupFailures };
            });
      const processResourceMonitor = yield* ProcessResourceMonitor.ProcessResourceMonitor;
      const resourceTelemetry = yield* ResourceTelemetry.ResourceTelemetry;
      // Webhook URLs start agents; expose them only to operate-scoped sessions while keeping tasks readable.
      const withVisibleWebhookUrls = (result: ScheduledTaskListResult): ScheduledTaskListResult =>
        currentSession.scopes.includes(AuthOrchestrationOperateScope)
          ? result
          : {
              ...result,
              tasks: result.tasks.map(({ webhook: _webhook, ...task }) => task),
            };
      const projectCommands = projectCommandsForScopes(currentSession.scopes);
      const authorizeEffect = <A, E, R>(
        requiredScope: AuthEnvironmentScope,
        effect: Effect.Effect<A, E, R>,
      ): Effect.Effect<A, E | EnvironmentAuthorizationError, R> =>
        currentSession.scopes.includes(requiredScope)
          ? effect
          : Effect.fail(rpcAuthorizationError(requiredScope));

      const listAcpRegistrySessions = Effect.fn("ws.acpRegistry.listSessions")(function* (
        input: AcpRegistryListSessionsInput,
      ) {
        const project = yield* acpRegistrySessions.project(input.projectId);
        const { instance, manager } = yield* acpRegistrySessions.sessionManager(input.instanceId);
        // Only a probed agent advertises listing, so a read never installs or first-starts one.
        const snapshot = yield* instance.snapshot.getSnapshot;
        if (snapshot.nativeSessions?.canList !== true) {
          return yield* new AcpRegistryOperationError({
            reason: "session_list_unsupported",
            message: "The ACP agent does not advertise session listing.",
          });
        }
        const listed = yield* manager.listSessions({
          cwd: project.workspaceRoot,
          ...(input.cursor === undefined ? {} : { cursor: input.cursor }),
        });
        const sessions = yield* Effect.forEach(
          listed.sessions,
          (session) => {
            const idInput = {
              driver: instance.driverKind,
              instanceId: input.instanceId,
              sessionId: session.sessionId,
            };
            return acpRegistrySessions.findOwner(idInput).pipe(
              Effect.flatMap((owner) => {
                const threadId = owner ?? AcpRegistrySessions.importedThreadId(idInput);
                return threadManagement.getThreadShell(threadId).pipe(
                  Effect.map((thread) => ({
                    ...session,
                    importedThreadId: thread === null ? null : threadId,
                    ...(thread !== null &&
                    AgentSessionImporter.isNativeHistoryPending({
                      historyOrigin: thread.historyOrigin,
                      hasRun: thread.latestRunId !== null,
                    })
                      ? { nativeHistoryPending: true }
                      : {}),
                  })),
                  Effect.mapError(
                    (cause) =>
                      new AcpRegistryOperationError({
                        reason: "session_import_failed",
                        message: "Could not inspect existing imported ACP sessions.",
                        cause,
                      }),
                  ),
                );
              }),
            );
          },
          { concurrency: 16 },
        );
        return { ...listed, sessions };
      });

      const deleteAcpRegistrySession = Effect.fn("ws.acpRegistry.deleteSession")(function* (
        input: AcpRegistryDeleteSessionInput,
      ) {
        return yield* acpRegistryRuntimeCoordinator.withSessionMutation(
          Effect.gen(function* () {
            const project = yield* acpRegistrySessions.project(input.projectId);
            const { instance, manager } = yield* acpRegistrySessions.sessionManager(
              input.instanceId,
            );
            const snapshot = yield* instance.snapshot.getSnapshot;
            if (snapshot.nativeSessions?.canDelete !== true) {
              return yield* new AcpRegistryOperationError({
                reason: "session_delete_unsupported",
                message: "The ACP agent does not advertise session deletion.",
              });
            }
            const idInput = {
              driver: instance.driverKind,
              instanceId: input.instanceId,
              sessionId: input.sessionId,
            };
            const threadId =
              (yield* acpRegistrySessions.findOwner(idInput)) ??
              AcpRegistrySessions.importedThreadId(idInput);
            const importedThread = yield* threadManagement.getThreadShell(threadId).pipe(
              Effect.mapError(
                (cause) =>
                  new AcpRegistryOperationError({
                    reason: "session_delete_failed",
                    message: "Could not inspect the imported ACP session mapping.",
                    cause,
                  }),
              ),
            );
            if (importedThread !== null) {
              return yield* new AcpRegistryOperationError({
                reason: "session_delete_failed",
                message:
                  "Delete the imported Seszat thread before deleting its native ACP session.",
              });
            }
            yield* manager.deleteSession({
              cwd: project.workspaceRoot,
              sessionId: input.sessionId,
            });
            return { deleted: true } as const;
          }),
        );
      });

      const listAcpRegistryProviders = Effect.fn("ws.acpRegistry.listProviders")(function* (
        input: AcpRegistryListProvidersInput,
      ) {
        const project = yield* acpRegistrySessions.project(input.projectId);
        const { instance, manager } = yield* acpRegistrySessions.sessionManager(input.instanceId);
        const snapshot = yield* instance.snapshot.getSnapshot;
        if (snapshot.configurableProviders !== true) {
          return yield* new AcpRegistryOperationError({
            reason: "providers_unsupported",
            message: "The ACP agent does not advertise provider configuration.",
          });
        }
        return yield* manager.listProviders(project.workspaceRoot);
      });

      const setAcpRegistryProvider = Effect.fn("ws.acpRegistry.setProvider")(function* (
        input: AcpRegistrySetProviderInput,
      ) {
        const project = yield* acpRegistrySessions.project(input.projectId);
        const { manager } = yield* acpRegistrySessions.sessionManager(input.instanceId);
        if (input.headers !== undefined && Object.keys(input.headers).length > 32) {
          return yield* new AcpRegistryOperationError({
            reason: "provider_configuration_failed",
            message: "ACP provider configuration accepts at most 32 headers.",
          });
        }
        const listed = yield* manager.listProviders(project.workspaceRoot);
        const provider = listed.providers.find(
          (candidate) => candidate.providerId === input.providerId,
        );
        if (provider === undefined || !provider.supported.includes(input.apiType)) {
          return yield* new AcpRegistryOperationError({
            reason: "provider_configuration_failed",
            message: `Provider ${input.providerId} does not support ${input.apiType}.`,
          });
        }
        yield* providerSessionManager.closeInstance(input.instanceId).pipe(
          Effect.mapError(
            (cause) =>
              new AcpRegistryOperationError({
                reason: "provider_configuration_failed",
                message: "Could not stop live sessions before updating the ACP provider.",
                cause,
              }),
          ),
        );
        yield* manager.setProvider({
          cwd: project.workspaceRoot,
          providerId: input.providerId,
          apiType: input.apiType,
          baseUrl: input.baseUrl,
          ...(input.headers === undefined ? {} : { headers: input.headers }),
        });
        yield* providerRegistry.refreshInstance(input.instanceId);
        return { configured: true } as const;
      });

      const disableAcpRegistryProvider = Effect.fn("ws.acpRegistry.disableProvider")(function* (
        input: AcpRegistryDisableProviderInput,
      ) {
        const project = yield* acpRegistrySessions.project(input.projectId);
        const { manager } = yield* acpRegistrySessions.sessionManager(input.instanceId);
        const listed = yield* manager.listProviders(project.workspaceRoot);
        const provider = listed.providers.find(
          (candidate) => candidate.providerId === input.providerId,
        );
        if (provider === undefined || provider.required) {
          return yield* new AcpRegistryOperationError({
            reason: "provider_configuration_failed",
            message:
              provider === undefined
                ? `Provider ${input.providerId} was not advertised by the ACP agent.`
                : `Provider ${input.providerId} is required and cannot be disabled.`,
          });
        }
        yield* providerSessionManager.closeInstance(input.instanceId).pipe(
          Effect.mapError(
            (cause) =>
              new AcpRegistryOperationError({
                reason: "provider_configuration_failed",
                message: "Could not stop live sessions before disabling the ACP provider.",
                cause,
              }),
          ),
        );
        yield* manager.disableProvider({
          cwd: project.workspaceRoot,
          providerId: input.providerId,
        });
        yield* providerRegistry.refreshInstance(input.instanceId);
        return { disabled: true } as const;
      });
      const loadAuthAccessSnapshot = () =>
        Effect.all({
          pairingLinks: serverAuth.listPairingLinks(),
          clientSessions: serverAuth.listClientSessions(currentSessionId),
        }).pipe(
          Effect.mapError(
            (error) =>
              new AuthAccessStreamError({
                message: error.message,
              }),
          ),
        );

      const loadServerConfig = Effect.fn("ws.loadServerConfig")(function* (options: {
        readonly usageLimitsCommand: boolean;
        readonly workspaceSnapshotsOnDemand: boolean;
        readonly deferOpenDiscovery: boolean;
        readonly omitKeybindings?: boolean;
        readonly catalogsPerCwd?: ReadonlySet<string>;
        readonly catalogDigests?: boolean;
        readonly directEndpoints?: Effect.Effect<ReadonlyArray<ServerDirectEndpoint>>;
      }) {
        const {
          keybindingsConfig,
          currentProviders,
          currentSettings,
          environment,
          auth,
          scratchWorkspaceRoot,
          lastEventLoopStall,
        } = yield* Effect.all(
          {
            keybindingsConfig: options.omitKeybindings
              ? Effect.succeed({ keybindings: [], issues: [] })
              : keybindings.loadConfigState,
            currentProviders: canManageProviders
              ? Effect.zipWith(
                  providerRegistry.getProviders,
                  mcpSessions.startupFailures,
                  withMcpFailures,
                )
              : providerRegistry.getProviders,
            currentSettings: serverSettings.getSettings,
            environment: serverEnvironment.getDescriptor,
            auth: serverAuth.getDescriptor(),
            scratchWorkspaceRoot: managedFolders.scratchRoot,
            lastEventLoopStall: eventLoopMonitor.latestNoticeableStall,
          },
          { concurrency: "unbounded" },
        );
        const commandProviders =
          options.usageLimitsCommand && person === null
            ? withUsageLimitsCommands(currentProviders, yield* usageLimitSources.current)
            : providersForClient(currentProviders);
        const providers = options.workspaceSnapshotsOnDemand
          ? withoutWorkspaceSnapshots(
              commandProviders,
              options.catalogsPerCwd,
              options.catalogDigests,
            )
          : commandProviders;
        const settings = yield* settingsForClient(currentSettings);
        const discovery = yield* resolveOpenDiscoveryForConfig({
          editors: options.deferOpenDiscovery
            ? Effect.succeed([])
            : externalLauncher.resolveAvailableEditors(),
          fileManagerRevealKind: externalLauncher.resolveFileManagerRevealKind(),
          remoteOpenTargets: options.deferOpenDiscovery
            ? Effect.succeed([])
            : remoteOpenTargets.resolveTargets(),
          directEndpoints:
            options.directEndpoints ??
            (options.deferOpenDiscovery
              ? directEndpoints.resolveAvailable()
              : directEndpoints.resolve()),
        });

        return {
          environment:
            directFileAttachments && environment.capabilities.fileAttachments !== undefined
              ? {
                  ...environment,
                  capabilities: {
                    ...environment.capabilities,
                    fileAttachments: directFileAttachments,
                  },
                }
              : environment,
          auth,
          cwd: config.cwd,
          hostname: yield* HostProcess.Hostname,
          keybindingsConfigPath: config.keybindingsConfigPath,
          keybindings: keybindingsConfig.keybindings,
          issues: keybindingsConfig.issues,
          providers,
          ...discovery,
          observability: {
            logsDirectoryPath: config.logsDir,
            localTracingEnabled: true,
            otlpTracesEnabled: false,
            otlpMetricsEnabled: false,
          },
          settings,
          ...(serverSettings.managedPolicy === undefined
            ? {}
            : { managedPolicy: serverSettings.managedPolicy }),
          shellResumeCompletionMarker: true,
          shellThreadFamilies: true,
          threadLinkMetadata: true,
          shellOlderSettled: true,
          threadResumeCompletionMarker: true,
          threadSnapshotPagination: true,
          threadFind: true,
          threadFindProgressive: true,
          threadFindServerSkills: true,
          secretProviderSettings: true,
          secretReferences: true,
          secretRequestReferences: true,
          featureFlags: {
            secretProviders: featureFlags.secretProviders,
          },
          ...Option.match(scratchWorkspaceRoot, {
            onNone: () => ({}),
            onSome: (root) => ({ scratchWorkspaceRoot: root }),
          }),
          newProjectsRoot: managedFolders.namedProjectsRoot,
          ...(lastEventLoopStall === undefined ? {} : { lastEventLoopStall }),
          serverTime: DateTime.formatIso(yield* DateTime.now),
        };
      });

      const refreshGitStatus = (cwd: string) =>
        vcsStatusBroadcaster
          .refreshStatus(cwd)
          .pipe(Effect.ignoreCause({ log: true }), Effect.forkDetach, Effect.asVoid);

      const getOrchestrationV2ArchivedShellSnapshot = Effect.fn(
        "ws.orchestrationV2.getArchivedShellSnapshot",
      )(
        function* (input: OrchestrationV2GetArchivedShellSnapshotInput) {
          const { threads, projects, snapshotSequence } = yield* loadShellSnapshotParts({
            sql,
            readThreads: threadManagement.readShellSnapshot({ location: "archive" }),
            listProjects: projectStore.listShells(),
            latestSequence: applicationEvents.latestApplicationSequence,
          });
          const enriched = yield* enrichProjectShells(projects);
          return {
            schemaVersion: threads.schemaVersion,
            snapshotSequence,
            projects: enriched.projects,
            threads: threads.archivedThreads,
            ...(input.compactShell === true ? { compactShell: true as const } : {}),
            ...(input.compactIds === true ? { idTable: true as const } : {}),
          } as const;
        },
        Effect.mapError(
          (cause) =>
            new OrchestrationV2GetShellSnapshotError({
              message: "Failed to load archived thread snapshot",
              cause,
            }),
        ),
      );

      // Rows the shell can omit, read with the same snapshot sequence the shell uses.
      const readOmittableShellRows = Effect.fn("ws.orchestrationV2.readOmittableShellRows")(
        function* (
          options:
            | { readonly location: "active"; readonly familyOf: ThreadId }
            | { readonly worktreePath: string },
          message: string,
        ) {
          const { threads, snapshotSequence } = yield* loadShellSnapshotParts({
            sql,
            readThreads: threadManagement.readShellSnapshot(options),
            listProjects: Effect.succeed([]),
            latestSequence: applicationEvents.latestApplicationSequence,
          }).pipe(
            Effect.mapError(
              (cause) => new OrchestrationV2GetShellSnapshotError({ message, cause }),
            ),
          );
          return {
            snapshotSequence,
            threads: seenByPerson([...threads.threads, ...threads.archivedThreads]),
          };
        },
      );

      const mutateProject = Effect.fn("ws.projects.mutate")(function* (mutation: ProjectMutation) {
        return yield* mutateProjectWithClone(projectService, projectCloneTracker, mutation);
      });

      const resolveSearchThreadInput = Effect.fn("ws.orchestrationV2.resolveSearchThreadInput")(
        function* (input: OrchestrationV2SearchThreadInput) {
          if (input.skills !== undefined) return input;
          const records = yield* threadManagement
            .getThreadRecords(input.threadId, [])
            .pipe(Effect.option);
          if (Option.isNone(records)) return input;
          const thread = records.value.thread;
          const cwd =
            thread.worktreePath ??
            thread.workspaceRoot ??
            (thread.projectId === null
              ? null
              : yield* projectService.getById(thread.projectId).pipe(
                  Effect.map(
                    Option.match({
                      onNone: () => null,
                      onSome: (project) => project.workspaceRoot,
                    }),
                  ),
                  Effect.orElseSucceed(() => null),
                ));
          const providers = yield* providerRegistry.getProviders;
          const targetInstanceId = input.providerInstanceId ?? thread.providerInstanceId;
          const provider = providers.find((candidate) => candidate.instanceId === targetInstanceId);
          if (provider === undefined) return input;
          const rawSkills =
            (cwd === null
              ? undefined
              : provider.workspaceSnapshots?.find((snapshot) => snapshot.cwd === cwd)?.skills) ??
            provider.skills;
          const skills = rawSkills.slice(0, 1_000).map((skill) => ({
            name: skill.name.slice(0, 200),
            ...(skill.displayName === undefined
              ? {}
              : { displayName: skill.displayName.slice(0, 200) }),
          }));
          return { ...input, skills };
        },
      );

      const { selfSubject, environmentOwnerSubject } =
        threadReadProof || (browserApproval && browserBroker)
          ? yield* threadPeople.describe(person)
          : { selfSubject: null, environmentOwnerSubject: null };
      const authorizeThreadRead = threadReadAuthorization(
        currentSession,
        threadReadProof?.(yield* serverEnvironment.getEnvironmentId, selfSubject) === true,
        selfSubject,
        environmentOwnerSubject,
        (id) => sessions.getActiveById(id),
        (id) => threadManagement.getThreadShell(id),
      );
      const browserSession =
        browserApproval &&
        browserBroker &&
        browserTabSession(
          browserBroker,
          currentSession,
          { selfSubject, environmentOwnerSubject },
          yield* serverEnvironment.getEnvironmentId,
          threadManagement.getThreadShell,
          browserApproval,
        );
      // Paired clients can hold the same scopes. Only the local launcher can prove this session.
      const browserFor = (
        proof: string,
      ): Effect.Effect<PreviewAutomationBroker["Service"], EnvironmentAuthorizationError> => {
        const secret = config.desktopReadinessSecret;
        if (
          config.browserTabs &&
          loopback &&
          !browserApproval &&
          browserBroker &&
          person === null &&
          secret &&
          /^[0-9a-f]{64}$/.test(proof)
        ) {
          const expected = NodeCrypto.createHmac("sha256", secret)
            .update(`browser:${currentSessionId}`)
            .digest();
          if (NodeCrypto.timingSafeEqual(Buffer.from(proof, "hex"), expected)) {
            return Effect.succeed(browserBroker);
          }
        }
        return Effect.fail(
          new EnvironmentAuthorizationError({
            message: "Only the trusted local browser can host tabs.",
            requiredScope: AuthOrchestrationOperateScope,
          }),
        );
      };
      // Client IDs appear in agent-facing errors. Keep the authenticated session ID private.
      const browserClientId = NodeCrypto.createHash("sha256")
        .update(currentSessionId)
        .digest("hex");
      const devServers = browserDevServers(
        person === null || (selfSubject !== null && selfSubject === environmentOwnerSubject)
          ? previewTunnel?.service
          : undefined,
        previewTunnel?.servedPort,
      );

      const sessionHandlers = ServerWsRpcGroups.session.of({
        [ORCHESTRATION_V2_WS_METHODS.registerApplicationAgent]: applications.register,
        [ORCHESTRATION_V2_WS_METHODS.applicationAgentCommand]: applications.command,
        [ORCHESTRATION_V2_WS_METHODS.dispatchCommand]: (command) =>
          ("applicationAgent" in command && command.applicationAgent !== undefined) ||
          ("applicationNotification" in command && command.applicationNotification !== undefined)
            ? Effect.fail(
                new OrchestrationV2DispatchCommandError({
                  commandId: command.commandId,
                  commandType: command.type,
                  message: "Application bindings require an authenticated registration.",
                }),
              )
            : Effect.annotateCurrentSpan({
                "orchestration_v2.command_id": command.commandId,
                "orchestration_v2.command_type": command.type,
                "orchestration_v2.thread_id":
                  command.type === "thread.fork" || command.type === "thread.merge_back"
                    ? command.targetThreadId
                    : command.type === "delegated_task.routing.acknowledge" ||
                        command.type === "delegated_task.wake-policy" ||
                        command.type === "delegated_task.routing.update" ||
                        command.type === "delegated_task.enqueue" ||
                        command.type === "delegated_task.request" ||
                        command.type === "delegated_task.close" ||
                        command.type === "delegated_task.completion-delivery.acknowledge" ||
                        command.type === "delegated_task.completion-delivery.dispose" ||
                        command.type === "thread.created.record"
                      ? command.parentThreadId
                      : command.threadId,
                ...(command.type === "thread.fork" || command.type === "thread.merge_back"
                  ? { "orchestration_v2.source_thread_id": command.sourceThreadId }
                  : {}),
              }).pipe(
                Effect.andThen(
                  // A client-supplied driver must not bypass a private history marker.
                  command.type === "thread.create" && command.importedNativeThread !== undefined
                    ? LocalGuidance.bindNative(
                        sql,
                        command.importedNativeThread.ref.nativeId,
                        undefined,
                      ).pipe(
                        Effect.mapError(
                          (error) =>
                            new OrchestrationV2DispatchCommandError({
                              commandId: command.commandId,
                              commandType: command.type,
                              message: error.message,
                            }),
                        ),
                      )
                    : Effect.void,
                ),
                Effect.andThen(
                  startup
                    .enqueueCommand(
                      (command.type === "prepared-run.retry"
                        ? threadLaunch.retryPreparation(command)
                        : threadPeople
                            .attribute(
                              ThreadManagementService.withCreationProvenance(command, {
                                createdBy: "user",
                                creationSource:
                                  "creationSource" in command
                                    ? (command.creationSource ?? "web")
                                    : "web",
                              }),
                              person,
                            )
                            .pipe(
                              Effect.flatMap((attributed) =>
                                ThreadMessageIntake.dispatchCommand(attributed, {
                                  managesProviders:
                                    currentSession.scopes.includes(AuthProvidersManageScope),
                                }),
                              ),
                            )
                      ).pipe(
                        Effect.provide(intakeContext),
                        Effect.provideService(LocalGuidance.GuidanceOwner, guidanceOwner),
                        Effect.provideService(
                          CanRememberProjectApproval,
                          currentSession.scopes.includes(AuthSettingsWriteScope),
                        ),
                      ),
                    )
                    .pipe(
                      Effect.map((result) => ({ sequence: result.sequence })),
                      Effect.mapError((cause) => {
                        if (cause._tag === "EnvironmentAuthorizationError") return cause;
                        const detail = userFacingDispatchErrorMessage(cause);
                        return new OrchestrationV2DispatchCommandError({
                          commandId: command.commandId,
                          commandType: command.type,
                          message: detail ?? "Failed to dispatch orchestration V2 command",
                          ...(detail === undefined ? {} : { detail }),
                          cause,
                        });
                      }),
                    ),
                ),
              ),
        [ORCHESTRATION_V2_WS_METHODS.stopWorkflow]: (input) => threadManagement.stopWorkflow(input),
        [ORCHESTRATION_V2_WS_METHODS.backgroundCommand]: (input) =>
          threadManagement.backgroundCommand(input),
        [ORCHESTRATION_V2_WS_METHODS.forceStopThread]: (input) =>
          threadManagement.forceStopThread(input),
        [ORCHESTRATION_V2_WS_METHODS.getWorkflowScript]: (input) =>
          readWorkflowScript({ scriptPath: input.scriptPath }),
        [ORCHESTRATION_V2_WS_METHODS.getNativeChildWork]: (input) =>
          nativeChildWork.getNativeChildWork(input),
        [ORCHESTRATION_V2_WS_METHODS.getTurnItem]: (input) =>
          threadManagement.getTurnItem(input).pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetThreadProjectionError({
                  threadId: input.threadId,
                  message: "Failed to load turn item",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getTurnDiff]: (input) =>
          checkpointDiffQuery.getTurnDiff(input).pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationGetTurnDiffError({
                  message: "Failed to load turn diff",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getFullThreadDiff]: (input) =>
          checkpointDiffQuery.getFullThreadDiff(input).pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationGetFullThreadDiffError({
                  message: "Failed to load full thread diff",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.searchThread]: (input) =>
          resolveSearchThreadInput(input).pipe(
            Effect.flatMap((resolved) => threadManagement.searchThread(resolved)),
            Effect.mapError((cause) => new OrchestrationV2SearchThreadError({ cause })),
          ),
        [ORCHESTRATION_V2_WS_METHODS.searchThreadStream]: (input) =>
          Stream.unwrap(
            resolveSearchThreadInput(input).pipe(
              Effect.map((resolved) => threadManagement.searchThreadStream(resolved)),
            ),
          ).pipe(Stream.mapError((cause) => new OrchestrationV2SearchThreadError({ cause }))),
        ...ThreadSearch.historyRpcHandlers(threadSearch, person, {
          sql,
          readThreads: (threadIds) =>
            threadManagement.readShellSnapshot({ location: "active", threadIds }),
          latestSequence: applicationEvents.latestApplicationSequence,
        }),
        [ORCHESTRATION_V2_WS_METHODS.getArchivedShellSnapshot]: (input) =>
          getOrchestrationV2ArchivedShellSnapshot(input).pipe(
            Effect.map((snapshot) => ({ ...snapshot, threads: seenByPerson(snapshot.threads) })),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getThreadFamily]: (input) =>
          readOmittableShellRows(
            { location: "active", familyOf: input.threadId },
            "Failed to load the thread family",
          ).pipe(
            Effect.map((family) => ({
              ...family,
              ...(input.compactShell === true ? { compactShell: true as const } : {}),
              ...(input.compactIds === true ? { idTable: true as const } : {}),
            })),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getThreadLinkMetadata]: (input) =>
          threadManagement.getThreadLinkMetadata(input.threadIds).pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetShellSnapshotError({
                  message: "Failed to load thread link metadata",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getThreadTurnUsage]: (input) =>
          threadManagement.getThreadTurnUsage(input).pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetShellSnapshotError({
                  message: "Failed to load what the threads' turns took",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getThreadTitles]: (input) =>
          threadManagement.getThreadTitles(input.threadIds).pipe(
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetShellSnapshotError({
                  message: "Failed to load thread titles",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads]: (input) =>
          loadOlderSettledThreadsPage({
            sql,
            listThreads: threadManagement.listOlderSettledThreads(input),
            readThreads: (threadIds) =>
              threadManagement.readShellSnapshot({ location: "active", threadIds }),
            latestSequence: applicationEvents.latestApplicationSequence,
          }).pipe(
            Effect.map((page) => ({
              ...page,
              threads: seenByPerson(page.threads),
              ...(input.compactShell === true ? { compactShell: true as const } : {}),
              ...(input.compactIds === true ? { idTable: true as const } : {}),
            })),
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetShellSnapshotError({
                  message: "Failed to load older settled threads",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getWorktreeThreadIds]: (input) =>
          taskFolders.worktreeThreadIds(input.worktreePath).pipe(
            Effect.flatMap((ids) => threadPeople.checkAccess(person, ids, [])),
            Effect.map(({ visibleThreadIds }) => ({ threadIds: visibleThreadIds })),
            Effect.mapError(
              (cause) =>
                new OrchestrationV2GetShellSnapshotError({
                  message: "Failed to load the worktree's threads",
                  cause,
                }),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.getThreadProjection]: (input) => {
          const pruneOffWindowMessages = input.acceptPrunedOffWindowMessages === true;
          const omitCheckpointFiles = input.omitCheckpointFiles === true;
          const sliceProjection = (
            records: Pick<OrchestrationV2ThreadProjection, "thread"> &
              Partial<OrchestrationV2ThreadProjection>,
          ): OrchestrationV2ThreadProjection => {
            const requested = new Set(input.fields);
            const rawSubagents = requested.has("subagents") ? (records.subagents ?? []) : [];
            return {
              thread: records.thread,
              runs: requested.has("runs") ? (records.runs ?? []) : [],
              attempts: requested.has("attempts") ? (records.attempts ?? []) : [],
              nodes: requested.has("nodes") ? (records.nodes ?? []) : [],
              subagents:
                input.subagentId === undefined
                  ? rawSubagents
                  : rawSubagents.filter((subagent) => subagent.id === input.subagentId),
              providerSessions: requested.has("providerSessions")
                ? (records.providerSessions ?? [])
                : [],
              providerThreads: requested.has("providerThreads")
                ? (records.providerThreads ?? [])
                : [],
              providerTurns: requested.has("providerTurns") ? (records.providerTurns ?? []) : [],
              runtimeRequests: requested.has("runtimeRequests")
                ? (records.runtimeRequests ?? [])
                : [],
              messages: requested.has("messages") ? (records.messages ?? []) : [],
              plans: requested.has("plans") ? (records.plans ?? []) : [],
              turnItems: requested.has("turnItems") ? (records.turnItems ?? []) : [],
              checkpointScopes: requested.has("checkpointScopes")
                ? (records.checkpointScopes ?? [])
                : [],
              checkpoints: requested.has("checkpoints") ? (records.checkpoints ?? []) : [],
              contextHandoffs: requested.has("contextHandoffs")
                ? (records.contextHandoffs ?? [])
                : [],
              contextTransfers: requested.has("contextTransfers")
                ? (records.contextTransfers ?? [])
                : [],
              visibleTurnItems: [],
              updatedAt: records.thread.updatedAt,
            };
          };
          // Keep transcript-bearing slices behind the bounded snapshot window so callers cannot
          // materialize unbounded messages or turn items.
          const fields = input.fields;
          const canReadRecordSlice =
            fields !== undefined && !fields.includes("turnItems") && !fields.includes("messages");
          return Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(
              (canReadRecordSlice
                ? threadManagement
                    .getThreadRecords(
                      input.threadId,
                      fields,
                      input.subagentId !== undefined
                        ? { subagentIds: [input.subagentId] }
                        : undefined,
                    )
                    .pipe(
                      Effect.flatMap((records) => {
                        if (records.thread.deletedAt !== null) {
                          return Effect.fail(
                            new ProjectionStoreThreadNotFoundError({ threadId: input.threadId }),
                          );
                        }
                        const sliced = sliceProjection(records);
                        return Effect.succeed(
                          projectThreadProjectionForWire(
                            omitCheckpointFiles
                              ? omitProjectionCheckpointFilesForWire(sliced)
                              : sliced,
                          ),
                        );
                      }),
                    )
                : // Bound compatibility snapshots so pre-pagination clients cannot materialize unlimited transcripts.
                  threadManagement
                    .getThreadSnapshotWindow(input.threadId, {
                      rowLimit: THREAD_HISTORY_SNAPSHOT_ROW_LIMIT,
                      pruneOffWindowMessages,
                    })
                    .pipe(
                      Effect.map((snapshot) => {
                        const projected = projectThreadProjectionForWire(snapshot.projection);
                        const bounded = buildBoundedThreadProjection({
                          projection: omitCheckpointFiles
                            ? omitProjectionCheckpointFilesForWire(projected)
                            : projected,
                          snapshotSequence: snapshot.snapshotSequence,
                          pruneOffWindowMessages,
                        }).projection;
                        return input.fields !== undefined ? sliceProjection(bounded) : bounded;
                      }),
                    )
              ).pipe(
                Effect.mapError(
                  (cause) =>
                    new OrchestrationV2GetThreadProjectionError({
                      threadId: input.threadId,
                      message: `Failed to load orchestration V2 thread ${input.threadId}`,
                      cause,
                    }),
                ),
              ),
            ),
          );
        },
        [ORCHESTRATION_V2_WS_METHODS.launchThread]: (input) => {
          const applicationAgent =
            input.applicationAgentId === undefined
              ? undefined
              : applications.binding(input.applicationAgentId);
          if (
            input.applicationAgentId !== undefined &&
            (!applicationAgent || input.reuseExistingThread)
          )
            return Effect.fail(
              new OrchestrationV2ThreadLaunchError({
                commandId: input.commandId,
                projectId: input.projectId,
                message:
                  "Register the application agent on this connection before creating a new thread.",
              }),
            );
          return Effect.annotateCurrentSpan({
            "orchestration_v2.command_id": input.commandId,
            "orchestration_v2.project_id": input.projectId,
          }).pipe(
            // Their agents run as their own Linux user, which reaches only folders in its home.
            Effect.andThen(
              person === null || input.projectId === null
                ? Effect.void
                : managedFolders.isScratchProject(input.projectId).pipe(
                    Effect.filterOrFail(
                      (scratch) => scratch,
                      () =>
                        new OrchestrationV2ThreadLaunchError({
                          commandId: input.commandId,
                          projectId: input.projectId,
                          message: "Your threads start in Scratch.",
                        }),
                    ),
                  ),
            ),
            Effect.andThen(
              startup
                .enqueueCommand(
                  Effect.gen(function* () {
                    // When the launch resolves the project's default base, the setup timeline starts here.
                    const projectCheckStartedAt =
                      input.workspaceStrategy.type === "worktree" &&
                      input.workspaceStrategy.baseRef === undefined
                        ? DateTime.formatIso(yield* DateTime.now)
                        : undefined;
                    return yield* threadLaunch.resolveClientWorkspaceStrategy(input).pipe(
                      Effect.tap((workspaceStrategy) =>
                        threadLaunch.checkWorktreeBase({
                          commandId: input.commandId,
                          projectId: input.projectId,
                          workspaceStrategy,
                        }),
                      ),
                      Effect.flatMap((workspaceStrategy) =>
                        (input.attachWorkspace
                          ? ThreadMessageIntake.launchThreadWithWorkspace
                          : ThreadMessageIntake.launchThread)({
                          ...(projectCheckStartedAt && { projectCheckStartedAt }),
                          commandId: input.commandId,
                          ...(input.threadId === undefined ? {} : { threadId: input.threadId }),
                          ...(input.reuseExistingThread === undefined
                            ? {}
                            : { reuseExistingThread: input.reuseExistingThread }),
                          projectId: input.projectId,
                          title: input.title,
                          ...(input.generateTitle === undefined
                            ? {}
                            : { generateTitle: input.generateTitle }),
                          modelSelection: input.modelSelection,
                          ...(applicationAgent === undefined ? {} : { applicationAgent }),
                          admission: "client",
                          runtimeMode: input.runtimeMode,
                          interactionMode: input.interactionMode,
                          workspaceStrategy,
                          ...(input.group === undefined ? {} : { group: input.group }),
                          ...(input.initialMessage === undefined
                            ? {}
                            : {
                                initialMessage: {
                                  ...(input.initialMessage.messageId === undefined
                                    ? {}
                                    : { messageId: input.initialMessage.messageId }),
                                  text: input.initialMessage.text,
                                  ...(input.initialMessage.outputSchema === undefined
                                    ? {}
                                    : { outputSchema: input.initialMessage.outputSchema }),
                                  attachments: input.initialMessage.attachments,
                                  ...(input.initialMessage.context === undefined
                                    ? {}
                                    : {
                                        context: ThreadManagementService.clientMessageContext(
                                          input.initialMessage.context,
                                        ),
                                      }),
                                },
                              }),
                          createdBy: "user",
                          creationSource: input.creationSource ?? "web",
                          ...(person === null ? {} : { personSubject: person }),
                        }),
                      ),
                    );
                  }).pipe(
                    Effect.provide(intakeContext),
                    Effect.provideService(LocalGuidance.GuidanceOwner, guidanceOwner),
                    Effect.provideService(
                      ApplicationAgents.WorkContext,
                      applications.workBinding(),
                    ),
                  ),
                )
                .pipe(
                  Effect.map((result) => ({
                    ...result,
                    projection: projectThreadProjectionForWire(result.projection),
                  })),
                  Effect.catchTags({
                    AttachmentClaimError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    ThreadLaunchError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message:
                          cause.operation === "select-model" && typeof cause.cause === "string"
                            ? cause.cause
                            : isConversationLocationError(cause.cause)
                              ? cause.cause.message
                              : "Failed to launch thread",
                        cause,
                        ...(isOrchestratorThreadAlreadyExistsError(cause.cause)
                          ? { threadIdTaken: true as const }
                          : {}),
                      }),
                    ServerRuntimeStartupError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: "Failed to launch thread",
                        cause,
                      }),
                    ThreadManagementProviderInstanceDisabledError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    ThreadLaunchBaseRefError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    ThreadLaunchBaseRefRequiredError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    ThreadLaunchBranchExistsError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    ThreadLaunchBranchConflictError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    ThreadLaunchNotRepositoryError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    ThreadLaunchRepositoryUnusableError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                    TaskFolderError: (cause) =>
                      new OrchestrationV2ThreadLaunchError({
                        commandId: input.commandId,
                        projectId: input.projectId,
                        message: cause.message,
                        cause,
                      }),
                  }),
                ),
            ),
          );
        },
        [ORCHESTRATION_V2_WS_METHODS.subscribeShell]: (input) =>
          person === null
            ? Stream.unwrap(subscribeOrchestrationV2Shell(input))
            : // A full snapshot each time: resuming or paging older threads would count hidden ones.
              Stream.unwrap(
                subscribeOrchestrationV2Shell({
                  ...(input.knownProjectIdentities === undefined
                    ? {}
                    : { knownProjectIdentities: input.knownProjectIdentities }),
                  ...(input.requestCompletionMarker === undefined
                    ? {}
                    : { requestCompletionMarker: input.requestCompletionMarker }),
                  ...(input.omitIdleSubagents === undefined
                    ? {}
                    : { omitIdleSubagents: input.omitIdleSubagents }),
                }),
              ).pipe(shellStreamSeenBy(person)),
        [ORCHESTRATION_V2_WS_METHODS.subscribeThread]: (input) =>
          Stream.unwrap(
            Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
              Effect.andThen(threadViewers.view(input.threadId)),
              Effect.andThen(
                subscribeOrchestrationV2Thread(input, providerRegistry.preloadAdapter),
              ),
              Effect.flatMap((stream) =>
                Effect.gen(function* () {
                  if (!input.acceptLocationChanges) return stream;
                  // Viewing a shared thread does not grant access to its workspace.
                  if (
                    person !== null &&
                    !(yield* threadPeople
                      .owns(person, [input.threadId])
                      .pipe(Effect.orElseSucceed(() => false)))
                  )
                    return stream;
                  return Stream.merge(
                    stream,
                    conversationLocations.changes(input.threadId).pipe(
                      Stream.map(() => ({
                        kind: "locations-changed" as const,
                        threadId: input.threadId,
                      })),
                    ),
                    { haltStrategy: "left" },
                  );
                }),
              ),
            ),
          ),
        [ORCHESTRATION_V2_WS_METHODS.subscribeCommandOutput]: (input) =>
          Stream.unwrap(
            Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
              Effect.as(commandOutputHub.subscribe(input)),
            ),
          ),
        [WS_METHODS.terminalOpen]: (input) =>
          prepareTerminalLaunch(input).pipe(
            Effect.flatMap((launch) =>
              terminalManager
                .open(launch.input)
                .pipe(Effect.provideService(TerminalManager.TerminalCwdRecovery, launch.recover)),
            ),
          ),
        [WS_METHODS.terminalAttach]: (input, metadata) =>
          Stream.unwrap(
            prepareTerminalLaunch(input).pipe(
              Effect.map((launch) =>
                terminalManager
                  .attachOutputStream(launch.input, terminalViewerId(metadata))
                  .pipe(Stream.provideService(TerminalManager.TerminalCwdRecovery, launch.recover)),
              ),
            ),
          ),
        [WS_METHODS.terminalWrite]: (input, metadata) =>
          terminalManager.write(input, terminalViewerId(metadata)),
        [WS_METHODS.terminalResize]: (input, metadata) =>
          terminalManager.resize(input, terminalViewerId(metadata)),
        [WS_METHODS.terminalClear]: (input) => terminalManager.clear(input),
        [WS_METHODS.terminalClose]: (input) => terminalManager.close(input),
        [WS_METHODS.terminalObserve]: (input) =>
          terminalOutputStream(
            (listener, registerCleanup) =>
              terminalManager.observeStream(input, listener, registerCleanup),
            (listener, registerCleanup) =>
              terminalManager.resyncStream(input, listener, registerCleanup),
          ),
        [WS_METHODS.subscribeTerminalMetadata]: (_input) =>
          Stream.callback<TerminalMetadataStreamEvent>((queue) =>
            Effect.acquireRelease(
              terminalManager.subscribeMetadata((event) => Queue.offer(queue, event)),
              (unsubscribe) => Effect.sync(unsubscribe),
            ),
          ),
        [WS_METHODS.previewOpen]: (input) =>
          input.runtime === "server"
            ? resolveSharedPreviewThreadId(input.threadId, threadManagement.getThreadShell).pipe(
                Effect.flatMap((threadId) => previewManager.open({ ...input, threadId })),
              )
            : previewManager.open(input),
        [WS_METHODS.previewResize]: (input) =>
          previewManager
            .resize(input)
            .pipe(
              Effect.catchTag("PreviewSessionLookupError", (error) =>
                resolveSharedPreviewThreadId(input.threadId, threadManagement.getThreadShell).pipe(
                  Effect.flatMap((threadId) =>
                    threadId === input.threadId
                      ? Effect.fail(error)
                      : previewManager.resize({ ...input, threadId }),
                  ),
                ),
              ),
            ),
        [WS_METHODS.previewAdjust]: (input) =>
          previewManager
            .adjust(input)
            .pipe(
              Effect.catchTag("PreviewSessionLookupError", (error) =>
                resolveSharedPreviewThreadId(input.threadId, threadManagement.getThreadShell).pipe(
                  Effect.flatMap((threadId) =>
                    threadId === input.threadId
                      ? Effect.fail(error)
                      : previewManager.adjust({ ...input, threadId }),
                  ),
                ),
              ),
            ),
        [WS_METHODS.previewClose]: (input) =>
          Effect.gen(function* () {
            // Bulk close stays on the exact thread so closing a child never wipes root tabs.
            if (input.tabId === undefined) {
              return yield* previewManager.close(input);
            }
            const direct = yield* previewManager.list({ threadId: input.threadId });
            if (direct.sessions.some((session) => session.tabId === input.tabId)) {
              return yield* previewManager.close(input);
            }
            const sharedThreadId = yield* resolveSharedPreviewThreadId(
              input.threadId,
              threadManagement.getThreadShell,
            );
            return yield* previewManager.close(
              sharedThreadId === input.threadId ? input : { ...input, threadId: sharedThreadId },
            );
          }).pipe(Effect.annotateLogs({ authSessionId: currentSessionId })),
        [WS_METHODS.previewList]: (input) =>
          input.threadId === undefined
            ? previewManager.list(input)
            : Effect.gen(function* () {
                const requestedThreadId = input.threadId!;
                const sharedThreadId = yield* resolveSharedPreviewThreadId(
                  requestedThreadId,
                  threadManagement.getThreadShell,
                );
                yield* previewManager.beforeList(sharedThreadId);
                if (sharedThreadId === requestedThreadId) {
                  return yield* previewManager.list(input);
                }
                const all = yield* previewManager.list({});
                return {
                  ...all,
                  sessions: all.sessions.filter(
                    (session) =>
                      session.threadId === sharedThreadId || session.threadId === requestedThreadId,
                  ),
                };
              }),
        [WS_METHODS.previewClearProfile]: (input) => serverBrowser.clearProfile(input.profileId),
        [WS_METHODS.previewReportProfiles]: (input) => reportProfiles(input),
        [WS_METHODS.previewReportStatus]: (input) =>
          previewManager
            .reportStatus(input)
            .pipe(
              Effect.catchTag("PreviewSessionLookupError", (error) =>
                resolveSharedPreviewThreadId(input.threadId, threadManagement.getThreadShell).pipe(
                  Effect.flatMap((threadId) =>
                    threadId === input.threadId
                      ? Effect.fail(error)
                      : previewManager.reportStatus({ ...input, threadId }),
                  ),
                ),
              ),
            ),
        [WS_METHODS.subscribeBrowserTabs]: ({ proof, scope, operations, standing }) =>
          Stream.unwrap(
            Effect.gen(function* () {
              if (scope) {
                if (browserSession)
                  return devServers.track(browserSession.subscribe(proof, scope, operations, standing));
                return yield* rpcAuthorizationError(AuthOrchestrationOperateScope);
              }
              const broker = yield* browserFor(proof);
              const { supportedOperations, explainsRefusals } = desktopHost(operations);
              return devServers.track(
                yield* broker.connect(
                  {
                    clientId: browserClientId,
                    environmentId: yield* serverEnvironment.getEnvironmentId,
                    supportedOperations,
                  },
                  {
                    explainsRefusals,
                    authorize: authorizeOwnerBrowser(threadManagement.getThreadShell, "native"),
                  },
                ),
              );
            }),
          ),
        [WS_METHODS.subscribeBrowserDevServer]: devServers.subscribe,
        [WS_METHODS.writeBrowserDevServer]: devServers.write,
        [WS_METHODS.closeBrowserDevServer]: devServers.close,
        [WS_METHODS.browserTabCheckpoint]: ({ proof, connectionId, threadId, runId }) =>
          Effect.gen(function* () {
            const next = browserSession
              ? yield* browserSession.checkpoint(proof, connectionId, threadId, runId)
              : yield* (yield* browserFor(proof)).checkpoint(
                  browserClientId,
                  connectionId,
                  threadId && runId ? { threadId, runId } : undefined,
                );
            if (next === undefined)
              return yield* rpcAuthorizationError(AuthOrchestrationOperateScope);
            return next;
          }),
        [WS_METHODS.respondBrowserTab]: ({ proof, scope, ...response }) =>
          scope
            ? browserSession
              ? browserSession.respond(proof, scope, response).pipe(
                  Effect.map((accepted) => {
                    if (accepted && response.ok) devServers.retain(response.requestId);
                  }),
                )
              : Effect.fail(rpcAuthorizationError(AuthOrchestrationOperateScope))
            : browserFor(proof).pipe(
                Effect.flatMap((broker) =>
                  broker.respond({ ...response, clientId: browserClientId }).pipe(Effect.asVoid),
                ),
              ),
        [WS_METHODS.subscribePreviewEvents]: (_input) => previewManager.events,
        [WS_METHODS.subscribeHtmlPreviewTheme]: ({ threadId, theme }) =>
          threadViewers.watchPreviewTheme(threadId, theme),
        [WS_METHODS.deviceConfigure]: (input) => deviceService.configure(input),
        [WS_METHODS.deviceTestHost]: (input) => deviceService.testHost(input),
        [WS_METHODS.deviceEasAccount]: (input) => deviceService.easAccount(input),
        [WS_METHODS.deviceList]: (input) =>
          input.inspectOnly && !input.updateTool
            ? deviceService.inspect
            : authorizeEffect(
                requiredScopeForDeviceList(input),
                input.updateTool
                  ? deviceService.updateTool(input.updateTool)
                  : input.retryHostId
                    ? deviceService.retryHost(input.retryHostId)
                    : deviceService.list,
              ),
        [WS_METHODS.deviceOpen]: (input) =>
          threadWorkspaceRoot(input.threadId).pipe(
            Effect.flatMap((workspaceRoot) => deviceService.open(input, { workspaceRoot })),
          ),
        [WS_METHODS.deviceClose]: (input) => deviceService.close(input),
        [WS_METHODS.deviceShutdown]: (input) => deviceService.shutdown(input),
        [WS_METHODS.deviceDetail]: (input) => deviceService.detail(input),
        [WS_METHODS.deviceAction]: (input) => deviceService.action(input),
        [WS_METHODS.subscribeDeviceState]: (_input) => DeviceService.stateStream(deviceService),
        [WS_METHODS.subscribeDiscoveredLocalServers]: (input) =>
          Stream.callback<DiscoveredLocalServerList>((queue) =>
            Effect.gen(function* () {
              const configuredUrls = input.configuredUrls ?? [];
              yield* portDiscovery.retain;
              const initial = yield* portDiscovery.scan(configuredUrls);
              const initialScannedAt = DateTime.formatIso(yield* DateTime.now);
              yield* Queue.offer(queue, {
                servers: initial,
                scannedAt: initialScannedAt,
                configuredUrlProbing: true,
              });
              yield* portDiscovery.subscribe(
                { configuredUrls, initialSnapshot: initial },
                (servers) =>
                  Effect.gen(function* () {
                    const scannedAt = DateTime.formatIso(yield* DateTime.now);
                    yield* Queue.offer(queue, {
                      servers,
                      scannedAt,
                      configuredUrlProbing: true,
                    });
                  }),
              );
            }),
          ),
        [WS_METHODS.previewStopLocalServer]: (input) => portDiscovery.stopServer(input),
        [WS_METHODS.deviceSimlockIdentity]: (input) => deviceService.simlockIdentity(input),
        [ORCHESTRATION_V2_WS_METHODS.subscribePromptSuggestion]: (input) =>
          providerSessionManager.subscribePromptSuggestion(input.threadId),
      });
      const serverHandlers = ServerWsRpcGroups.server.of({
        [WS_METHODS.workflowsSubscribe]: (input) =>
          input.changes === true ? workflows.watch : Workflows.wholeLists(workflows.watch),
        [WS_METHODS.workflowsCounts]: (_input) => workflows.counts,
        [WS_METHODS.workflowsGet]: (input) =>
          workflows.get(input.runId).pipe(Effect.mapError(toWorkflowRequestError)),
        [WS_METHODS.workflowsAbout]: (input) =>
          workflows.about(input).pipe(Effect.mapError(toWorkflowRequestError)),
        [WS_METHODS.workflowsAnswer]: (input) =>
          serverAuth.listClientSessions(currentSessionId).pipe(
            Effect.map((sessions) =>
              EnvironmentAuth.clientSessionLabel(
                sessions.find((session) => session.current)?.client,
              ),
            ),
            Effect.orElseSucceed(() => EnvironmentAuth.clientSessionLabel(undefined)),
            // The label names it to others; the session tells its own client the answer is its own.
            Effect.map((label) => ({ label, sessionId: currentSessionId })),
            Effect.flatMap((answeredBy) =>
              workflows.answer(
                input.runId,
                input.name,
                {
                  choice: input.choice,
                  ...(input.reason === undefined ? {} : { reason: input.reason }),
                },
                answeredBy,
              ),
            ),
            Effect.mapError(toWorkflowRequestError),
          ),
        [WS_METHODS.workflowsResume]: (input) =>
          workflows.resume(input.runId).pipe(Effect.mapError(toWorkflowRequestError)),
        [WS_METHODS.workflowsCancel]: (input) =>
          workflows.cancel(input.runId, input.reason).pipe(Effect.mapError(toWorkflowRequestError)),
        [WS_METHODS.workflowsGetDefinition]: (_input) => workflowDefinitions.read,
        [WS_METHODS.workflowsSaveDefinition]: (input) =>
          workflowDefinitions.save(input.name, input.source),
        [WS_METHODS.workflowsDeleteDefinition]: (input) => workflowDefinitions.remove(input.name),
        [WS_METHODS.scheduledTasksSubscribe]: (input) =>
          scheduledTasks.subscribeList(input).pipe(Stream.map(withVisibleWebhookUrls)),
        [WS_METHODS.scheduledTasksUpsert]: (input) =>
          scheduledTasks.upsert(input, person ?? undefined),
        [WS_METHODS.scheduledTasksSetEnabled]: (input) =>
          Effect.annotateCurrentSpan({ "scheduled_task.id": input.id }).pipe(
            Effect.andThen(scheduledTasks.setEnabled(input)),
          ),
        [WS_METHODS.homeWidgetsSubscribe]: (_input) => homeWidgets.subscribeList(),
        [WS_METHODS.homeWidgetsApplyEdits]: (input) =>
          Effect.annotateCurrentSpan({ "home_widget.id": input.id }).pipe(
            Effect.andThen(homeWidgets.applyEdits(input)),
          ),
        [WS_METHODS.homeWidgetsDelete]: (input) =>
          Effect.annotateCurrentSpan({ "home_widget.id": input.id }).pipe(
            Effect.andThen(homeWidgets.delete(input.id)),
          ),
        [WS_METHODS.scheduledTasksDelete]: (input) =>
          Effect.annotateCurrentSpan({ "scheduled_task.id": input.id }).pipe(
            Effect.andThen(scheduledTasks.delete(input)),
          ),
        [WS_METHODS.scheduledTasksRunNow]: (input) =>
          Effect.annotateCurrentSpan({ "scheduled_task.id": input.id }).pipe(
            Effect.andThen(scheduledTasks.runNow(input)),
          ),
        [WS_METHODS.scheduledTasksRotateWebhookToken]: (input) =>
          Effect.annotateCurrentSpan({ "scheduled_task.id": input.id }).pipe(
            Effect.andThen(scheduledTasks.rotateWebhookToken(input)),
          ),
        [WS_METHODS.guestShareCreate]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(guestShares.create(input)),
          ),
        [WS_METHODS.devLinksCreate]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(devLinks.create(input)),
          ),
        [WS_METHODS.devLinksRevoke]: (input) => devLinks.revoke(input.id),
        [WS_METHODS.devLinksSubscribe]: () => devLinks.subscribe,
        [WS_METHODS.secretsAnswerRequest]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(secretRequests.answer(input)),
          ),
        [WS_METHODS.secretsStorePasted]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(random.uuidV4().pipe(Effect.orDie)),
            Effect.flatMap((requestKey) =>
              secretRequests.savePasted({
                threadId: input.threadId,
                requestNamespace: "composer",
                requestKey,
                value: input.value,
              }),
            ),
            Effect.map((file) => ({ file })),
          ),
        [WS_METHODS.scheduledTasksListWebhookDeliveries]: (input) =>
          Effect.annotateCurrentSpan({ "scheduled_task.id": input.id }).pipe(
            Effect.andThen(scheduledTasks.listWebhookDeliveries(input)),
          ),
        [WS_METHODS.scheduledTasksGetWebhookDelivery]: (input) =>
          Effect.annotateCurrentSpan({ "scheduled_task.id": input.id }).pipe(
            Effect.andThen(scheduledTasks.getWebhookDelivery(input)),
          ),
        [WS_METHODS.serverProbe]: (_input) =>
          Effect.map(DateTime.now, (now) => ({ serverTime: DateTime.formatIso(now) })),
        [WS_METHODS.serverGetConfig]: (_input) =>
          loadServerConfig({
            usageLimitsCommand: false,
            workspaceSnapshotsOnDemand: false,
            deferOpenDiscovery: false,
          }),
        [WS_METHODS.serverSearchAcpRegistry]: (input) =>
          acpRegistryCatalog
            .search(input)
            .pipe(Effect.mapError(AcpRegistrySupport.toAcpRegistryOperationError)),
        [WS_METHODS.serverPrepareAcpRegistryAgent]: (input) =>
          Effect.annotateCurrentSpan({ "acp_registry.agent_id": input.agentId }).pipe(
            Effect.andThen(
              Effect.suspend(() => {
                const blocked = ManagedProviders.disallowedDriverReason(
                  serverSettings.managedPolicy,
                  ProviderDriverKind.make("acpRegistry"),
                );
                return blocked === undefined
                  ? acpRegistryCatalog
                      .prepare(input)
                      .pipe(Effect.mapError(AcpRegistrySupport.toAcpRegistryOperationError))
                  : Effect.fail(
                      new AcpRegistryOperationError({ reason: "install_failed", message: blocked }),
                    );
              }),
            ),
          ),
        [WS_METHODS.serverUninstallAcpRegistryManagedBinary]: (input) =>
          Effect.annotateCurrentSpan({ "acp_registry.agent_id": input.agentId }).pipe(
            Effect.andThen(
              acpRegistryCatalog
                .uninstallManagedBinary(input)
                .pipe(Effect.mapError(AcpRegistrySupport.toAcpRegistryOperationError)),
            ),
          ),
        [WS_METHODS.serverAcceptAcpRegistryUrlAuth]: (input) =>
          Effect.annotateCurrentSpan({ "provider.instance_id": input.instanceId }).pipe(
            Effect.andThen(acpRegistryRuntimeCoordinator.acceptUrlAuthentication(input)),
          ),
        [WS_METHODS.serverListAcpRegistrySessions]: (input) =>
          Effect.annotateCurrentSpan({
            "provider.instance_id": input.instanceId,
            "project.id": input.projectId,
          }).pipe(Effect.andThen(listAcpRegistrySessions(input))),
        [WS_METHODS.serverImportAcpRegistrySession]: (input) =>
          Effect.annotateCurrentSpan({
            "provider.instance_id": input.instanceId,
            "project.id": input.projectId,
          }).pipe(Effect.andThen(acpRegistrySessions.importSession(input, person))),
        [WS_METHODS.serverDeleteAcpRegistrySession]: (input) =>
          Effect.annotateCurrentSpan({
            "provider.instance_id": input.instanceId,
            "project.id": input.projectId,
          }).pipe(Effect.andThen(deleteAcpRegistrySession(input))),
        [WS_METHODS.serverListAcpRegistryProviders]: (input) =>
          Effect.annotateCurrentSpan({
            "provider.instance_id": input.instanceId,
            "project.id": input.projectId,
          }).pipe(Effect.andThen(listAcpRegistryProviders(input))),
        [WS_METHODS.serverSetAcpRegistryProvider]: (input) =>
          Effect.annotateCurrentSpan({
            "provider.instance_id": input.instanceId,
            "project.id": input.projectId,
          }).pipe(Effect.andThen(setAcpRegistryProvider(input))),
        [WS_METHODS.serverDisableAcpRegistryProvider]: (input) =>
          Effect.annotateCurrentSpan({
            "provider.instance_id": input.instanceId,
            "project.id": input.projectId,
          }).pipe(Effect.andThen(disableAcpRegistryProvider(input))),
        [WS_METHODS.serverLogoutAcpRegistry]: (input) =>
          Effect.annotateCurrentSpan({ "provider.instance_id": input.instanceId }).pipe(
            Effect.andThen(
              Effect.gen(function* () {
                const { instance, manager } = yield* acpRegistrySessions.sessionManager(
                  input.instanceId,
                );
                const snapshot = yield* instance.snapshot.getSnapshot;
                if (snapshot.auth.canLogout !== true) {
                  return yield* new AcpRegistryOperationError({
                    reason: "logout_unsupported",
                    message: "The ACP agent does not advertise logout.",
                  });
                }
                if (instance.auth) {
                  yield* providerAuth.logout(input).pipe(
                    Effect.mapError(
                      (cause) =>
                        new AcpRegistryOperationError({
                          reason: "logout_failed",
                          message: "Could not sign out of the ACP agent.",
                          cause,
                        }),
                    ),
                  );
                } else {
                  yield* providerSessionManager.closeInstance(input.instanceId).pipe(
                    Effect.mapError(
                      (cause) =>
                        new AcpRegistryOperationError({
                          reason: "logout_failed",
                          message: "Could not stop live sessions before ACP logout.",
                          cause,
                        }),
                    ),
                  );
                  yield* manager.logout(config.cwd);
                }
                yield* providerRegistry.refreshInstance(input.instanceId);
                return { loggedOut: true } as const;
              }),
            ),
          ),
        [WS_METHODS.serverRefreshProviders]:
          /* Request instrumentation already owns the span; keep this helper in that context. */
          Effect.fnUntraced(function* (input) {
            if (input.limitsOnly === true) {
              yield* Effect.all(
                [
                  input.instanceId === undefined ? usageLimitSources.refresh : Effect.void,
                  providerRegistry.refreshUsageLimits(input.instanceId, {
                    fresh: input.fresh === true,
                  }),
                ],
                { concurrency: "unbounded", discard: true },
              );
              return { providers: [] };
            }
            if (input.refreshModels) {
              yield* providerRegistry.invalidateModelCaches({
                instanceId: input.instanceId,
                cwd: input.cwd,
                fresh: input.fresh,
              });
            }
            if (input.reloadSecrets === true && input.instanceId === undefined) {
              yield* invalidateSettingsSecrets(secretResolver, serverSettings.getSettings);
            }
            // Composers refresh the workspace on open and while typing. Never block skill
            // discovery or accept a read-only session as intent to start a turn.
            if (
              input.workspaceSnapshotsOnDemand &&
              input.cwd &&
              input.instanceId &&
              !input.fresh &&
              currentSession.scopes.includes(AuthOrchestrationOperateScope)
            ) {
              yield* Effect.forkIn(
                checkpointStore.prepareProjectCheckpoint(input.cwd),
                connectionScope,
              );
            }
            // Await refresh; RPC scope closure would interrupt a fork before the hub answered.
            if (input.instanceId === undefined) {
              yield* usageLimitSources.refresh;
            }
            let providers = yield* input.cwd !== undefined && input.instanceId !== undefined
              ? providerRegistry.refreshWorkspaceSnapshot({
                  instanceId: input.instanceId,
                  cwd: input.cwd,
                  scanCwd: yield* projectService.workspaceScanDirectory(input.cwd),
                  fresh: input.fresh === true,
                })
              : input.reloadSecrets === true
                ? providerRegistry.reloadSecretsAndRefresh(input.instanceId)
                : input.instanceId !== undefined
                  ? providerRegistry.refreshInstance(input.instanceId)
                  : providerRegistry.refresh();
            if (input.refreshModels) {
              const instances = yield* providerInstances.listInstances;
              for (const instance of instances) {
                if (
                  !instance.refreshModels ||
                  (input.instanceId !== undefined && input.instanceId !== instance.instanceId) ||
                  !providers.some(
                    (provider) =>
                      provider.instanceId === instance.instanceId &&
                      provider.enabled &&
                      provider.installed,
                  )
                )
                  continue;
                yield* instance.refreshModels().pipe(
                  Effect.mapError(
                    (error) =>
                      new ProviderSetupError({
                        instanceId: instance.instanceId,
                        operation: "refresh-models",
                        detail: error.detail,
                      }),
                  ),
                );
                providers = yield* providerRegistry.refreshInstance(instance.instanceId);
              }
            }
            const { instanceId, cwd } = input;
            if (input.omitProviders === true && (instanceId === undefined || cwd === undefined)) {
              return { providers: [] };
            }
            if (input.workspaceSnapshotsOnDemand !== true) return { providers };
            const commandProviders =
              input.usageLimitsCommand === true
                ? withUsageLimitsCommands(providers, yield* usageLimitSources.current)
                : providers;
            if (instanceId === undefined || cwd === undefined) {
              return { providers: withoutWorkspaceSnapshots(commandProviders) };
            }
            const catalogOnDemand =
              input.providerCatalogsOnDemand === true &&
              (yield* providerInstances.getInstance(instanceId))?.snapshotForCwd !== undefined;
            return {
              providers: commandProviders
                .filter((provider) => provider.instanceId === instanceId)
                .map((provider) => {
                  const catalog =
                    catalogOnDemand && input.machineCatalog === true
                      ? machineCatalogNames(provider)
                      : undefined;
                  return {
                    ...provider,
                    // Callers read only the cwd snapshot; the config stream carries the rest.
                    models: [],
                    slashCommands: catalog?.slashCommands ?? [],
                    skills: catalog?.skills ?? [],
                    ...(catalog === undefined
                      ? {}
                      : { catalogDigest: machineCatalogDigest(provider) }),
                    workspaceSnapshots: workspaceSnapshotOrCatalog(provider, cwd, catalogOnDemand),
                  };
                }),
            };
          }),
        [WS_METHODS.serverGetProviderRuntimeModeLimits]: Effect.fnUntraced(function* (input) {
          return {
            limits: yield* providerRegistry.runtimeModeLimits({
              instanceId: input.instanceId,
              scanCwd: yield* projectService.workspaceScanDirectory(input.cwd),
            }),
          };
        }),
        [WS_METHODS.serverUpdateProvider]: (input) =>
          providerMaintenanceRunner.updateProvider(input),
        [WS_METHODS.providerConsumeResetCredit]:
          /* Request instrumentation already owns the span; keep this helper in that context. */
          Effect.fnUntraced(function* (input) {
            if ("sourceId" in input) return yield* usageLimitSources.consumeResetCredit(input);
            const instance = yield* providerInstances.getInstance(input.instanceId);
            if (instance === undefined || !instance.enabled) {
              return yield* new ProviderSetupError({
                instanceId: input.instanceId,
                operation: "consume-reset-credit",
                detail: instance ? "This provider is disabled." : "Provider instance not found.",
              });
            }
            if (instance.consumeResetCredit === undefined) {
              return yield* new ProviderSetupError({
                instanceId: input.instanceId,
                operation: "consume-reset-credit",
                detail: "This provider does not bank reset credits.",
              });
            }
            const outcome = yield* instance.consumeResetCredit(input.creditId).pipe(
              Effect.mapError(
                (error) =>
                  new ProviderSetupError({
                    instanceId: input.instanceId,
                    operation: "consume-reset-credit",
                    detail: error.detail,
                    cause: error,
                  }),
              ),
            );
            return { outcome };
          }),
        [WS_METHODS.providerAuthStart]: (input) => providerAuth.start(input, currentSessionId),
        [WS_METHODS.providerAuthRespond]: (input) =>
          Effect.annotateCurrentSpan({ instanceId: input.instanceId }).pipe(
            Effect.andThen(providerAuth.respond(input, currentSessionId)),
          ),
        [WS_METHODS.providerAuthComplete]: (input) =>
          providerAuth.complete(input, currentSessionId),
        [WS_METHODS.chatGptReconnectProfile]: (input) => providerAuth.reconnectProfile(input),
        [WS_METHODS.chatGptImportProfile]: (input) => providerAuth.importProfile(input),
        [WS_METHODS.chatGptHandoffSubscribe]: (input) =>
          subscribeChatGptHandoff(input, currentSessionId),
        [WS_METHODS.providerAuthCancel]: (input) => providerAuth.cancel(input, currentSessionId),
        [WS_METHODS.providerAuthRemoveMethod]: (input) => providerAuth.removeMethod(input),
        [WS_METHODS.providerAuthLogout]: (input) => providerAuth.logout(input),
        [WS_METHODS.providerAuthSubscribe]: (input) =>
          providerAuth.subscribe(input, currentSessionId),
        [WS_METHODS.providerInstallStart]: (input) => providerInstallation.start(input),
        [WS_METHODS.providerInstallCancel]: (input) => providerInstallation.cancel(input),
        [WS_METHODS.providerInstallSubscribe]: (input) => providerInstallation.subscribe(input),
        [WS_METHODS.providerInstallRemove]: (input) => providerInstallation.remove(input),
        [WS_METHODS.serverUpsertKeybinding]:
          /* Request instrumentation already owns the span; keep this helper in that context. */
          Effect.fnUntraced(function* (rule) {
            const keybindingsConfig = yield* settingsSync.upsertKeybinding(rule);
            return compactKeybindingsResult({ keybindings: keybindingsConfig, issues: [] }, rule);
          }),
        [WS_METHODS.serverRemoveKeybinding]:
          /* Request instrumentation already owns the span; keep this helper in that context. */
          Effect.fnUntraced(function* (rule) {
            const keybindingsConfig = yield* settingsSync.removeKeybinding(rule);
            return compactKeybindingsResult({ keybindings: keybindingsConfig, issues: [] }, rule);
          }),
        [WS_METHODS.serverRunStorageCleanup]: () => storageCleanup.runNow,
        [WS_METHODS.serverGetStorageCleanupReport]: () => storageCleanup.reports,
        [WS_METHODS.serverPreviewStorageCleanup]: (input) => storageCleanup.preview(input),
        [WS_METHODS.serverGetDatabaseStorage]: () => databaseStorage.status,
        [WS_METHODS.serverReclaimDatabaseSpace]: () => databaseStorage.requestReclaim,
        [WS_METHODS.peerLinksList]: (_input) =>
          peerLinks.list.pipe(Effect.map((links) => ({ links }))),
        [WS_METHODS.peerLinksNames]: (_input) =>
          peerLinks.names.pipe(Effect.map((links) => ({ links }))),
        [WS_METHODS.peerLinksLink]: (input) => peerLinks.link(input),
        [WS_METHODS.peerLinksUnlink]: ({ environmentId }) => peerLinks.unlink(environmentId),
        [WS_METHODS.peerLinksSubscribeThread]: (input) => peerThreadRelay.subscribe(input),
        [WS_METHODS.peerLinksThreadHistoryPage]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(peerThreadRelay.historyPage(input)),
          ),
        [WS_METHODS.peerLinksThreadItem]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(peerThreadRelay.item(input)),
          ),
        [WS_METHODS.peerLinksPairClient]: (input) =>
          peerClientPairing.request(input, currentSession),
        [WS_METHODS.peerLinksPairLink]: (input) =>
          peerClientPairing.requestForLink(input, currentSession),
        [WS_METHODS.peerLinksAnswerRequest]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(peerLinkRequests.answer(input)),
          ),
        [WS_METHODS.toolsAgentMcpServers]: () => agentMcpServers.list,
        [WS_METHODS.toolsList]: Effect.fnUntraced(function* (input) {
          const thread =
            input.threadId === undefined
              ? undefined
              : (yield* threadManagement.getThreadRecords(input.threadId, []).pipe(
                  Effect.mapError(
                    (cause) =>
                      new AgentToolsListError({
                        message: `Couldn't read thread ${input.threadId}.`,
                        cause,
                      }),
                  ),
                )).thread;
          const projectId = thread?.projectId ?? input.projectId ?? null;
          // Some providers (Claude) scan skills per folder: the thread's worktree or project root.
          const cwd =
            thread?.worktreePath ??
            (projectId === null
              ? undefined
              : Option.getOrUndefined(
                  Option.map(
                    yield* projectService
                      .getById(projectId)
                      .pipe(Effect.orElseSucceed(() => Option.none())),
                    (project) => project.workspaceRoot,
                  ),
                ));
          if (cwd !== undefined) {
            const scanCwd = yield* projectService.workspaceScanDirectory(cwd);
            yield* Effect.forEach(
              (yield* providerRegistry.getProviders).filter((provider) => provider.enabled),
              (provider) =>
                providerRegistry.refreshWorkspaceSnapshot({
                  instanceId: provider.instanceId,
                  cwd,
                  scanCwd,
                }),
              { concurrency: "unbounded", discard: true },
            );
          }
          return listAgentTools({
            settings: yield* serverSettings.getSettings,
            projectId,
            overrides: thread?.toolOverrides,
            providers: yield* providerRegistry.getProviders,
            cwd,
            // A new thread would be the caller's own.
            ownerServers: yield* ownerMcpServers.forOwner(
              thread === undefined ? person : thread.ownerSubject,
            ),
          });
        }),
        [WS_METHODS.threadHandoffOptions]: ({ threadId }) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": threadId }).pipe(
            Effect.andThen(threadHandoff.options(threadId)),
          ),
        [WS_METHODS.threadHandoffStart]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(threadHandoff.start(input)),
          ),
        [WS_METHODS.threadHandoffAdopt]: ({ threadId }) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": threadId }).pipe(
            Effect.andThen(threadHandoff.adopt(threadId)),
            Effect.as({}),
          ),
        [WS_METHODS.threadHandoffCancel]: (input) =>
          Effect.annotateCurrentSpan({ "orchestration_v2.thread_id": input.threadId }).pipe(
            Effect.andThen(threadHandoff.cancel(input)),
            Effect.as({}),
          ),
        [WS_METHODS.serverGetSettings]: (_input) =>
          Effect.flatMap(serverSettings.getSettings, settingsForClient),
        [WS_METHODS.serverUpdateSettings]:
          /* Request instrumentation already owns the span; keep this helper in that context. */
          Effect.fnUntraced(function* ({
            patch,
            providerInstanceMutation,
            sparseResult,
            settingsDefaultsDigest,
          }) {
            const deviceHosts = patch.deviceHosts
              ? yield* remoteSshDeviceHosts(patch.deviceHosts).pipe(
                  Effect.provide(deviceHostContext),
                )
              : undefined;
            const nextPatch = { ...patch, ...(deviceHosts ? { deviceHosts } : {}) };
            const settings = yield* settingsSync.updateServer(nextPatch, providerInstanceMutation);
            const redacted = yield* settingsForClient(settings);
            return sparseResult === true &&
              settingsDefaultsDigest === SERVER_SETTINGS_DEFAULTS_DIGEST
              ? { ...redacted, sparseWire: true as const }
              : redacted;
          }),
        [WS_METHODS.serverDiscoverSourceControl]: (_input) => sourceControlDiscovery.discover,
        [WS_METHODS.serverCheckSecretSource]: (input) => secretCheck.check(input.source),
        [WS_METHODS.serverGetTraceDiagnostics]: (_input) =>
          TraceDiagnostics.readTraceDiagnostics({
            traceFilePath: config.serverTracePath,
            maxFiles: config.traceMaxFiles,
          }),
        [WS_METHODS.serverGetProcessDiagnostics]: (_input) => processDiagnostics.read,
        [WS_METHODS.serverGetHostResources]: (_input) => hostResources.read,
        [WS_METHODS.serverGetProcessResourceHistory]: (input) =>
          processResourceMonitor.readHistory(input),
        [WS_METHODS.serverGetResourceTelemetryHistory]: (input) =>
          resourceTelemetry.readHistory(input),
        [WS_METHODS.serverGetUsageSummary]: (input) => usage.readSummary(input),
        [WS_METHODS.serverRefreshUsageRates]: (_input) => usage.refreshRates,
        [WS_METHODS.serverRetryResourceTelemetry]: (_input) => resourceTelemetry.retry,
        [WS_METHODS.serverListTextGeneratorModels]: (input) => textGenerators.listModels(input),
        [WS_METHODS.serverSignalProcess]: (input) => processDiagnostics.signal(input),
        [WS_METHODS.serverReportClientActivity]: (input, metadata) =>
          Ref.update(rpcClientIds, (clientIds) => {
            const next = new Set(clientIds);
            next.add(RpcClientId.make(metadata.client.id));
            return next;
          }).pipe(
            Effect.andThen(
              backgroundPolicy.reportClientActivity(
                currentSessionId,
                RpcClientId.make(metadata.client.id),
                input,
              ),
            ),
          ),
        [WS_METHODS.subscribeServerConfig]: (input) =>
          Stream.unwrap(
            Effect.gen(function* () {
              const omitKeybindings = input.omitKeybindings === true;
              const keybindingsOverridesOnly =
                !omitKeybindings &&
                input.keybindingsOverridesOnly === true &&
                input.keybindingsDefaultsDigest === KEYBINDINGS_DEFAULTS_DIGEST;
              const modelCapabilityProfiles = input.modelCapabilityProfiles === true;
              const sparseSettings =
                input.sparseSettings === true &&
                input.settingsDefaultsDigest === SERVER_SETTINGS_DEFAULTS_DIGEST;
              const usageLimitsCommand = person === null && input.usageLimitsCommand === true;
              // An empty initial list also clears any sources cached by a previous session.
              const sourceChanges =
                person === null ? usageLimitSources.streamChanges : Stream.make([]);
              const workspaceSnapshotsOnDemand = input.workspaceSnapshotsOnDemand === true;
              // Only providers that can scan a cwd answer the client's on-demand catalog fetch.
              // Read per update, since a replaced instance can change that.
              const currentCatalogsPerCwd =
                workspaceSnapshotsOnDemand && input.providerCatalogsOnDemand === true
                  ? providerInstances.listInstances.pipe(
                      Effect.map(
                        (instances) =>
                          new Set(
                            instances
                              .filter((instance) => instance.snapshotForCwd !== undefined)
                              .map((instance) => instance.instanceId),
                          ),
                      ),
                    )
                  : Effect.succeed(new Set<string>());
              const catalogDigests = input.providerCatalogDigests === true;
              // Buffer changes through discovery and the initial snapshot's send.
              const keybindingsChanges = omitKeybindings
                ? Stream.empty
                : yield* keybindings.subscribeChanges;
              const settingsChanges = yield* serverSettings.subscribeChanges;
              const remoteTargets = yield* Effect.forkScoped(remoteOpenTargets.resolveTargets(), {
                startImmediately: true,
              });
              const directDiscovery = yield* DirectEndpoints.startDiscovery(directEndpoints);
              const editorResult = yield* externalLauncher.resolveAvailableEditors().pipe(
                Effect.flatMap((editors) =>
                  resolveEditorConfig(editors, externalLauncher.resolveFileManagerRevealKind()),
                ),
                Effect.forkScoped({ startImmediately: true }),
              );
              const config = yield* loadServerConfig({
                usageLimitsCommand,
                workspaceSnapshotsOnDemand,
                deferOpenDiscovery: true,
                omitKeybindings,
                catalogsPerCwd: yield* currentCatalogsPerCwd,
                catalogDigests,
                directEndpoints: directDiscovery.initial,
              });
              const keybindingsUpdates = keybindingsChanges.pipe(
                Stream.map((event) => ({
                  version: 1 as const,
                  type: "keybindingsUpdated" as const,
                  payload: {
                    keybindings: event.keybindings,
                    issues: event.issues,
                  },
                })),
              );
              const providerStatuses = Stream.zipLatestWith(
                // Seed the changes-only stream so early source refreshes pair with current providers.
                Stream.concat(
                  Stream.fromEffect(providerRegistry.getProviders),
                  providerRegistry.streamChanges,
                ),
                sourceChanges.pipe(
                  Stream.changesWith(
                    usageLimitsCommand ? sameUsageLimitCommandCoverage : () => true,
                  ),
                ),
                (providers, sources) =>
                  usageLimitsCommand
                    ? withUsageLimitsCommands(providers, sources)
                    : providersForClient(providers),
              ).pipe(
                (updates) =>
                  canManageProviders
                    ? Stream.zipLatestWith(
                        updates,
                        mcpSessions.startupFailureChanges,
                        withMcpFailures,
                      )
                    : updates,
                // Stripped before the de-dupe below, so snapshot-only changes send nothing.
                Stream.mapEffect((commandProviders) =>
                  workspaceSnapshotsOnDemand
                    ? currentCatalogsPerCwd.pipe(
                        Effect.map((catalogsPerCwd) =>
                          withoutWorkspaceSnapshots(
                            commandProviders,
                            catalogsPerCwd,
                            catalogDigests,
                          ),
                        ),
                      )
                    : Effect.succeed(commandProviders),
                ),
                // Compare initial paired values with the snapshot; blindly dropping them loses changes between snapshot and subscription.
                (updates) => Stream.concat(rpcInitialItems([config.providers]), updates),
                Stream.changesWith((previous, next) => sameJsonValue(previous, next)),
                Stream.drop(1),
                Stream.map((providers) => ({
                  version: 1 as const,
                  type: "providerStatuses" as const,
                  payload: { providers },
                })),
                Stream.debounce(Duration.millis(PROVIDER_STATUS_DEBOUNCE_MS)),
              );
              // Gate capability-specific events; older clients reject them and lose their config subscription.
              const environmentThemeUpdates =
                input.environmentThemes === true
                  ? environmentTheme.streamChanges.pipe(
                      Stream.map((themes) => ({
                        version: 1 as const,
                        type: "environmentThemesUpdated" as const,
                        payload: { themes },
                      })),
                    )
                  : Stream.empty;
              const usageLimitSourceUpdates =
                input.usageLimitSources === true
                  ? sourceChanges.pipe(
                      Stream.map((sources) => ({
                        version: 1 as const,
                        type: "usageLimitSourcesUpdated" as const,
                        payload: { sources },
                      })),
                    )
                  : Stream.empty;
              const hostPressureUpdates =
                input.hostPressure === true
                  ? hostResources.pressure.pipe(
                      Stream.map((payload) => ({
                        version: 1 as const,
                        type: "hostPressureUpdated" as const,
                        payload,
                      })),
                    )
                  : Stream.empty;
              const settingsUpdates = settingsChanges.pipe(
                Stream.mapEffect(settingsForClient),
                Stream.map((settings) => ({
                  version: 1 as const,
                  type: "settingsUpdated" as const,
                  payload: { settings },
                })),
              );

              const liveUpdates = Stream.merge(
                keybindingsUpdates,
                Stream.merge(
                  providerStatuses,
                  Stream.merge(
                    settingsUpdates,
                    Stream.merge(
                      environmentThemeUpdates,
                      Stream.merge(usageLimitSourceUpdates, hostPressureUpdates),
                    ),
                  ),
                ),
              );

              const editors = yield* Effect.sync(() => editorResult.pollUnsafe());
              const remoteResult = yield* Effect.sync(() => remoteTargets.pollUnsafe());
              const initialConfig = {
                ...config,
                ...(editors?._tag === "Success" ? editors.value : {}),
                ...(remoteResult?._tag === "Success"
                  ? { remoteOpenTargets: remoteResult.value }
                  : {}),
              };
              const updates = withLateConfigDiscovery(
                initialConfig,
                liveUpdates,
                {
                  // The snapshot may hold stale editors or targets from an expired cache; deliver its refresh.
                  resolveAvailableEditors: () => externalLauncher.resolveSettledAvailableEditors(),
                  resolveFileManagerRevealKind: () =>
                    externalLauncher.resolveSettledFileManagerRevealKind(),
                },
                { resolveTargets: () => remoteOpenTargets.resolveSettledTargets() },
                { resolve: () => directDiscovery.settled },
                serverEnvironment.getDescriptor.pipe(Effect.map((descriptor) => descriptor.label)),
                managedFolders.settledScratchRoot,
                { discoveryDeltas: input.discoveryDeltas === true },
              );
              const events = Stream.concat(
                rpcInitialItems([
                  { version: 1 as const, type: "snapshot" as const, config: initialConfig },
                ]),
                input.providerStatusDeltas === true || input.checkStampDeltas === true
                  ? updates.pipe(
                      withConfigDeltas(initialConfig.providers, {
                        providerStatusDeltas: input.providerStatusDeltas === true,
                        checkStampDeltas: input.checkStampDeltas === true,
                      }),
                    )
                  : updates,
              );
              return keybindingsOverridesOnly || modelCapabilityProfiles || sparseSettings
                ? events.pipe(
                    withCompactServerConfigStream({
                      keybindingsOverridesOnly,
                      modelCapabilityProfiles,
                      sparseSettings,
                    }),
                  )
                : events;
            }),
          ),
        [WS_METHODS.subscribeServerLifecycle]: (_input) =>
          Stream.unwrap(
            Effect.gen(function* () {
              const liveBuffer = yield* Queue.unbounded<ServerLifecycleStreamEvent>();
              yield* Effect.forkScoped(
                lifecycleEvents.stream.pipe(
                  Stream.runForEach((event) => Queue.offer(liveBuffer, event)),
                ),
                { startImmediately: true },
              );
              const snapshot = yield* lifecycleEvents.snapshot;
              const snapshotEvents = Array.from(snapshot.events).toSorted(
                (left, right) => left.sequence - right.sequence,
              );
              const liveEvents = Stream.fromQueue(liveBuffer).pipe(
                Stream.filter((event) => event.sequence > snapshot.sequence),
              );
              return Stream.concat(rpcInitialItems(snapshotEvents), liveEvents);
            }),
          ),
        [WS_METHODS.subscribeAuthAccess]: (_input) =>
          Stream.unwrap(
            Effect.gen(function* () {
              const liveBuffer = yield* Queue.unbounded<
                PairingGrantStore.BootstrapCredentialChange | SessionStore.SessionCredentialChange
              >();
              // Each store subscribes only when consumed, so start both before the snapshot read.
              yield* Effect.forkScoped(
                Stream.runForEach(bootstrapCredentials.streamChanges, (change) =>
                  Queue.offer(liveBuffer, change),
                ),
                { startImmediately: true },
              );
              yield* Effect.forkScoped(
                Stream.runForEach(sessions.streamChanges, (change) =>
                  Queue.offer(liveBuffer, change),
                ),
                { startImmediately: true },
              );
              const initialSnapshot = yield* loadAuthAccessSnapshot();
              const revisionRef = yield* Ref.make(1);

              const liveEvents: Stream.Stream<AuthAccessStreamEvent, AuthAccessStreamError> =
                Stream.fromQueue(liveBuffer).pipe(
                  Stream.mapEffect((change) =>
                    Ref.updateAndGet(revisionRef, (revision) => revision + 1).pipe(
                      Effect.map((revision) =>
                        toAuthAccessStreamEvent(change, revision, currentSessionId),
                      ),
                    ),
                  ),
                );

              return Stream.concat(
                rpcInitialItems([
                  {
                    version: 1 as const,
                    revision: 1,
                    type: "snapshot" as const,
                    payload: initialSnapshot,
                  },
                ]),
                liveEvents,
              );
            }),
          ),
        [WS_METHODS.subscribeResourceTelemetry]: (_input) =>
          Stream.unwrap(
            Effect.map(resourceTelemetry.subscribe, ({ latest, changes }) =>
              Stream.concat(Stream.make(latest), changes),
            ),
          ),
        [WS_METHODS.issuesList]: (input) => issues.list(input),
        [WS_METHODS.issuesSummaries]: (input) => issues.summaries(input),
        [WS_METHODS.issuesDetail]: (input) => issues.detail(input),
        [WS_METHODS.issuesComments]: (input) => issues.comments(input),
        [WS_METHODS.issuesTemplates]: (input) => issues.templates(input),
        [WS_METHODS.issuesCandidates]: (input) => issues.candidates(input),
        [WS_METHODS.issuesLinkedThreads]: (input) => threadIssues.linkedThreads(input),
        [WS_METHODS.issuesCreate]: (input) => issues.create(input),
        [WS_METHODS.issuesComment]: (input) => issues.comment(input),
        [WS_METHODS.issuesUpdate]: (input) => issues.update(input),
        [WS_METHODS.issuesSetState]: (input) => issues.setState(input),
        [WS_METHODS.issuesReact]: (input) => issues.react(input),
        [WS_METHODS.issueTrackersList]: () => issueTrackers.list,
        [WS_METHODS.issueTrackersConnect]: (input) => issueTrackers.connect(input),
        [WS_METHODS.issueTrackersBindProject]: (input) => issueTrackers.bindProject(input),
      });
      const pullRequestHandlers = ServerWsRpcGroups.pullRequest.of({
        [WS_METHODS.pullRequestsList]: (input) => pullRequests.list(input),
        [WS_METHODS.pullRequestsListStats]: (input) => pullRequests.listStats(input),
        [WS_METHODS.pullRequestsFilterOptions]: (input) => pullRequests.filterOptions(input),
        [WS_METHODS.pullRequestsRoutingIdentity]: (input) => pullRequests.routingIdentity(input),
        [WS_METHODS.pullRequestsRouting]: (input) => pullRequests.routing(input),
        [WS_METHODS.pullRequestsSummary]: (input) =>
          withPullRequestViewer(input, pullRequests.summary(input)),
        [WS_METHODS.pullRequestsStack]: (input) =>
          withPullRequestViewer(input, pullRequests.stack(input)),
        [WS_METHODS.pullRequestsLinkedThreads]: (input) =>
          resolvePullRequestSyncKey(input).pipe(
            Effect.flatMap((key) =>
              key === null
                ? Effect.succeed({ threads: [] })
                : listLinkedPullRequestThreads(key).pipe(
                    Effect.provideService(SqlClient.SqlClient, sql),
                  ),
            ),
          ),
        [WS_METHODS.pullRequestsDetail]: (input) =>
          withPullRequestViewer(input, openedPullRequestRead(pullRequests.detail(input))),
        [WS_METHODS.pullRequestsPreview]: (input) =>
          withPullRequestViewer(input, pullRequests.preview(input)),
        [WS_METHODS.pullRequestsChecks]: (input) =>
          withPullRequestViewer(input, pullRequests.checks(input)),
        [WS_METHODS.pullRequestsActivity]: (input) =>
          withPullRequestViewer(input, openedPullRequestRead(pullRequests.activity(input))),
        [WS_METHODS.pullRequestsReviewGuide]: (input) =>
          withPullRequestViewer(input, reviewGuides.get(input)),
        [WS_METHODS.pullRequestsGenerateReviewGuide]: (input) =>
          withPullRequestViewer(input, reviewGuides.generate(input)),
        [WS_METHODS.pullRequestsThreadComments]: (input) =>
          withPullRequestViewer(input, pullRequests.threadComments(input)),
        [WS_METHODS.pullRequestsDiffFileContents]: (input) =>
          withPullRequestViewer(input, pullRequests.diffFileContents(input)),
        [WS_METHODS.pullRequestsFilesViewed]: (input) =>
          withPullRequestViewer(input, pullRequests.filesViewed(input)),
        [WS_METHODS.pullRequestsChangeBreakdown]: (input) =>
          withPullRequestViewer(input, pullRequests.changeBreakdown(input)),
        [WS_METHODS.pullRequestsBaseState]: (input) =>
          withPullRequestViewer(input, pullRequests.baseState(input)),
        [WS_METHODS.pullRequestsReleaseState]: (input) =>
          withPullRequestViewer(input, pullRequests.releaseState(input)),
        [WS_METHODS.pullRequestsDispatchRelease]: (input) =>
          withPullRequestViewer(input, pullRequests.dispatchRelease(input)),
        [WS_METHODS.pullRequestsSetFilesViewed]: (input) =>
          withPullRequestViewer(input, pullRequests.setFilesViewed(input)),
        [WS_METHODS.pullRequestsRerunChecks]: (input) =>
          withPullRequestViewer(input, pullRequests.rerunChecks(input)).pipe(Effect.asVoid),
        [WS_METHODS.pullRequestsRunAction]: (input) =>
          withPullRequestViewer(input, pullRequests.runAction(input)).pipe(
            Effect.tap(() =>
              resolvePullRequestSyncKey(input).pipe(
                Effect.flatMap((key) =>
                  key === null ? Effect.void : pullRequestSync.requestSync(key),
                ),
              ),
            ),
          ),
        [WS_METHODS.pullRequestsUpdate]: (input) =>
          withPullRequestViewer(input, pullRequests.update(input)),
        [WS_METHODS.pullRequestsComment]: (input) =>
          withPullRequestViewer(input, pullRequests.comment(input)),
        [WS_METHODS.pullRequestsUpdateComment]: (input) =>
          withPullRequestViewer(input, pullRequests.updateComment(input)),
        [WS_METHODS.pullRequestsSubmitReview]: (input) =>
          withPullRequestViewer(input, pullRequests.submitReview(input)),
        [WS_METHODS.pullRequestsReplyToThread]: (input) =>
          withPullRequestViewer(input, pullRequests.replyToThread(input)),
        [WS_METHODS.pullRequestsSetThreadResolution]: (input) =>
          withPullRequestViewer(input, pullRequests.setThreadResolution(input)),
        [WS_METHODS.pullRequestsSetReaction]: (input) =>
          withPullRequestViewer(input, pullRequests.setReaction(input)),
        [WS_METHODS.pullRequestsReportState]: (input) => pullRequests.reportState(input),
        [WS_METHODS.pullRequestsInvalidate]: (input) =>
          pullRequests
            .invalidate(input, { notifyReaders: true })
            .pipe(
              Effect.andThen(
                input.reference === undefined || input.filesViewedOnly === true
                  ? Effect.void
                  : resolvePullRequestSyncKey(input.reference).pipe(
                      Effect.flatMap((key) =>
                        key === null ? Effect.void : pullRequestSync.requestSync(key),
                      ),
                    ),
              ),
            ),
        [WS_METHODS.pullRequestsSubscribeRefreshes]: (input) =>
          input.scoped === true
            ? pullRequests.subscribeRefreshEvents
            : pullRequests.subscribeRefreshes,
        [WS_METHODS.pullRequestsArtifacts]: (input) =>
          withPullRequestViewer(input, pullRequests.artifacts(input)).pipe(
            Effect.map(({ items, hasNextPage }) => {
              const requested = input.html;
              if (requested) {
                const report = items.find(
                  (item) =>
                    item.number === requested.number && item.updatedAt === requested.updatedAt,
                );
                return { items: [], hasNextPage, html: report?.html };
              }
              return {
                items: items.map(
                  ({ number, name, author, commitSha, markdown, html, updatedAt }) => ({
                    number,
                    name,
                    author,
                    commitSha,
                    markdown,
                    htmlUpdatedAt: html === undefined ? undefined : updatedAt,
                  }),
                ),
                hasNextPage,
              };
            }),
          ),
        [WS_METHODS.pullRequestsReviewerCandidates]: (input) =>
          withPullRequestViewer(input, pullRequests.reviewerCandidates(input)),
        [WS_METHODS.pullRequestsRequestReviewers]: (input) =>
          withPullRequestViewer(input, pullRequests.requestReviewers(input)),
        [WS_METHODS.pullRequestsLabelCandidates]: (input) =>
          withPullRequestViewer(input, pullRequests.labelCandidates(input)),
        [WS_METHODS.pullRequestsSetLabels]: (input) =>
          withPullRequestViewer(input, pullRequests.setLabels(input)),
        [WS_METHODS.pullRequestsSubscribeLinkedThreadRefreshes]: () =>
          pullRequests.subscribeLinkedThreadRefreshes,
      });
      const workspaceHandlers = ServerWsRpcGroups.workspace.of({
        [WS_METHODS.mcpAppsCallTool]: (input) => mcpAppRequests.callTool(input),
        [WS_METHODS.mcpAppsToolInfo]: (input) => mcpAppRequests.toolInfo(input),
        [WS_METHODS.mcpAppsUpdateModelContext]: (input) => mcpAppRequests.updateModelContext(input),
        [WS_METHODS.mcpAppsReadResource]: (input) => mcpAppRequests.readResource(input),
        [WS_METHODS.providerMcpSignInStart]: (input) => mcpSignIn.start(input),
        [WS_METHODS.providerMcpStartupMessage]: (input) =>
          // As for the failures themselves: a guest is refused whatever scopes the session has.
          canManageProviders
            ? mcpSessions.startupMessage(input).pipe(Effect.map((message) => ({ message })))
            : Effect.fail(rpcAuthorizationError(AuthProvidersManageScope)),
        [WS_METHODS.providerMcpSignInComplete]: (input) => mcpSignIn.complete(input),
        [WS_METHODS.mcpGatewayServers]: (input) => mcpSignIn.gatewayServers(input),
        [WS_METHODS.mcpServerIcons]: () => mcpSignIn.serverIcons,
        [WS_METHODS.mcpGatewaySignInStart]: (input) => mcpSignIn.gatewaySignInStart(input),
        [WS_METHODS.mcpGatewaySignInComplete]: (input) => mcpSignIn.gatewaySignInComplete(input),
        [WS_METHODS.mcpGatewaySignOut]: (input) => mcpSignIn.gatewaySignOut(input),
        [WS_METHODS.workspaceListFolders]: (input) => workspaceFolders.list(input),
        [WS_METHODS.workspaceScanFolders]: (input) => workspaceFolders.scan(input),
        [WS_METHODS.workspaceTaskFolder]: (input) =>
          taskFolders.find(input.worktreePath).pipe(Effect.map((taskFolder) => ({ taskFolder }))),
        [WS_METHODS.workspaceAddTaskFolderRepository]: (input) => taskFolders.addRepository(input),
        [WS_METHODS.workspaceLayoutCommands]: (input) =>
          taskFolders.layoutCommands(input.projectId),
        // The one place an approval is recorded: a person's client session, behind the scope.
        [WS_METHODS.workspaceApproveLayoutCommands]: (input) =>
          Effect.forEach(
            input.approvals,
            (approval) =>
              layoutCommandApprovalWrites.set({ projectId: input.projectId, ...approval }),
            { discard: true },
          ).pipe(Effect.andThen(taskFolders.layoutCommands(input.projectId))),
        [WS_METHODS.sourceControlLookupRepository]: (input) =>
          sourceControlRepositories.lookupRepository(input),
        [WS_METHODS.sourceControlCloneRepository]: (input) =>
          sourceControlRepositories.cloneRepository(input),
        [WS_METHODS.projectCloneStart]: (input) =>
          projectCloneTracker.start(input, {
            createProject: (project) =>
              projectService
                .create({
                  commandId: CommandId.make(`project-clone-create:${project.projectId}`),
                  projectId: project.projectId,
                  title: project.title,
                  workspaceRoot: project.workspaceRoot,
                  createWorkspaceRootIfMissing: true,
                })
                .pipe(
                  Effect.asVoid,
                  Effect.mapError(
                    (cause) =>
                      new OrchestrationDispatchCommandError({
                        message: "Failed to create clone project.",
                        cause,
                      }),
                  ),
                ),
            onCloned: (project) =>
              repositoryIdentityResolver.resolve(project.workspaceRoot, { refresh: true }).pipe(
                Effect.andThen(
                  projectService.update({
                    commandId: CommandId.make(`project-clone-done:${project.projectId}`),
                    projectId: project.projectId,
                  }),
                ),
                Effect.andThen(refreshGitStatus(project.workspaceRoot)),
                // The folder was empty when the project was created, so the cached
                // enrichment says "no repository" and clients cannot group it yet.
                Effect.andThen(projectEnrichment.invalidate([project.workspaceRoot])),
                Effect.andThen(projectEnrichment.request(project.workspaceRoot)),
                Effect.ignoreCause({ log: true }),
              ),
          }),
        [WS_METHODS.projectsEnsureScratch]: () =>
          managedFolders.ensureScratchProject.pipe(
            Effect.mapError(
              (cause) => new OrchestrationDispatchCommandError({ message: cause.message, cause }),
            ),
          ),
        [WS_METHODS.projectsCreateNew]: (input) =>
          managedFolders
            .createNamedProject(input)
            .pipe(
              Effect.mapError(
                (cause) => new OrchestrationDispatchCommandError({ message: cause.message, cause }),
              ),
            ),
        [WS_METHODS.threadsMoveWorkspace]: (input) =>
          threadWorkspace
            .moveWorkspace(input)
            .pipe(
              Effect.mapError(
                (cause) => new OrchestrationDispatchCommandError({ message: cause.message, cause }),
              ),
            ),
        [WS_METHODS.projectsCreateFromThread]: (input) =>
          threadWorkspace
            .promote(input)
            .pipe(
              Effect.mapError(
                (cause) => new OrchestrationDispatchCommandError({ message: cause.message, cause }),
              ),
            ),
        [WS_METHODS.projectCloneCancel]: (input) =>
          projectCloneTracker.cancel(input.projectId).pipe(Effect.map((applied) => ({ applied }))),
        [WS_METHODS.projectCloneRetry]: (input) =>
          projectCloneTracker.retry(input.projectId).pipe(Effect.map((applied) => ({ applied }))),
        [WS_METHODS.subscribeProjectClones]: () => projectCloneTracker.stream,
        [WS_METHODS.sourceControlPublishHost]: (input) =>
          sourceControlRepositories.publishHost(input),
        [WS_METHODS.sourceControlPublishRepository]: (input) =>
          sourceControlRepositories
            .publishRepository(input)
            .pipe(
              Effect.ensuring(
                repositoryIdentityResolver
                  .resolve(input.cwd, { refresh: true })
                  .pipe(
                    Effect.ignoreCause({ log: true }),
                    Effect.andThen(
                      refreshGitStatus(input.cwd).pipe(Effect.ignoreCause({ log: true })),
                    ),
                  ),
              ),
            ),
        [WS_METHODS.projectsSearchEntries]: (input) =>
          workspaceEntries.search(input).pipe(
            Effect.mapError(
              (cause) =>
                new ProjectSearchEntriesError({
                  cwd: input.cwd,
                  queryLength: input.query.length,
                  limit: input.limit,
                  ...projectEntriesFailureContext(cause),
                  cause,
                }),
            ),
          ),
        [WS_METHODS.projectsSearchContents]: (input) =>
          workspaceEntries.searchContents(input).pipe(
            Effect.mapError(
              (cause) =>
                new ProjectSearchContentsError({
                  cwd: input.cwd,
                  queryLength: input.query.length,
                  limit: input.limit,
                  ...projectEntriesFailureContext(cause),
                  cause,
                }),
            ),
          ),
        [WS_METHODS.projectsListEntries]: (input) =>
          workspaceEntries.list(input).pipe(
            Effect.mapError(
              (cause) =>
                new ProjectListEntriesError({
                  ...input,
                  ...projectEntriesFailureContext(cause),
                  cause,
                }),
            ),
          ),
        [WS_METHODS.projectsListIgnoredFiles]: (input) =>
          workspaceEntries.listIgnoredFiles(input).pipe(
            Effect.mapError(
              (cause) =>
                new ProjectListEntriesError({
                  ...input,
                  ...projectEntriesFailureContext(cause),
                  cause,
                }),
            ),
          ),
        [WS_METHODS.projectsReadFile]: (input) =>
          workspaceFileSystem.readFile(input).pipe(
            Effect.mapError(
              (cause) =>
                new ProjectReadFileError({
                  ...input,
                  ...projectFileFailureContext(cause),
                  cause,
                }),
            ),
          ),
        [WS_METHODS.projectsWriteFile]: (input) =>
          workspaceFileSystem.writeFile(input).pipe(
            // A stale save is a normal outcome the client acts on, not a
            // write failure, so it keeps its own tag.
            Effect.mapError((cause) =>
              cause._tag === "ProjectWriteFileStaleError"
                ? cause
                : new ProjectWriteFileError({
                    cwd: input.cwd,
                    relativePath: input.relativePath,
                    ...projectFileFailureContext(cause),
                    cause,
                  }),
            ),
          ),
        [WS_METHODS.projectsMutate]: (mutation) =>
          startup.enqueueCommand(mutateProject(mutation)).pipe(
            Effect.mapError(
              (cause) =>
                new ProjectMutationError({
                  commandId: mutation.commandId,
                  message:
                    cause._tag === "ProjectNotEmptyError" || cause._tag === "ProjectInvalidError"
                      ? cause.message
                      : "Failed to mutate project.",
                  cause,
                }),
            ),
          ),
        [WS_METHODS.shellOpenInEditor]: (input) => externalLauncher.launchEditor(input),
        [WS_METHODS.filesystemGetMetadata]: (input) => workspaceFileSystem.getMetadata(input),
        [WS_METHODS.filesystemBrowse]: (input) =>
          workspaceEntries.browse(input).pipe(
            Effect.mapError(
              (cause) =>
                new FilesystemBrowseError({
                  ...input,
                  ...filesystemBrowseFailureContext(cause),
                  cause,
                }),
            ),
          ),
        [WS_METHODS.attachmentsCreateUploadUrl]: (input) => issueAttachmentUploadUrl(input),
        [WS_METHODS.attachmentsDelete]: (input) => deletePendingAttachment(input.attachmentId),
        [WS_METHODS.attachmentsRetryDelivery]: (input) => retryDelivery(input),
        [WS_METHODS.agentSessionsScan]: () => agentSessionScanner.scan,
        [WS_METHODS.agentSessionsImport]: (input) =>
          agentSessionImporter.importRecentAgentThreads(input),
        [WS_METHODS.assetsCreateUrl]:
          /* Request instrumentation already owns the span; keep this helper in that context. */
          Effect.fnUntraced(function* (input) {
            const path = yield* Path.Path;
            if (
              input.resource._tag === "attachment" ||
              input.resource._tag === "native-app-icon" ||
              input.resource._tag === "environment-theme-background" ||
              input.resource._tag === "tool-output-image" ||
              input.resource._tag === SOURCE_CONTROL_MEDIA_ASSET ||
              // A network path is served only from the thread's project, looked up below.
              (input.resource._tag === "media-file" &&
                path.isAbsolute(input.resource.path) &&
                !isNetworkPath(input.resource.path))
            ) {
              return yield* issueAssetUrl({ resource: input.resource });
            }
            if (input.resource._tag === "draft-workspace-file") {
              return yield* issueAssetUrl({
                resource: input.resource,
                workspaceRoot: input.resource.cwd,
              });
            }
            if (input.resource._tag === "project-favicon") {
              const project = yield* projectStore
                .findActiveByWorkspaceRoot(input.resource.cwd)
                .pipe(
                  Effect.mapError(
                    (cause) =>
                      new AssetWorkspaceContextResolutionError({
                        resource: input.resource,
                        cause,
                      }),
                  ),
                );
              if (Option.isNone(project)) {
                return yield* new AssetWorkspaceContextNotFoundError({
                  resource: input.resource,
                });
              }
              // Clone projects precede their files; clients retry asset URLs after clone completion.
              const clone = yield* projectCloneTracker.get(project.value.projectId);
              return yield* issueAssetUrl({
                resource: input.resource,
                ...(project.value.faviconPath
                  ? { projectFaviconPath: project.value.faviconPath }
                  : {}),
                ...(clone !== null && clone.destinationPath === project.value.workspaceRoot
                  ? { projectCheckout: clone.phase === "done" ? "cloned" : "pending" }
                  : {}),
              });
            }
            const thread = yield* threadManagement
              .getThreadRecords(input.resource.threadId, [])
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new AssetWorkspaceContextResolutionError({
                      resource: input.resource,
                      cause,
                    }),
                ),
              );
            if (thread.thread.workspaceRoot === null) {
              return yield* new AssetWorkspaceContextNotFoundError({
                resource: input.resource,
              });
            }
            return yield* issueAssetUrl({
              resource: input.resource,
              workspaceRoot: thread.thread.workspaceRoot,
            });
          }),
        [WS_METHODS.assetsPersistChatAttachments]: (input) =>
          persistChatAttachments(input).pipe(Effect.map((attachments) => ({ attachments }))),
        [WS_METHODS.subscribeVcsStatus]: (input) => vcsStatusBroadcaster.streamStatus(input),
        [WS_METHODS.subscribeWorktreeSetup]: (input) => worktreeSetupTracker.stream(input),
        [WS_METHODS.worktreeSetupCancel]: (input) =>
          worktreeSetupTracker
            .cancel(input.threadId)
            .pipe(Effect.map((cancelled) => ({ cancelled }))),
        [WS_METHODS.vcsRefreshStatus]: (input) =>
          vcsStatusBroadcaster
            .refreshStatus(input.cwd, { localOnly: input.localOnly ?? false })
            .pipe(
              Effect.map((result) =>
                input.omitResult === true
                  ? {
                      omitted: true as const,
                      ...(result.refsDigest === undefined ? {} : { refsDigest: result.refsDigest }),
                    }
                  : result,
              ),
            ),
        [WS_METHODS.vcsPull]: (input) =>
          gitWorkflow.pullCurrentBranch(input.cwd).pipe(
            Effect.matchCauseEffect({
              onFailure: (cause) => Effect.failCause(cause),
              onSuccess: (result) =>
                refreshGitStatus(input.cwd).pipe(Effect.ignore({ log: true }), Effect.as(result)),
            }),
          ),
        [WS_METHODS.gitRunStackedAction]: (input) =>
          Stream.callback<GitActionProgressEvent, GitManagerServiceError>((queue) =>
            gitWorkflow
              .runStackedAction(input, {
                actionId: input.actionId,
                progressReporter: {
                  publish: (event) => Queue.offer(queue, event).pipe(Effect.asVoid),
                },
              })
              .pipe(
                Effect.matchCauseEffect({
                  // Earlier steps (branch, commit) may have landed before the failing one.
                  onFailure: (cause) =>
                    refreshGitStatus(input.cwd).pipe(Effect.andThen(Queue.failCause(queue, cause))),
                  onSuccess: (result) =>
                    (input.threadId === undefined
                      ? Effect.void
                      : linkCreatedPullRequest({
                          threadId: input.threadId,
                          cwd: input.cwd,
                          result,
                          commandId: serverCommandId("pr-created-link"),
                        }).pipe(
                          Effect.provideService(Orchestrator.OrchestratorV2, orchestrationEngine),
                          Effect.provideService(ProjectService.ProjectService, projectService),
                          Effect.provideService(
                            RepositoryIdentityResolver.RepositoryIdentityResolver,
                            repositoryIdentityResolver,
                          ),
                        )
                    ).pipe(
                      Effect.andThen(
                        refreshPushedPullRequests(input, result).pipe(
                          Effect.provideService(Orchestrator.OrchestratorV2, orchestrationEngine),
                          Effect.provideService(ProjectStore.ProjectStoreV2, projectStore),
                          Effect.provideService(
                            PullRequestService.PullRequestService,
                            pullRequests,
                          ),
                        ),
                      ),
                      Effect.andThen(refreshGitStatus(input.cwd)),
                      Effect.andThen(Queue.end(queue).pipe(Effect.asVoid)),
                    ),
                }),
              ),
          ),
        [WS_METHODS.gitResolvePullRequest]: (input) => gitWorkflow.resolvePullRequest(input),
        [WS_METHODS.gitPreparePullRequestThread]: (input) =>
          (input.mode === "local"
            ? assertCheckoutIdle("GitWorkflowService.preparePullRequestThread", input.cwd)
            : Effect.void
          ).pipe(
            Effect.andThen(gitWorkflow.preparePullRequestThread(input)),
            Effect.tap(() => refreshGitStatus(input.cwd)),
          ),
        [WS_METHODS.vcsListRefs]: (input) => gitWorkflow.listRefs(input),
        [WS_METHODS.vcsCreateWorktree]: (input) =>
          // A project that tracks repositories gets a task folder, as its new worktree threads do.
          taskFolders.createForProjectFolder(input, { projectCommands }).pipe(
            Effect.mapError(
              (cause) =>
                new GitCommandError({
                  operation: "TaskFolders.create",
                  command: "git worktree add",
                  cwd: input.cwd,
                  detail: cause.detail,
                }),
            ),
            Effect.filterOrElse(
              (created) => created !== null,
              () => gitWorkflow.createWorktree(input),
            ),
            Effect.tap(() => refreshGitStatus(input.cwd)),
          ),
        // Inline handlers share the RPC instrumentation span.
        [WS_METHODS.vcsRemoveWorktree]: Effect.fnUntraced(function* (input) {
          const path = yield* Path.Path;
          // The client's deletion prompt may predate another thread attaching,
          // and its sidebar does not include every archived conversation.
          const owners = yield* sql<{ workspace_root: string }>`
                SELECT json_extract(payload_json, '$.workspaceRoot') AS workspace_root
                FROM orchestration_v2_projection_threads
                WHERE deleted_at IS NULL
                  AND json_extract(payload_json, '$.workspaceRoot') IS NOT NULL
                UNION ALL
                SELECT location.cwd AS workspace_root
                FROM conversation_location_attachments AS attachment
                JOIN source_locations AS location ON location.location_id = attachment.location_id
                WHERE attachment.detached_at IS NULL
              `.pipe(
            Effect.mapError(
              (cause) =>
                new GitCommandError({
                  operation: "vcs.removeWorktree",
                  command: "git worktree remove",
                  cwd: input.cwd,
                  detail: "Could not verify workspace ownership; the worktree was preserved.",
                  cause,
                }),
            ),
          );
          if (
            owners.some((owner) => {
              const relative = path.relative(
                path.resolve(input.path),
                path.resolve(owner.workspace_root),
              );
              return (
                relative === "" ||
                (relative !== ".." &&
                  !relative.startsWith(`..${path.sep}`) &&
                  !path.isAbsolute(relative))
              );
            })
          ) {
            return yield* new GitCommandError({
              operation: "vcs.removeWorktree",
              command: "git worktree remove",
              cwd: input.cwd,
              detail: "This worktree is still used by another conversation.",
            });
          }
          yield* (yield* SourceRecordingService).beforeRemove({ path: input.path }).pipe(
            Effect.mapError(
              (cause) =>
                new GitCommandError({
                  operation: "vcs.removeWorktree",
                  command: "git worktree remove",
                  cwd: input.cwd,
                  detail: "Source recording failed; the worktree was preserved.",
                  cause,
                }),
            ),
          );
          yield* taskFolders
            .removeWorktree({
              cwd: input.cwd,
              path: input.path,
              force: input.force === true,
              projectCommands,
            })
            .pipe(
              Effect.mapError((cause) =>
                cause._tag === "TaskFolderError"
                  ? new GitCommandError({
                      operation: "TaskFolders.remove",
                      command: "git worktree remove",
                      cwd: input.cwd,
                      detail: cause.detail,
                    })
                  : cause,
              ),
            );
          // No project-root refresh here: the client awaits vcs.refreshStatus right after, and a
          // second refresh would queue behind this one and reread an unchanged repository.
          // Subscribers of the removed checkout learn it is no longer a repository.
          yield* vcsStatusBroadcaster
            .refreshLocalStatus(input.path)
            .pipe(Effect.ignoreCause({ log: true }), Effect.forkDetach, Effect.asVoid);
        }),
        [WS_METHODS.vcsCreateRef]: (input) =>
          (input.switchRef
            ? assertCheckoutIdle("GitWorkflowService.createRef", input.cwd)
            : Effect.void
          ).pipe(
            Effect.andThen(gitWorkflow.createRef(input)),
            Effect.tap(() =>
              input.switchRef
                ? vcsStatusBroadcaster.refreshAfterCheckout(input.cwd)
                : refreshGitStatus(input.cwd),
            ),
          ),
        [WS_METHODS.vcsSwitchRef]: (input) =>
          assertCheckoutIdle("GitWorkflowService.switchRef", input.cwd).pipe(
            Effect.andThen(gitWorkflow.switchRef(input)),
            Effect.tap(() => vcsStatusBroadcaster.refreshAfterCheckout(input.cwd)),
          ),
        [WS_METHODS.vcsInit]: (input) =>
          vcsProvisioning.initRepository(input).pipe(Effect.tap(() => refreshGitStatus(input.cwd))),
        [WS_METHODS.reviewGetDiffPreview]: (input) => review.getDiffPreview(input),
        [WS_METHODS.reviewGetDiffFileContents]: (input) => review.getDiffFileContents(input),
        [WS_METHODS.sourceControlSignInStart]: (input) => sourceControlSignIn.start(input),
        [WS_METHODS.sourceControlSignInWait]: (input) => sourceControlSignIn.wait(input),
        [WS_METHODS.sourceControlSignInCancel]: (input) => sourceControlSignIn.cancel(input),
        [WS_METHODS.sourceControlAppAccess]: (input) => sourceControlSignIn.access(input),
        [WS_METHODS.sourceControlStarred]: (input) => sourceControlSignIn.starred(input),
        [WS_METHODS.sourceControlStar]: (input) => sourceControlSignIn.star(input),
        [WS_METHODS.subscribeVcsBranch]: (input) => vcsStatusBroadcaster.streamBranchStatus(input),
        [WS_METHODS.vcsRefreshBranch]: (input) =>
          vcsStatusBroadcaster.refreshBranchStatus(input).pipe(Effect.asVoid),
        [WS_METHODS.reviewGetBranchCommits]: (input) => review.getBranchCommits(input),
      });
      const seszatHandlers = ServerWsRpcGroups.seszat.of({
        [WS_METHODS.peopleGet]: () => threadPeople.describe(person),
        [WS_METHODS.guidanceGet]: ({ instanceId, threadId }) =>
          requireGuidanceOwner(instanceId, threadId).pipe(
            Effect.flatMap(({ owner, driver }) =>
              LocalGuidance.read(sql, owner, instanceId, driver),
            ),
          ),
        [WS_METHODS.guidanceEdit]: (input) =>
          requireGuidanceOwner(input.instanceId, input.threadId).pipe(
            Effect.flatMap(({ owner, driver }) =>
              applicationAgents.hasOwnerLibrary(owner)
                ? Effect.fail(
                    new GuidanceError({
                      message:
                        "Per-instance guidance storage has been retired. Use the unified Rules & Skills library.",
                    }),
                  )
                : LocalGuidance.edit(sql, owner, input, driver),
            ),
          ),
        // Inline handlers share the RPC instrumentation span.
        [WS_METHODS.providerGetThreadLastAccount]: Effect.fnUntraced(function* (input) {
          if (person !== null) return null;
          const context = yield* projections
            .getThreadProviderContext(input.threadId, input.instanceId)
            .pipe(
              Effect.mapError(
                () =>
                  // oxlint-disable-next-line t3code/require-error-cause -- wire error with only a detail field; the read failure stays server-side
                  new UsageLimitSourceError({
                    detail: "Could not read the thread's provider.",
                  }),
              ),
            );
          const providerThread = context.providerThreads.find(
            (candidate) => candidate.id === context.thread.activeProviderThreadId,
          );
          if (
            providerThread?.driver !== "codex" ||
            providerThread.providerInstanceId !== input.instanceId
          )
            return null;
          const nativeId = providerThread.nativeThreadRef?.nativeId;
          return nativeId ? yield* usageLimitSources.readLastAccount(nativeId) : null;
        }),
        [WS_METHODS.serverGetPeerConnections]: () => peerConnections.get,
        [WS_METHODS.serverAuthorizePeerConnection]: (input) =>
          peerConnections.authorize(currentSession, input),
        [WS_METHODS.serverRunEphemeral]: runEphemeral,
        [WS_METHODS.serverGetModelRouting]: () =>
          modelRouting.getPolicy.pipe(
            Effect.mapError((error) => new SettingsSyncError({ message: error.message })),
          ),
        [WS_METHODS.serverGetModelRoutingState]: () =>
          modelRouting.getState.pipe(
            Effect.map((state) => (person === null ? state : { ...state, allocations: [] })),
            Effect.mapError((error) => new SettingsSyncError({ message: error.message })),
          ),
        [WS_METHODS.serverPreviewModelRouting]: (input) =>
          Effect.gen(function* () {
            const settings = yield* serverSettings.getSettings;
            return yield* modelRouting.preview({
              settings,
              projectId: input.projectId ?? null,
              runtimeMode: input.runtimeMode,
              locationContext: input.locationContext,
              tiers: input.tiers,
            });
          }).pipe(Effect.mapError((error) => new SettingsSyncError({ message: error.message }))),
        [WS_METHODS.serverUpdateModelRouting]: (input) =>
          modelRouting
            .publishPolicy(input)
            .pipe(Effect.mapError((error) => new SettingsSyncError({ message: error.message }))),
        [WS_METHODS.serverGetSharedSettings]: () =>
          person === null
            ? settingsSync.get
            : Effect.succeed({
                enabled: false,
                revision: 0,
                values: {},
                pending: false,
                error: null,
              }),
        [WS_METHODS.serverUpdateSharedSettings]: (write) => settingsSync.update(write),
        [WS_METHODS.editorOpenFile]: (input) =>
          // A named location is authoritative and must belong to this
          // conversation: the id keys the editor session while the directory
          // is where it runs, so a mismatched pair would name one place and
          // act on another.
          resolveEditorLocationCwd(conversationLocations, input).pipe(
            Effect.flatMap((cwd) => editorSessions.openFile({ ...input, cwd })),
          ),
        [WS_METHODS.conversationLocationsRead]: (input) =>
          conversationLocations.read(input.threadId),
        [WS_METHODS.sourceLocationRestoreRead]: (input) => sourceRestores.read(input),
        [WS_METHODS.sourceLocationRestore]: (input) => sourceRestoreQueue.request(input),
        [WS_METHODS.conversationLocationsChange]: (input) =>
          Effect.gen(function* () {
            if (!currentSession.scopes.includes(AuthFilesystemWriteScope)) {
              const allowed =
                input.change.type === "prepare" &&
                "sourceLocationId" in input.change &&
                (yield* conversationLocations.isExpiredLocationPrepare(
                  input.threadId,
                  input.change.sourceLocationId,
                ));
              if (!allowed) return yield* rpcAuthorizationError(AuthFilesystemWriteScope);
            }
            return yield* conversationLocations.request(input);
          }),
        [WS_METHODS.conversationLocationsRetry]: (input) =>
          Effect.gen(function* () {
            if (!currentSession.scopes.includes(AuthFilesystemWriteScope)) {
              const operation = yield* conversationLocations.operation(
                input.threadId,
                input.commandId,
              );
              const allowed =
                operation !== null &&
                operation.change.type === "prepare" &&
                "sourceLocationId" in operation.change &&
                (yield* conversationLocations.isExpiredLocationPrepare(
                  input.threadId,
                  operation.change.sourceLocationId,
                ));
              if (!allowed) return yield* rpcAuthorizationError(AuthFilesystemWriteScope);
            }
            return yield* conversationLocations.retry(input);
          }),
        [WS_METHODS.reviewGetConversationChanges]: (input) => conversationChanges.read(input),
        [WS_METHODS.threadReadResource]: (input) =>
          readThreadResource(input, authorizeThreadRead(input.threadId)),
        [WS_METHODS.reviewGetConversationRangeDiff]: (input) =>
          conversationChanges.rangeDiff(input),
      });
      // One `toLayer` over the whole group exceeds TypeScript's per-expression instantiation budget.
      return Context.mergeAll(
        yield* ServerWsRpcGroups.session.toHandlers(sessionHandlers),
        yield* ServerWsRpcGroups.server.toHandlers(serverHandlers),
        yield* ServerWsRpcGroups.pullRequest.toHandlers(pullRequestHandlers),
        yield* ServerWsRpcGroups.workspace.toHandlers(workspaceHandlers),
        yield* ServerWsRpcGroups.seszat.toHandlers(seszatHandlers),
      );
    }),
  );

// Default socket-level Defect frames end every pending client request.
export const WS_RPC_SERVER_OPTIONS = {
  disableTracing: true,
  disableFatalDefects: true,
} as const;

export const layer = Layer.unwrap(
  Effect.gen(function* () {
    const serverBrowser = yield* ServerBrowser.ServerBrowser;
    const browserBroker = yield* PreviewAutomationBroker;
    const secrets = yield* ServerSecretStore.ServerSecretStore;
    const verifyBrowser = makeBrowserVerifier(
      yield* secrets.getOrCreateRandom("browser-operator", 32),
    );
    const previewTunnel = yield* PreviewTunnel;
    const devLinks = yield* DevLinks.DevLinks;
    const verifyThreadRead = makeThreadReadVerifier(
      yield* secrets.getOrCreateRandom("thread-read-operator", 32),
    );
    const providerMaintenanceRunner = yield* ProviderMaintenanceRunner.ProviderMaintenanceRunner;
    const pullRequests = yield* PullRequestService.PullRequestService;
    const peers = yield* PeerConnections.PeerConnections;
    const issues = yield* IssueService.IssueService;
    const threadIssues = yield* ThreadIssueService.ThreadIssueService;
    const issueTrackers = yield* IssueTrackerConnections.IssueTrackerConnections;
    const reviewGuides = yield* PullRequestReviewGuideService.PullRequestReviewGuideService;
    const peerLinks = yield* PeerLinks.PeerLinks;
    const peerLinkRequests = yield* PeerLinkRequests.PeerLinkRequests;
    const peerThreadRelay = yield* PeerThreadRelay.PeerThreadRelay;
    const peerClientPairing = yield* PeerClientPairing.PeerClientPairing;
    const threadHandoff = yield* ThreadHandoff.ThreadHandoff;
    const sql = yield* SqlClient.SqlClient;
    const threadPeople = yield* ThreadPeople.ThreadPeople;
    return HttpRouter.add(
      "GET",
      "/ws",
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const url = requestUrl(request);
        if (Option.isNone(url) || !hasCompatibleOrchestrationProtocol(url.value)) {
          return HttpServerResponse.jsonUnsafe(
            {
              code: "orchestration_protocol_incompatible",
              message: `Update this client to one that supports orchestration protocol ${ORCHESTRATION_PROTOCOL_VERSION}.`,
              orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
            },
            { status: 426 },
          );
        }
        const serverAuth = yield* EnvironmentAuth.EnvironmentAuth;
        const sessions = yield* SessionStore.SessionStore;
        const session = yield* serverAuth.authenticateWebSocketUpgrade(request, "rpc").pipe(
          Effect.catchIf(EnvironmentAuth.isServerAuthCredentialError, (error) =>
            failEnvironmentAuthInvalid(
              EnvironmentAuth.serverAuthCredentialReason(error),
              EnvironmentAuth.serverAuthDpopFailureReason(error),
              EnvironmentAuth.serverAuthCredentialFailureReason(error),
            ),
          ),
          Effect.catchIf(EnvironmentAuth.isServerAuthInternalError, (error) =>
            failEnvironmentInternal("internal_error", error),
          ),
        );
        // Desktop bootstrap sessions connect to their own backend, including same-machine WSL.
        if (session.subject === "desktop-bootstrap") {
          delete NodeHttpServerRequest.toIncomingMessage(request).headers[
            "sec-websocket-extensions"
          ];
        }
        const person = yield* threadPeople.personForSession(session);
        const reportProfiles = yield* serverBrowser.profileReporter;
        const ackWindow = parseSocketAckWindow(
          url.value.searchParams.get(SOCKET_ACK_WINDOW_QUERY_PARAM),
        );
        const rpcWebSocketHttpEffect = yield* Effect.gen(function* () {
          const { protocol, httpEffect } = yield* RpcServer.makeProtocolWithHttpEffectWebsocket;
          yield* RpcServer.make(ServerWsRpcGroup, WS_RPC_SERVER_OPTIONS).pipe(
            Effect.provideService(RpcServer.Protocol, withOutputWindow(protocol, { ackWindow })),
            Effect.provide(
              Layer.merge(
                RpcAuthorization.layer(
                  session.scopes,
                  // Anyone but the environment owner reads the threads they see and drives
                  // their own. An unreadable thread counts as neither.
                  person === null
                    ? undefined
                    : {
                        checkAccess: (payload, newThreadId) =>
                          threadPeople
                            .checkAccess(
                              person,
                              ThreadPeople.namedThreadIds(payload),
                              ThreadPeople.namedThreadIds(payload, 0),
                              newThreadId,
                            )
                            .pipe(Effect.orElseSucceed(() => ({ sees: false, owns: false }))),
                      },
                ),
                RpcInstrumentation.makeRpcInstrumentationLayer({
                  userAgent: request.headers["user-agent"],
                  surface: url.value.searchParams.get("clientSurface") ?? undefined,
                }),
              ),
            ),
            Effect.forkScoped,
          );
          return httpEffect;
        }).pipe(
          Effect.provide(
            layerWsRpc(
              session,
              serverBrowser,
              reportProfiles,
              readSettingsClient(url.value),
              isDirectRouteRequest(request)
                ? {
                    maxUploadBytes: PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES,
                    ...(isTailscalePeerRequest(request) ? { tailscalePeer: true as const } : {}),
                  }
                : undefined,
              browserBroker,
              isLoopbackPeerRequest(request),
              verifyBrowser(
                request.headers["x-seszat-browser"],
                url.value.searchParams.getAll("wsTicket"),
              ),
              verifyThreadRead(
                request.headers["x-seszat-thread-read"],
                url.value.searchParams.getAll("wsTicket"),
              ),
              {
                service: previewTunnel,
                servedPort: NodeHttpServerRequest.toIncomingMessage(request).socket.localPort,
              },
            ).pipe(
              Layer.provideMerge(RpcSerialization.layerJson),
              // Handler-context reporters see only request defects, not server-wide defects.
              Layer.provide(DefectReporter.layer),
              Layer.provide(AcpRegistrySessions.layer),
              Layer.provide(Layer.succeed(SqlClient.SqlClient, sql)),
              // Installs outlive the connection that started them and lock across clients.
              Layer.provide(
                Layer.succeed(
                  ProviderMaintenanceRunner.ProviderMaintenanceRunner,
                  providerMaintenanceRunner,
                ),
              ),
              // Share server-lifetime PR caches so WS mutations invalidate every client's HTTP diffs.
              Layer.provide(Layer.succeed(PullRequestService.PullRequestService, pullRequests)),
              Layer.provide(Layer.succeed(PeerConnections.PeerConnections, peers)),
              Layer.provide(Layer.succeed(IssueService.IssueService, issues)),
              Layer.provide(Layer.succeed(ThreadIssueService.ThreadIssueService, threadIssues)),
              Layer.provide(
                Layer.succeed(IssueTrackerConnections.IssueTrackerConnections, issueTrackers),
              ),
              Layer.provide(
                Layer.succeed(
                  PullRequestReviewGuideService.PullRequestReviewGuideService,
                  reviewGuides,
                ),
              ),
              Layer.provide(Layer.succeed(PeerLinks.PeerLinks, peerLinks)),
              Layer.provide(Layer.succeed(PeerLinkRequests.PeerLinkRequests, peerLinkRequests)),
              Layer.provide(Layer.succeed(PeerThreadRelay.PeerThreadRelay, peerThreadRelay)),
              Layer.provide(Layer.succeed(DevLinks.DevLinks, devLinks)),
              Layer.provide(Layer.succeed(PeerClientPairing.PeerClientPairing, peerClientPairing)),
              Layer.provide(Layer.succeed(ThreadHandoff.ThreadHandoff, threadHandoff)),
              Layer.provide(
                SourceControlDiscovery.layer.pipe(
                  Layer.provide(
                    SourceControlProviderRegistry.layer.pipe(
                      Layer.provide(SourceControlBuiltInDrivers.layer),
                      Layer.provideMerge(GitVcsDriver.layer),
                      Layer.provide(
                        VcsDriverRegistry.layer.pipe(Layer.provide(VcsProjectConfig.layer)),
                      ),
                    ),
                  ),
                ),
              ),
            ),
          ),
        );
        const splitFrames = url.value.searchParams.has(SOCKET_FRAME_PARTS_QUERY_PARAM);
        const framedRpcWebSocketHttpEffect = rpcWebSocketHttpEffect.pipe(
          Effect.provideService(
            HttpServerRequest.HttpServerRequest,
            // The RPC server upgrades the request itself, so its socket is
            // wrapped through the request it reads.
            Object.create(request, {
              upgrade: {
                value: Effect.map(request.upgrade, (socket) =>
                  withSocketHeartbeat(splitFrames ? splitLargeSocketFrames(socket) : socket),
                ),
              },
            }),
          ),
        );
        return yield* Effect.acquireUseRelease(
          sessions.markConnected(session.sessionId),
          () =>
            Effect.raceFirst(
              framedRpcWebSocketHttpEffect,
              sessions.awaitInvalidation(session.sessionId, session.proofKeyThumbprint).pipe(
                Effect.as(HttpServerResponse.empty()),
                Effect.catchTags({
                  SessionCredentialVerificationError: (error) =>
                    failEnvironmentInternal("internal_error", error),
                }),
              ),
            ),
          () => sessions.markDisconnected(session.sessionId),
        );
      }).pipe(
        Effect.catchTags({
          EnvironmentAuthInvalidError: HttpServerRespondable.toResponse,
          EnvironmentInternalError: HttpServerRespondable.toResponse,
        }),
      ),
    );
  }),
).pipe(Layer.provide(ServerSecretStore.layer));
