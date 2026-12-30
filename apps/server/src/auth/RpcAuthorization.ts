import {
  CLIENT_GUARDED_RPC_SCOPES,
  type DeviceListInput,
  clientRpcRequiredScopes,
  containsSecretReference,
  authScopeRequiredResponse,
  AssetCreateUrlInput,
  AuthAccessReadScope,
  ServerSettingsPatch,
  ProviderInstanceMutation,
  requiredScopesForServerSettingsPatch,
  requiredScopesForProjectMutation,
  ProjectMutation,
  SecretRequestAnswerInput,
  AuthSettingsWriteScope,
  AuthProvidersManageScope,
  AuthEnvironmentMaintainScope,
  AuthFilesystemReadScope,
  AuthFilesystemWriteScope,
  AuthDiagnosticsReadScope,
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthPreviewOperateScope,
  AuthTerminalOperateScope,
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2Command,
  type ThreadId,
  type OrchestrationV2ThreadLaunchInput,
  AuthTerminalReadScope,
  type AuthEnvironmentScope,
  EnvironmentAuthorizationError,
  RpcScopeAuthorization,
  WS_METHODS,
  WsRpcGroup,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Layer from "effect/Layer";
import type * as RpcGroup from "effect/rpc/RpcGroup";
import { isProviderSignOutPrompt } from "../orchestration-v2/CommandPolicy.ts";

type WsRpcMethod = RpcGroup.Rpcs<typeof WsRpcGroup>["_tag"];

export const RPC_REQUIRED_SCOPES = {
  [WS_METHODS.conversationLocationsRead]: AuthOrchestrationReadScope,
  [WS_METHODS.peopleGet]: AuthOrchestrationReadScope,
  [WS_METHODS.sourceLocationRestoreRead]: AuthFilesystemReadScope,
  [WS_METHODS.sourceLocationRestore]: AuthFilesystemWriteScope,
  [WS_METHODS.conversationLocationsChange]: AuthFilesystemWriteScope,
  [WS_METHODS.conversationLocationsRetry]: AuthFilesystemWriteScope,
  ...CLIENT_GUARDED_RPC_SCOPES,
  [ORCHESTRATION_V2_WS_METHODS.dispatchCommand]: AuthOrchestrationOperateScope,
  [ORCHESTRATION_V2_WS_METHODS.getWorkflowScript]: AuthFilesystemReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getNativeChildWork]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.stopWorkflow]: AuthOrchestrationOperateScope,
  [ORCHESTRATION_V2_WS_METHODS.backgroundCommand]: AuthOrchestrationOperateScope,
  [ORCHESTRATION_V2_WS_METHODS.forceStopThread]: AuthOrchestrationOperateScope,
  [ORCHESTRATION_V2_WS_METHODS.getTurnDiff]: AuthFilesystemReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getFullThreadDiff]: AuthFilesystemReadScope,
  [ORCHESTRATION_V2_WS_METHODS.searchThreads]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getMessageContext]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.searchThread]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.searchThreadStream]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getArchivedShellSnapshot]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getThreadFamily]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getThreadTitles]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getThreadLinkMetadata]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getThreadTurnUsage]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getWorktreeThreadIds]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getThreadProjection]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.getTurnItem]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.registerApplicationAgent]: AuthOrchestrationOperateScope,
  [ORCHESTRATION_V2_WS_METHODS.applicationAgentCommand]: AuthOrchestrationOperateScope,
  [ORCHESTRATION_V2_WS_METHODS.launchThread]: AuthOrchestrationOperateScope,
  [ORCHESTRATION_V2_WS_METHODS.subscribeShell]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.subscribeThread]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.subscribeCommandOutput]: AuthOrchestrationReadScope,
  [ORCHESTRATION_V2_WS_METHODS.subscribePromptSuggestion]: AuthOrchestrationReadScope,
  [WS_METHODS.projectsMutate]: AuthOrchestrationOperateScope,
  [WS_METHODS.serverProbe]: AuthOrchestrationReadScope,
  [WS_METHODS.serverGetConfig]: AuthOrchestrationReadScope,
  [WS_METHODS.serverRefreshProviders]: AuthOrchestrationReadScope,
  [WS_METHODS.serverUpdateProvider]: AuthProvidersManageScope,
  [WS_METHODS.providerAuthStart]: AuthProvidersManageScope,
  [WS_METHODS.providerConsumeResetCredit]: AuthProvidersManageScope,
  [WS_METHODS.providerAuthComplete]: AuthProvidersManageScope,
  [WS_METHODS.providerMcpSignInStart]: AuthProvidersManageScope,
  [WS_METHODS.mcpGatewaySignInStart]: AuthProvidersManageScope,
  [WS_METHODS.mcpGatewaySignInComplete]: AuthProvidersManageScope,
  [WS_METHODS.mcpGatewaySignOut]: AuthProvidersManageScope,
  [WS_METHODS.mcpGatewayServers]: AuthOrchestrationReadScope,
  [WS_METHODS.mcpServerIcons]: AuthOrchestrationReadScope,
  [WS_METHODS.providerMcpSignInComplete]: AuthProvidersManageScope,
  [WS_METHODS.providerMcpStartupMessage]: AuthProvidersManageScope,
  [WS_METHODS.chatGptReconnectProfile]: AuthProvidersManageScope,
  [WS_METHODS.chatGptImportProfile]: AuthProvidersManageScope,
  [WS_METHODS.chatGptHandoffSubscribe]: AuthProvidersManageScope,
  [WS_METHODS.providerAuthRespond]: AuthProvidersManageScope,
  [WS_METHODS.providerAuthCancel]: AuthProvidersManageScope,
  [WS_METHODS.providerAuthRemoveMethod]: AuthProvidersManageScope,
  [WS_METHODS.providerAuthLogout]: AuthProvidersManageScope,
  [WS_METHODS.providerAuthSubscribe]: AuthProvidersManageScope,
  [WS_METHODS.providerInstallStart]: AuthProvidersManageScope,
  [WS_METHODS.providerInstallCancel]: AuthProvidersManageScope,
  [WS_METHODS.serverGetPeerConnections]: AuthOrchestrationReadScope,
  [WS_METHODS.serverAuthorizePeerConnection]: AuthOrchestrationReadScope,
  [WS_METHODS.providerGetThreadLastAccount]: AuthOrchestrationReadScope,
  [WS_METHODS.providerInstallSubscribe]: AuthOrchestrationReadScope,
  [WS_METHODS.providerInstallRemove]: AuthProvidersManageScope,
  [WS_METHODS.serverUpsertKeybinding]: AuthSettingsWriteScope,
  [WS_METHODS.serverRemoveKeybinding]: AuthSettingsWriteScope,
  [WS_METHODS.serverGetStorageCleanupReport]: AuthOrchestrationReadScope,
  [WS_METHODS.serverPreviewStorageCleanup]: AuthOrchestrationReadScope,
  [WS_METHODS.serverGetDatabaseStorage]: AuthOrchestrationReadScope,
  [WS_METHODS.serverGetSettings]: AuthOrchestrationReadScope,
  [WS_METHODS.toolsList]: AuthOrchestrationReadScope,
  // Other agents' configs can name private URLs and commands; only someone who manages agents sees them.
  [WS_METHODS.toolsAgentMcpServers]: AuthProvidersManageScope,
  [WS_METHODS.peerLinksList]: AuthAccessReadScope,
  // Names only, so a client that reads threads can open a linked environment's.
  [WS_METHODS.peerLinksNames]: AuthOrchestrationReadScope,
  // A linked environment's thread is read as this one's own are.
  [WS_METHODS.peerLinksSubscribeThread]: AuthOrchestrationReadScope,
  [WS_METHODS.peerLinksThreadHistoryPage]: AuthOrchestrationReadScope,
  [WS_METHODS.peerLinksThreadItem]: AuthOrchestrationReadScope,
  // Moving a thread drives the linked environment through this one's link.
  [WS_METHODS.threadHandoffOptions]: AuthOrchestrationReadScope,
  [WS_METHODS.threadHandoffStart]: AuthOrchestrationOperateScope,
  [WS_METHODS.threadHandoffCancel]: AuthOrchestrationOperateScope,
  [WS_METHODS.threadHandoffAdopt]: AuthOrchestrationOperateScope,
  [WS_METHODS.serverUpdateSettings]: AuthSettingsWriteScope,
  [WS_METHODS.serverGetModelRouting]: AuthOrchestrationReadScope,
  [WS_METHODS.serverUpdateModelRouting]: AuthOrchestrationOperateScope,
  [WS_METHODS.serverGetModelRoutingState]: AuthOrchestrationReadScope,
  [WS_METHODS.serverPreviewModelRouting]: AuthOrchestrationReadScope,
  [WS_METHODS.serverGetSharedSettings]: AuthOrchestrationReadScope,
  [WS_METHODS.serverUpdateSharedSettings]: AuthOrchestrationOperateScope,
  [WS_METHODS.serverSearchAcpRegistry]: AuthOrchestrationReadScope,
  [WS_METHODS.serverPrepareAcpRegistryAgent]: AuthProvidersManageScope,
  [WS_METHODS.serverUninstallAcpRegistryManagedBinary]: AuthProvidersManageScope,
  [WS_METHODS.serverAcceptAcpRegistryUrlAuth]: AuthProvidersManageScope,
  [WS_METHODS.serverListAcpRegistrySessions]: AuthOrchestrationReadScope,
  [WS_METHODS.serverImportAcpRegistrySession]: AuthOrchestrationOperateScope,
  [WS_METHODS.serverDeleteAcpRegistrySession]: AuthOrchestrationOperateScope,
  [WS_METHODS.serverListAcpRegistryProviders]: AuthOrchestrationReadScope,
  [WS_METHODS.serverGetProviderRuntimeModeLimits]: AuthOrchestrationReadScope,
  [WS_METHODS.serverSetAcpRegistryProvider]: AuthProvidersManageScope,
  [WS_METHODS.serverDisableAcpRegistryProvider]: AuthProvidersManageScope,
  [WS_METHODS.serverLogoutAcpRegistry]: AuthProvidersManageScope,
  [WS_METHODS.serverDiscoverSourceControl]: AuthOrchestrationReadScope,
  [WS_METHODS.serverGetTraceDiagnostics]: AuthDiagnosticsReadScope,
  [WS_METHODS.serverGetProcessDiagnostics]: AuthDiagnosticsReadScope,
  // Thread load balancing reads host load, so it needs thread scope rather than diagnostics scope.
  [WS_METHODS.serverGetHostResources]: AuthOrchestrationReadScope,
  [WS_METHODS.serverGetProcessResourceHistory]: AuthDiagnosticsReadScope,
  [WS_METHODS.serverGetResourceTelemetryHistory]: AuthDiagnosticsReadScope,
  [WS_METHODS.serverRetryResourceTelemetry]: AuthDiagnosticsReadScope,
  [WS_METHODS.serverGetUsageSummary]: AuthDiagnosticsReadScope,
  [WS_METHODS.serverRefreshUsageRates]: AuthDiagnosticsReadScope,
  [WS_METHODS.serverSignalProcess]: AuthEnvironmentMaintainScope,
  [WS_METHODS.serverReportClientActivity]: AuthOrchestrationReadScope,
  [WS_METHODS.scheduledTasksSubscribe]: AuthOrchestrationReadScope,
  [WS_METHODS.homeWidgetsSubscribe]: AuthOrchestrationReadScope,
  [WS_METHODS.workflowsSubscribe]: AuthOrchestrationReadScope,
  [WS_METHODS.workflowsCounts]: AuthOrchestrationReadScope,
  [WS_METHODS.workflowsGet]: AuthOrchestrationReadScope,
  [WS_METHODS.workflowsAbout]: AuthOrchestrationReadScope,
  [WS_METHODS.workflowsGetDefinition]: AuthFilesystemReadScope,
  [WS_METHODS.secretsAnswerRequest]: AuthOrchestrationOperateScope,
  [WS_METHODS.secretsStorePasted]: AuthOrchestrationOperateScope,
  // Delivery logs hold request bodies, so they need the same scope as the URL.
  [WS_METHODS.scheduledTasksListWebhookDeliveries]: AuthOrchestrationOperateScope,
  [WS_METHODS.scheduledTasksGetWebhookDelivery]: AuthOrchestrationOperateScope,
  [WS_METHODS.pullRequestsList]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsListStats]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsFilterOptions]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsSummary]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsRouting]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsRoutingIdentity]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsStack]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsLinkedThreads]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsDetail]: AuthOrchestrationReadScope,
  [WS_METHODS.issuesList]: AuthOrchestrationReadScope,
  [WS_METHODS.issuesSummaries]: AuthOrchestrationReadScope,
  [WS_METHODS.issuesDetail]: AuthOrchestrationReadScope,
  [WS_METHODS.issuesComments]: AuthOrchestrationReadScope,
  [WS_METHODS.issuesTemplates]: AuthOrchestrationReadScope,
  [WS_METHODS.issuesCandidates]: AuthOrchestrationReadScope,
  [WS_METHODS.issuesLinkedThreads]: AuthOrchestrationReadScope,
  [WS_METHODS.issueTrackersList]: AuthOrchestrationReadScope,
  [WS_METHODS.issueTrackersConnect]: AuthSettingsWriteScope,
  [WS_METHODS.issueTrackersBindProject]: AuthSettingsWriteScope,
  [WS_METHODS.pullRequestsPreview]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsChecks]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsActivity]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsArtifacts]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsReviewGuide]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsThreadComments]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsDiffFileContents]: AuthFilesystemReadScope,
  [WS_METHODS.pullRequestsFilesViewed]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsChangeBreakdown]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsBaseState]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsReleaseState]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsInvalidate]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsReportState]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsSubscribeRefreshes]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsSubscribeLinkedThreadRefreshes]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsReviewerCandidates]: AuthOrchestrationReadScope,
  [WS_METHODS.pullRequestsLabelCandidates]: AuthOrchestrationReadScope,
  [WS_METHODS.sourceControlLookupRepository]: AuthOrchestrationReadScope,
  [WS_METHODS.sourceControlPublishHost]: AuthOrchestrationReadScope,
  [WS_METHODS.sourceControlAppAccess]: AuthOrchestrationReadScope,
  [WS_METHODS.sourceControlStarred]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeProjectClones]: AuthOrchestrationReadScope,
  [WS_METHODS.projectsListEntries]: AuthFilesystemReadScope,
  [WS_METHODS.projectsListIgnoredFiles]: AuthFilesystemReadScope,
  [WS_METHODS.projectsReadFile]: AuthFilesystemReadScope,
  [WS_METHODS.projectsSearchContents]: AuthFilesystemReadScope,
  [WS_METHODS.projectsSearchEntries]: AuthFilesystemReadScope,
  [WS_METHODS.projectsWriteFile]: AuthFilesystemWriteScope,
  [WS_METHODS.projectsEnsureScratch]: AuthOrchestrationOperateScope,
  [WS_METHODS.projectsCreateNew]: AuthOrchestrationOperateScope,
  [WS_METHODS.shellOpenInEditor]: AuthOrchestrationOperateScope,
  // Opening a file runs or drives a PTY-hosted editor on the environment.
  [WS_METHODS.editorOpenFile]: AuthTerminalOperateScope,
  [WS_METHODS.filesystemBrowse]: AuthFilesystemReadScope,
  [WS_METHODS.workspaceListFolders]: AuthFilesystemReadScope,
  // The command text comes out of a file in the project folder.
  [WS_METHODS.workspaceLayoutCommands]: AuthFilesystemReadScope,
  [WS_METHODS.workspaceScanFolders]: AuthFilesystemReadScope,
  [WS_METHODS.workspaceTaskFolder]: AuthFilesystemReadScope,
  [WS_METHODS.filesystemGetMetadata]: AuthFilesystemReadScope,
  [WS_METHODS.agentSessionsScan]: AuthOrchestrationReadScope,
  [WS_METHODS.agentSessionsImport]: AuthOrchestrationOperateScope,
  [WS_METHODS.assetsCreateUrl]: AuthOrchestrationReadScope,
  [WS_METHODS.assetsPersistChatAttachments]: AuthOrchestrationOperateScope,
  [WS_METHODS.attachmentsCreateUploadUrl]: AuthOrchestrationOperateScope,
  [WS_METHODS.attachmentsDelete]: AuthOrchestrationOperateScope,
  [WS_METHODS.attachmentsRetryDelivery]: AuthOrchestrationOperateScope,
  [WS_METHODS.mcpAppsCallTool]: AuthOrchestrationOperateScope,
  [WS_METHODS.mcpAppsToolInfo]: AuthOrchestrationReadScope,
  [WS_METHODS.mcpAppsReadResource]: AuthOrchestrationReadScope,
  [WS_METHODS.mcpAppsUpdateModelContext]: AuthOrchestrationOperateScope,
  [WS_METHODS.subscribeVcsStatus]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeVcsBranch]: AuthOrchestrationReadScope,
  [WS_METHODS.vcsRefreshBranch]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeWorktreeSetup]: AuthOrchestrationReadScope,
  [WS_METHODS.worktreeSetupCancel]: AuthOrchestrationOperateScope,
  [WS_METHODS.subscribeResourceTelemetry]: AuthDiagnosticsReadScope,
  [WS_METHODS.vcsRefreshStatus]: AuthOrchestrationReadScope,
  [WS_METHODS.gitResolvePullRequest]: AuthOrchestrationReadScope,
  [WS_METHODS.vcsListRefs]: AuthOrchestrationReadScope,
  [WS_METHODS.reviewGetBranchCommits]: AuthFilesystemReadScope,
  [WS_METHODS.reviewGetDiffPreview]: AuthFilesystemReadScope,
  [WS_METHODS.reviewGetDiffFileContents]: AuthFilesystemReadScope,
  [WS_METHODS.reviewGetConversationChanges]: AuthOrchestrationReadScope,
  [WS_METHODS.reviewGetConversationRangeDiff]: AuthFilesystemReadScope,
  [WS_METHODS.threadReadResource]: AuthOrchestrationReadScope,
  [WS_METHODS.terminalOpen]: AuthTerminalOperateScope,
  [WS_METHODS.terminalAttach]: AuthTerminalOperateScope,
  [WS_METHODS.terminalObserve]: AuthTerminalReadScope,
  [WS_METHODS.terminalWrite]: AuthTerminalOperateScope,
  [WS_METHODS.terminalResize]: AuthTerminalOperateScope,
  [WS_METHODS.terminalClear]: AuthTerminalOperateScope,
  [WS_METHODS.terminalClose]: AuthTerminalOperateScope,
  [WS_METHODS.subscribeTerminalMetadata]: AuthTerminalReadScope,
  [WS_METHODS.previewOpen]: AuthPreviewOperateScope,
  [WS_METHODS.previewResize]: AuthPreviewOperateScope,
  [WS_METHODS.previewAdjust]: AuthPreviewOperateScope,
  [WS_METHODS.previewClose]: AuthPreviewOperateScope,
  [WS_METHODS.previewList]: AuthOrchestrationReadScope,
  [WS_METHODS.previewClearProfile]: AuthPreviewOperateScope,
  [WS_METHODS.previewReportProfiles]: AuthPreviewOperateScope,
  [WS_METHODS.previewReportStatus]: AuthPreviewOperateScope,
  [WS_METHODS.subscribeBrowserTabs]: AuthOrchestrationOperateScope,
  [WS_METHODS.browserTabCheckpoint]: AuthOrchestrationOperateScope,
  [WS_METHODS.subscribeBrowserDevServer]: AuthOrchestrationOperateScope,
  [WS_METHODS.writeBrowserDevServer]: AuthOrchestrationOperateScope,
  [WS_METHODS.closeBrowserDevServer]: AuthOrchestrationOperateScope,
  [WS_METHODS.respondBrowserTab]: AuthOrchestrationOperateScope,
  [WS_METHODS.previewStopLocalServer]: AuthTerminalOperateScope,
  [WS_METHODS.subscribePreviewEvents]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeHtmlPreviewTheme]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeDiscoveredLocalServers]: AuthOrchestrationReadScope,
  [WS_METHODS.deviceConfigure]: AuthSettingsWriteScope,
  [WS_METHODS.deviceTestHost]: AuthSettingsWriteScope,
  [WS_METHODS.deviceEasAccount]: AuthSettingsWriteScope,
  [WS_METHODS.deviceSimlockIdentity]: AuthSettingsWriteScope,
  [WS_METHODS.deviceList]: AuthOrchestrationReadScope,
  [WS_METHODS.deviceOpen]: AuthOrchestrationOperateScope,
  [WS_METHODS.deviceClose]: AuthOrchestrationOperateScope,
  [WS_METHODS.deviceShutdown]: AuthOrchestrationOperateScope,
  [WS_METHODS.deviceDetail]: AuthOrchestrationReadScope,
  [WS_METHODS.deviceAction]: AuthOrchestrationOperateScope,
  [WS_METHODS.subscribeDeviceState]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeServerConfig]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeServerLifecycle]: AuthOrchestrationReadScope,
  [WS_METHODS.subscribeAuthAccess]: AuthAccessReadScope,
} as const satisfies Readonly<Record<WsRpcMethod, AuthEnvironmentScope>>;

export function requiredScopeForRpcMethod(method: string): AuthEnvironmentScope {
  if (!Object.hasOwn(RPC_REQUIRED_SCOPES, method)) {
    throw new Error(`RPC method ${method} has no declared authorization scope.`);
  }
  const requiredScope = RPC_REQUIRED_SCOPES[method as WsRpcMethod];
  if (requiredScope === undefined) {
    throw new Error(`RPC method ${method} has no declared authorization scope.`);
  }
  return requiredScope;
}

export const rpcAuthorizationError = (requiredScope: AuthEnvironmentScope) =>
  new EnvironmentAuthorizationError({
    message: `The authenticated token is missing required scope: ${requiredScope}.`,
    ...authScopeRequiredResponse(requiredScope),
  });

const SettingsUpdate = Schema.Struct({
  patch: ServerSettingsPatch,
  providerInstanceMutation: Schema.optionalKey(ProviderInstanceMutation),
});
// Middleware receives the payload already decoded, so it is checked against the decoded shape.
const decodeSettingsUpdate = Schema.decodeUnknownSync(Schema.toType(SettingsUpdate));

const requiredScopesForSettingsUpdate = (payload: unknown) => {
  const input = decodeSettingsUpdate(payload);
  const scopes = requiredScopesForServerSettingsPatch(input.patch);
  if (input.providerInstanceMutation === undefined) return scopes;
  return Object.values(input.patch).every((value) => value === undefined)
    ? [AuthProvidersManageScope]
    : [...new Set([...scopes, AuthProvidersManageScope])];
};

const decodeProjectMutation = Schema.decodeUnknownSync(ProjectMutation);
const decodeAssetCreateUrlInput = Schema.decodeUnknownSync(AssetCreateUrlInput);
const decodeSecretRequestAnswer = Schema.decodeUnknownSync(SecretRequestAnswerInput);

/**
 * A queued edit that omits `attachments` keeps the queued ones, which a payload cannot show;
 * ThreadMessageIntake.dispatchCommand decides that case.
 */
const sendsProviderSignOutPrompt = (method: string, payload: unknown): boolean => {
  if (method === ORCHESTRATION_V2_WS_METHODS.launchThread) {
    const message = (payload as OrchestrationV2ThreadLaunchInput).initialMessage;
    return message !== undefined && isProviderSignOutPrompt(message);
  }
  if (method !== ORCHESTRATION_V2_WS_METHODS.dispatchCommand) return false;
  const command = payload as OrchestrationV2Command;
  switch (command.type) {
    case "message.dispatch":
      return isProviderSignOutPrompt(command);
    case "queued-run.edit":
      return (
        command.attachments !== undefined &&
        isProviderSignOutPrompt({ text: command.text, attachments: command.attachments })
      );
    case "delegated_task.request":
      return isProviderSignOutPrompt({ text: command.task, attachments: [] });
    default:
      return false;
  }
};

const isPrepareBySourceLocationId = (payload: unknown): boolean => {
  if (typeof payload !== "object" || payload === null || !("change" in payload)) return false;
  const change = (payload as { readonly change: unknown }).change;
  return (
    typeof change === "object" &&
    change !== null &&
    "type" in change &&
    change.type === "prepare" &&
    "sourceLocationId" in change
  );
};

const requiredScopesForRpcCall = (
  method: string,
  payload: unknown,
): ReadonlyArray<AuthEnvironmentScope> => {
  // Re-preparing an expired working location of this conversation (or retrying it) only needs
  // orchestration:operate; ws.ts enforces filesystem:write for every other target.
  if (method === WS_METHODS.conversationLocationsChange && isPrepareBySourceLocationId(payload)) {
    return [AuthOrchestrationOperateScope];
  }
  if (method === WS_METHODS.conversationLocationsRetry) {
    return [AuthOrchestrationOperateScope];
  }
  if (
    method === ORCHESTRATION_V2_WS_METHODS.registerApplicationAgent ||
    method === ORCHESTRATION_V2_WS_METHODS.applicationAgentCommand
  ) {
    return [AuthOrchestrationReadScope, AuthOrchestrationOperateScope];
  }
  if (method === WS_METHODS.serverRetryResourceTelemetry) {
    return [AuthEnvironmentMaintainScope, AuthDiagnosticsReadScope];
  }
  if (method === WS_METHODS.assetsCreateUrl) {
    const { resource } = decodeAssetCreateUrlInput(payload);
    return [
      resource._tag === "workspace-file" ||
      resource._tag === "media-file" ||
      resource._tag === "draft-workspace-file" ||
      (resource._tag === "native-app-icon" && resource.app._tag === "app-path")
        ? AuthFilesystemReadScope
        : AuthOrchestrationReadScope,
    ];
  }
  if (method === WS_METHODS.serverUpdateSettings) return requiredScopesForSettingsUpdate(payload);
  // These send the credential they are given to a URL the caller names, as a saved setting would.
  if (
    (method === WS_METHODS.deviceSimlockIdentity ||
      method === WS_METHODS.deviceEasAccount ||
      method === WS_METHODS.serverListTextGeneratorModels) &&
    containsSecretReference(payload)
  ) {
    return [AuthSettingsWriteScope, AuthProvidersManageScope];
  }
  // A reference answer has the server read a secret the caller names, as a saved reference does.
  // Typed values can use any field names, so the answer's type decides, not its shape.
  if (
    method === WS_METHODS.secretsAnswerRequest &&
    decodeSecretRequestAnswer(payload).answer.type === "reference"
  ) {
    return [AuthOrchestrationOperateScope, AuthProvidersManageScope];
  }
  if (method === WS_METHODS.projectsMutate) {
    return requiredScopesForProjectMutation(decodeProjectMutation(payload));
  }
  const guarded = clientRpcRequiredScopes(method, payload);
  const scopes = guarded.length > 0 ? guarded : [requiredScopeForRpcMethod(method)];
  return sendsProviderSignOutPrompt(method, payload)
    ? [...scopes, AuthProvidersManageScope]
    : scopes;
};

/**
 * What the app does for an admitted person other than the environment owner. Every other method
 * works as the server's own user, on its files, forge account, devices, linked machines or
 * settings, so it is refused for them whatever scopes their session holds.
 */
const PERSON_READS: ReadonlySet<string> = new Set([
  WS_METHODS.serverProbe,
  WS_METHODS.serverGetConfig,
  WS_METHODS.subscribeServerConfig,
  WS_METHODS.subscribeServerLifecycle,
  WS_METHODS.serverGetSettings,
  WS_METHODS.serverGetSharedSettings,
  WS_METHODS.serverReportClientActivity,
  WS_METHODS.serverGetProviderRuntimeModeLimits,
  WS_METHODS.serverGetModelRouting,
  WS_METHODS.serverGetModelRoutingState,
  WS_METHODS.serverPreviewModelRouting,
  WS_METHODS.serverGetHostResources,
  WS_METHODS.peopleGet,
  WS_METHODS.providerGetThreadLastAccount,
  WS_METHODS.projectsEnsureScratch,
  WS_METHODS.assetsCreateUrl,
  WS_METHODS.assetsPersistChatAttachments,
  WS_METHODS.attachmentsCreateUploadUrl,
  ORCHESTRATION_V2_WS_METHODS.subscribeShell,
  ORCHESTRATION_V2_WS_METHODS.subscribeThread,
  ORCHESTRATION_V2_WS_METHODS.subscribeCommandOutput,
  ORCHESTRATION_V2_WS_METHODS.subscribePromptSuggestion,
  ORCHESTRATION_V2_WS_METHODS.getThreadProjection,
  ORCHESTRATION_V2_WS_METHODS.getThreadFamily,
  ORCHESTRATION_V2_WS_METHODS.getThreadTitles,
  ORCHESTRATION_V2_WS_METHODS.getThreadLinkMetadata,
  ORCHESTRATION_V2_WS_METHODS.getThreadTurnUsage,
  ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads,
  ORCHESTRATION_V2_WS_METHODS.getArchivedShellSnapshot,
  ORCHESTRATION_V2_WS_METHODS.getTurnItem,
  ORCHESTRATION_V2_WS_METHODS.getNativeChildWork,
  ORCHESTRATION_V2_WS_METHODS.searchThreads,
  ORCHESTRATION_V2_WS_METHODS.getMessageContext,
  ORCHESTRATION_V2_WS_METHODS.searchThread,
  ORCHESTRATION_V2_WS_METHODS.searchThreadStream,
]);

/** These drive a thread, so the thread must be theirs: a shared one runs as its owner. */
const PERSON_ACTS: ReadonlySet<string> = new Set([
  WS_METHODS.subscribeBrowserDevServer,
  WS_METHODS.writeBrowserDevServer,
  WS_METHODS.closeBrowserDevServer,
  WS_METHODS.threadReadResource,
  WS_METHODS.guidanceGet,
  WS_METHODS.guidanceEdit,
  ORCHESTRATION_V2_WS_METHODS.registerApplicationAgent,
  ORCHESTRATION_V2_WS_METHODS.applicationAgentCommand,
  ORCHESTRATION_V2_WS_METHODS.dispatchCommand,
  ORCHESTRATION_V2_WS_METHODS.launchThread,
  ORCHESTRATION_V2_WS_METHODS.backgroundCommand,
  ORCHESTRATION_V2_WS_METHODS.forceStopThread,
  WS_METHODS.conversationLocationsRead,
  WS_METHODS.attachmentsDelete,
  WS_METHODS.attachmentsRetryDelivery,
  WS_METHODS.secretsAnswerRequest,
]);

/** Their own view of a thread they see: read state, pins, order and snooze. */
const PERSON_VIEW_COMMANDS: ReadonlySet<OrchestrationV2Command["type"]> = new Set([
  "thread.visit",
  "thread.mark-unread",
  "thread.pin",
  "thread.unpin",
  "thread.pin.reorder",
  "thread.active.reorder",
  "thread.snooze",
  "thread.unsnooze",
]);

/** The commands that stay inside a conversation: none creates, moves or prepares a working folder. */
const PERSON_THREAD_COMMANDS: ReadonlySet<OrchestrationV2Command["type"]> = new Set([
  "message.dispatch",
  "thread.message.react",
  "run.interrupt",
  "thread.stop",
  "subagent.stop",
  "queue.resume",
  "queued-run.cancel",
  "queued-run.edit",
  "queued-run.start",
  "queued-message.promote-to-steer",
  "runtime-request.respond",
  "thread.user-input.dismiss",
  "provider-session.detach",
  "thread.model-selection.set",
  "thread.runtime-mode.set",
  "thread.interaction-mode.set",
  "thread.tool-overrides.set",
  "thread.metadata.update",
  "thread.settle",
  "thread.unsettle",
  "thread.auto-settle.set",
  "thread.archive",
  "thread.unarchive",
  "thread.delete",
  "thread.share",
  "thread.unshare",
  "thread.fork",
]);

// Renaming only: the same command also retargets a thread's working folder.
const PERSON_METADATA_FIELDS: ReadonlySet<string> = new Set([
  "type",
  "commandId",
  "threadId",
  "personSubject",
  "title",
  "regenerateTitle",
]);

// Files a conversation holds itself, not ones read from a folder as the server's user.
const PERSON_ASSETS: ReadonlySet<string> = new Set([
  "attachment",
  "tool-output-image",
  "environment-theme-background",
]);

/**
 * Whether a person's request needs them to see the threads it names or to own the ones it acts
 * on; undefined when it is the environment owner's alone. A new thread of theirs starts in
 * Scratch, and the launch handler checks that the project is Scratch.
 */
const personAccess = (method: string, payload: unknown): "sees" | "owns" | undefined => {
  if (PERSON_READS.has(method)) {
    return method !== WS_METHODS.assetsCreateUrl ||
      PERSON_ASSETS.has(decodeAssetCreateUrlInput(payload).resource._tag)
      ? "sees"
      : undefined;
  }
  if (method === WS_METHODS.subscribeBrowserTabs || method === WS_METHODS.respondBrowserTab) {
    return typeof payload === "object" && payload !== null && "scope" in payload
      ? "owns"
      : undefined;
  }
  if (!PERSON_ACTS.has(method)) return undefined;
  if (method === ORCHESTRATION_V2_WS_METHODS.launchThread) {
    const launch = payload as OrchestrationV2ThreadLaunchInput;
    return launch.workspaceStrategy.type === "root" && launch.attachWorkspace !== true
      ? "owns"
      : undefined;
  }
  if (method !== ORCHESTRATION_V2_WS_METHODS.dispatchCommand) return "owns";
  const command = payload as OrchestrationV2Command;
  if (command.type === "thread.create") {
    return command.projectId === null &&
      command.workspaceRoot === null &&
      command.worktreePath === null &&
      command.branch === null &&
      command.importedNativeThread === undefined
      ? "owns"
      : undefined;
  }
  if (PERSON_VIEW_COMMANDS.has(command.type)) return "sees";
  if (!PERSON_THREAD_COMMANDS.has(command.type)) return undefined;
  return command.type !== "thread.metadata.update" ||
    Object.entries(command).every(
      ([field, value]) => value === undefined || PERSON_METADATA_FIELDS.has(field),
    )
    ? "owns"
    : undefined;
};

const ownerOnlyError = () =>
  new EnvironmentAuthorizationError({
    message: "This belongs to the environment's owner.",
    ...authScopeRequiredResponse(AuthEnvironmentMaintainScope),
  });

const threadOwnerOnlyError = () =>
  new EnvironmentAuthorizationError({
    message: "Only the thread's owner can do this.",
    ...authScopeRequiredResponse(AuthOrchestrationOperateScope),
  });

/** How an admitted person other than the environment owner reaches threads. */
export interface PersonThreads {
  readonly checkAccess: (
    payload: unknown,
    newThreadId?: ThreadId,
  ) => Effect.Effect<{ readonly sees: boolean; readonly owns: boolean }>;
}

/** A request that names a thread its caller does not see: someone else's, not shared with them. */
const threadHiddenError = () =>
  new EnvironmentAuthorizationError({
    message: "Thread not found.",
    ...authScopeRequiredResponse(AuthOrchestrationReadScope),
  });

/**
 * `person` is passed for an admitted person other than the environment owner and limits them to
 * what `personAccess` allows.
 */
export const layer = (scopes: ReadonlyArray<AuthEnvironmentScope>, person?: PersonThreads) =>
  Layer.succeed(RpcScopeAuthorization)((effect, { rpc, payload }) => {
    const requiredScopes = requiredScopesForRpcCall(rpc._tag, payload);
    const requiredScope = requiredScopes.find((scope) => !scopes.includes(scope));
    if (requiredScope !== undefined) return Effect.fail(rpcAuthorizationError(requiredScope));
    if (person === undefined) return effect;
    const access = personAccess(rpc._tag, payload);
    if (access === undefined) return Effect.fail(ownerOnlyError());
    return Effect.gen(function* () {
      let newThreadId: ThreadId | undefined;
      if (rpc._tag === ORCHESTRATION_V2_WS_METHODS.launchThread) {
        const launch = payload as OrchestrationV2ThreadLaunchInput;
        if (!launch.reuseExistingThread) newThreadId = launch.threadId;
      } else if (rpc._tag === ORCHESTRATION_V2_WS_METHODS.dispatchCommand) {
        const command = payload as OrchestrationV2Command;
        if (command.type === "thread.create") newThreadId = command.threadId;
        if (command.type === "thread.fork" && command.sourceThreadId !== command.targetThreadId) {
          newThreadId = command.targetThreadId;
        }
      }
      const target =
        (rpc._tag === WS_METHODS.subscribeBrowserTabs ||
          rpc._tag === WS_METHODS.respondBrowserTab) &&
        typeof payload === "object" &&
        payload !== null &&
        "scope" in payload
          ? payload.scope
          : payload;
      const { sees, owns } = yield* person.checkAccess(target, newThreadId);
      if (!sees) return yield* threadHiddenError();
      if (access === "owns" && !owns) return yield* threadOwnerOnlyError();
      return yield* effect;
    });
  });

/** Retrying can install or restart tools even though ordinary listing is readable. */
export const requiredScopeForDeviceList = (input: DeviceListInput): AuthEnvironmentScope =>
  input.retryHostId || input.updateTool
    ? AuthOrchestrationOperateScope
    : AuthOrchestrationReadScope;
