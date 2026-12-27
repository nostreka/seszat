import {
  PREVIEW_AUTOMATION_SERVER_OPERATIONS,
  PREVIEW_AUTOMATION_V1_OPERATIONS,
  PreviewAutomationClientDisconnectedError,
  PreviewAutomationControlInterruptedError,
  PreviewAutomationControlReason,
  PreviewAutomationExecutionError,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID,
  PreviewAutomationInvalidSelectorError,
  PreviewAutomationMalformedResponseError,
  PreviewAutomationNoAvailableHostError,
  PreviewAutomationRemoteUnavailableError,
  PreviewAutomationRecordingTransferError,
  PreviewAutomationRecordingDesktopUpdateRequiredError,
  PreviewAutomationRecordingTooLargeError,
  PreviewAutomationRecordingDeadlineExpiredError,
  PreviewAutomationRequestQueueClosedError,
  PreviewAutomationResultTooLargeError,
  PreviewAutomationTabNotFoundError,
  PreviewAutomationTargetNotEditableError,
  PreviewAutomationTimeoutError,
  PreviewAutomationTimeoutDetail,
  PreviewAutomationUnsupportedClientError,
  PreviewTabId,
  type PreviewAutomationError,
  type PreviewAutomationOperation,
  type PreviewAutomationHost,
  type PreviewAutomationHostFocus,
  type PreviewAutomationRequest,
  type PreviewAutomationResponse,
  type PreviewAutomationStreamEvent,
  type RunId,
  type ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import type * as Cause from "effect/Cause";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SynchronizedRef from "effect/SynchronizedRef";

import * as McpInvocationContext from "./McpInvocationContext.ts";
import { browserDownloads } from "../preview/BrowserDownloads.ts";
import { sharedServerBrowserAgentId } from "../preview/SharedThreadScope.ts";

const HOST_RESPONSE_GRACE_MS = 1_000;
const STATUS_MERGE_TIMEOUT_MS = 1_500;
const MAX_STALE_ROUTES = 512;
/** Host Chromium beside a paired Browser. It takes only loopback servers, never a default route. */
export const HOST_CHROMIUM_CLIENT_ID = "host-chromium";

export interface PreviewAutomationInvokeInput {
  readonly scope: McpInvocationContext.McpThreadInvocationScope;
  /** Verified canonical root thread for server-owned shared tabs; defaults to caller thread. */
  readonly sharedThreadId?: PreviewAutomationRequest["threadId"];
  readonly operation: PreviewAutomationOperation;
  readonly input: unknown;
  /**
   * Set when opening a loopback server on a host paired with Browser: the input for a tab on the
   * host, where `input` may ask for a desktop tab. Host Chromium opens it if no desktop is connected.
   */
  readonly loopbackInput?: unknown;
  /** The input went to Host Chromium as `loopbackInput`. */
  readonly onLoopback?: () => void;
  /**
   * Set when opening an HTTP dev server on a host paired with Browser: sent to Remote Firefox
   * when no authorized desktop is available and the paired Browser advertises `devServers: true`.
   */
  readonly remoteDevServer?: { readonly input: unknown; readonly onSelected?: () => void };
  /**
   * The input for a desktop with a standing choice, set while the agent leaves the browser to
   * Seszat. A website stays in remote Firefox where the host has one.
   */
  readonly desktop?: { readonly input: unknown; readonly website: boolean };
  /** The input went to that desktop as `desktop.input`. */
  readonly onDesktop?: () => void;
  readonly pageGuard?: PreviewAutomationRequest["pageGuard"];
  readonly tabId?: PreviewTabId;
  readonly timeoutMs?: number;
  /** Background metadata reads must not change the agent's current tab. */
  readonly updateCurrentTab?: boolean;
  readonly onTargetTab?: (tabId: PreviewTabId | undefined) => void;
}

export interface PreviewAutomationConnectOptions {
  /** Keep Browser authority on the authenticated caller, never the display group. */
  readonly personalBrowser?: boolean;
  readonly preferred?: boolean;
  /** The owner chose this Firefox for public pages. Development ports require a separate capability. */
  readonly remoteFirefox?: boolean;
  /** Whether this remote Firefox host currently advertises dev-server tunnel support. */
  readonly devServers?: () => boolean;
  /** Probes this remote Firefox host when disconnected to learn whether it advertises `devServers: true`. */
  readonly probeDevServers?: (
    scope: McpInvocationContext.McpThreadInvocationScope,
  ) => Effect.Effect<boolean>;
  /** The person lets agents open tabs in this desktop. The latest claim gets a thread's new tabs. */
  readonly standing?: { readonly claimedAt: number };
  /** The host refuses input it cannot honor, and its messages tell the agent why. */
  readonly explainsRefusals?: boolean;
  readonly threadId?: PreviewAutomationRequest["threadId"];
  readonly runId?: RunId;
  readonly isScopeActive?: () => Effect.Effect<boolean>;
  readonly authorize?: (
    scope: McpInvocationContext.McpThreadInvocationScope,
  ) => Effect.Effect<boolean>;
}

export class PreviewAutomationBroker extends Context.Service<
  PreviewAutomationBroker,
  {
    readonly isBrowserRequestCurrent: (id: string) => Effect.Effect<boolean>;
    readonly usesBrowserService: Effect.Effect<boolean>;
    /** Files that agents downloaded in desktop tabs, kept on this host by thread. */
    readonly downloads: Effect.Effect<Effect.Success<typeof browserDownloads>>;
    readonly connect: (
      host: PreviewAutomationHost,
      options?: PreviewAutomationConnectOptions,
    ) => Effect.Effect<Stream.Stream<PreviewAutomationStreamEvent>>;
    readonly checkpoint: (
      clientId: string,
      connectionId: string,
      change?: { threadId: ThreadId; runId: RunId },
    ) => Effect.Effect<number | undefined>;
    readonly focusHost: (host: PreviewAutomationHostFocus) => Effect.Effect<void>;
    readonly takeTabChange: (
      scope: McpInvocationContext.McpThreadInvocationScope,
    ) => Effect.Effect<boolean>;
    readonly respond: (
      response: PreviewAutomationResponse,
    ) => Effect.Effect<boolean, PreviewAutomationError>;
    readonly invoke: <A = unknown>(
      request: PreviewAutomationInvokeInput,
    ) => Effect.Effect<A, PreviewAutomationError>;
  }
>()("@seszat/server/mcp/PreviewAutomationBroker") {}

interface ClientConnection {
  readonly personalBrowser: boolean;
  readonly remoteFirefox: boolean;
  readonly devServers: PreviewAutomationConnectOptions["devServers"];
  readonly probeDevServers: PreviewAutomationConnectOptions["probeDevServers"];
  readonly standing: boolean;
  readonly explainsRefusals: boolean;
  readonly tabChanges: ReadonlyMap<ThreadId, RunId>;
  readonly threadId: PreviewAutomationConnectOptions["threadId"];
  readonly isScopeActive: PreviewAutomationConnectOptions["isScopeActive"];
  readonly authorize: PreviewAutomationConnectOptions["authorize"];
  readonly clientId: string;
  readonly connectionId: string;
  readonly environmentId: PreviewAutomationHost["environmentId"];
  readonly supportedOperations: ReadonlySet<PreviewAutomationOperation>;
  readonly focused: boolean;
  readonly preferred: boolean;
  readonly liveTabs: NonNullable<PreviewAutomationHostFocus["liveTabs"]>;
  readonly focusOrder: number;
  readonly queue: Queue.Queue<PreviewAutomationStreamEvent, Cause.Done>;
}

interface ThreadHostEntry {
  readonly clientId: string;
  readonly isScopeActive: PreviewAutomationConnectOptions["isScopeActive"];
}

/** Per-tab route pinned to the connection that owns it; stale desktop routes fail closed. */
interface TabRoute {
  readonly clientId: string;
  readonly connectionId: string;
  readonly queue: ClientConnection["queue"];
}

interface PendingRequest {
  readonly scope: McpInvocationContext.McpThreadInvocationScope;
  readonly queue: ClientConnection["queue"];
  readonly deferred: Deferred.Deferred<unknown, PreviewAutomationError>;
  readonly context: PreviewAutomationRequestErrorContext;
}

/** A lease belongs to this exact connectionId/queue; replacing the host invalidates it. */
interface HostAssignment extends TabRoute {
  readonly executorId?: string | undefined;
  readonly tabId?: PreviewTabId;
  readonly tabSequence?: number;
}

interface PreviewAutomationRequestErrorContext {
  readonly operation: PreviewAutomationOperation;
  readonly environmentId: McpInvocationContext.McpInvocationScope["environmentId"];
  readonly threadId: McpInvocationContext.McpThreadCaller["threadId"];
  readonly providerSessionId: string;
  readonly providerInstanceId: McpInvocationContext.McpThreadCaller["providerInstanceId"];
  readonly clientId: string;
  readonly connectionId: ClientConnection["connectionId"];
  readonly requestId: string;
  readonly tabId?: PreviewTabId;
  readonly timeoutMs: number;
  readonly selectorKind?: "locator" | "selector";
  readonly selectorLength?: number;
}

interface BrokerState {
  readonly clients: ReadonlyMap<string, ClientConnection>;
  // An explicit choice belongs to the thread even before its first tool call.
  readonly threadHosts: ReadonlyMap<string, ThreadHostEntry>;
  // The desktop where the person last used a thread gets its new tabs, also after it was away.
  readonly claims: ReadonlyMap<string, { readonly clientId: string; readonly claimedAt: number }>;
  // The last claim that each desktop sent, as it sent it. A reconnect repeats it.
  readonly reportedClaims: ReadonlyMap<string, number>;
  // Server tabs key by canonical root thread; desktop tabs key by exact caller thread.
  readonly tabRoutes: ReadonlyMap<string, TabRoute>;
  readonly assignments: ReadonlyMap<string, HostAssignment>;
  readonly pending: ReadonlyMap<string, PendingRequest>;
  readonly requestSequence: number;
  readonly focusSequence: number;
}

const isServerClient = (clientId: string): boolean =>
  clientId === SERVER_BROWSER_AUTOMATION_CLIENT_ID || clientId === HOST_CHROMIUM_CLIENT_ID;

const removeConnectionFromState = (
  current: BrokerState,
  clientId: string,
  queue: ClientConnection["queue"],
): { readonly state: BrokerState; readonly disconnected: ReadonlyArray<PendingRequest> } => {
  const clients = new Map(current.clients);
  const tabRoutes = new Map(current.tabRoutes);
  const assignments = new Map(current.assignments);
  const pending = new Map(current.pending);
  const disconnected: PendingRequest[] = [];
  if (current.clients.get(clientId)?.queue === queue) clients.delete(clientId);
  if (isServerClient(clientId)) {
    for (const [routeKey, route] of tabRoutes) {
      if (route.queue === queue) tabRoutes.delete(routeKey);
    }
    for (const [assignmentKey, assignment] of assignments) {
      if (assignment.queue === queue) assignments.delete(assignmentKey);
    }
  } else {
    // Keep disconnected desktop routes and assignments (bounded) so neither explicit tabId
    // nor implicit mutations can silently fall back onto a server tab after disconnect/expiry.
    pruneStaleDesktopRoutes(clients, tabRoutes);
    pruneStaleDesktopRoutes(clients, assignments);
  }
  for (const [requestId, entry] of pending) {
    if (entry.queue !== queue) continue;
    pending.delete(requestId);
    disconnected.push(entry);
  }
  return {
    state: { ...current, clients, tabRoutes, assignments, pending },
    disconnected,
  };
};

const pruneStaleDesktopRoutes = (
  clients: ReadonlyMap<string, ClientConnection>,
  routes: Map<string, TabRoute>,
) => {
  const stale: string[] = [];
  for (const [key, route] of routes) {
    if (isServerClient(route.clientId)) continue;
    const live = clients.get(route.clientId);
    if (live?.queue !== route.queue || live.connectionId !== route.connectionId) stale.push(key);
  }
  for (const key of stale.slice(0, -MAX_STALE_ROUTES)) routes.delete(key);
};

const selectorDiagnosticsFromInput = (
  input: unknown,
): Pick<PreviewAutomationRequestErrorContext, "selectorKind" | "selectorLength"> => {
  if (typeof input !== "object" || input === null) return {};
  if ("locator" in input && typeof input.locator === "string") {
    return { selectorKind: "locator", selectorLength: input.locator.length };
  }
  if ("selector" in input && typeof input.selector === "string") {
    return { selectorKind: "selector", selectorLength: input.selector.length };
  }
  return {};
};

const threadKey = (environmentId: string, threadId: string) =>
  JSON.stringify([environmentId, threadId]);

const tabRouteKey = (environmentId: string, threadId: string, tabId: string) =>
  JSON.stringify([environmentId, threadId, tabId]);

const isDesktopOpen = (input: unknown): boolean =>
  typeof input === "object" &&
  input !== null &&
  "profileId" in input &&
  (input.profileId === "shared" || input.profileId === "agent");

const isSharedOpen = (input: unknown): boolean =>
  isDesktopOpen(input) && (input as { profileId: string }).profileId === "shared";

const isReuseDisabled = (input: unknown): boolean =>
  typeof input === "object" &&
  input !== null &&
  "reuseExistingTab" in input &&
  input.reuseExistingTab === false;

/** Codex/OpenCode share sessions across threads; include thread id to isolate tabs and ownership. */
export const hostAssignmentKey = (scope: McpInvocationContext.McpThreadInvocationScope): string =>
  `${scope.environmentId}\u0000${scope.thread.providerSessionId}\u0000${scope.thread.threadId}`;

const isPreviewTabId = Schema.is(PreviewTabId);
const decodeControlReason = Schema.decodeUnknownOption(PreviewAutomationControlReason);

const readResultTabId = (result: unknown): PreviewTabId | null | undefined => {
  if (typeof result !== "object" || result === null || !("tabId" in result)) return undefined;
  const tabId = result.tabId;
  return tabId === null || isPreviewTabId(tabId) ? tabId : undefined;
};

const readResultTabIds = (result: unknown): ReadonlyArray<PreviewTabId> => {
  if (typeof result !== "object" || result === null) return [];
  const found = new Set<PreviewTabId>();
  const primary = readResultTabId(result);
  if (primary !== undefined && primary !== null) found.add(primary);
  if ("tabs" in result && Array.isArray(result.tabs)) {
    for (const entry of result.tabs) {
      if (
        typeof entry === "object" &&
        entry !== null &&
        "tabId" in entry &&
        isPreviewTabId(entry.tabId)
      ) {
        found.add(entry.tabId);
      }
    }
  }
  return [...found];
};

type StatusRecord = Record<string, unknown> & {
  readonly available: boolean;
  readonly tabId: PreviewTabId | null;
  readonly tabs?: ReadonlyArray<Record<string, unknown>>;
};

const isStatusRecord = (value: unknown): value is StatusRecord =>
  typeof value === "object" &&
  value !== null &&
  "available" in value &&
  typeof value.available === "boolean" &&
  "tabId" in value &&
  (value.tabId === null || isPreviewTabId(value.tabId));

const statusTabEntries = (status: StatusRecord): ReadonlyArray<Record<string, unknown>> => {
  if (Array.isArray(status.tabs)) {
    return status.tabs.filter(
      (entry): entry is Record<string, unknown> =>
        typeof entry === "object" &&
        entry !== null &&
        "tabId" in entry &&
        isPreviewTabId(entry.tabId),
    );
  }
  if (status.tabId !== null) {
    return [
      {
        tabId: status.tabId,
        url: "url" in status && typeof status.url === "string" ? status.url : null,
        ...("visible" in status && typeof status.visible === "boolean"
          ? { visible: status.visible }
          : {}),
      },
    ];
  }
  return [];
};

const mergeStatusResults = (primary: StatusRecord, secondary: StatusRecord): StatusRecord => {
  const mergedTabs: Array<Record<string, unknown>> = [];
  const seen = new Set<string>();
  for (const entry of [...statusTabEntries(primary), ...statusTabEntries(secondary)]) {
    const id = entry.tabId as string;
    if (seen.has(id)) continue;
    seen.add(id);
    mergedTabs.push(entry);
  }
  if (primary.tabId === null && secondary.tabId !== null) {
    return {
      ...secondary,
      ...(primary.profiles !== undefined && secondary.profiles === undefined
        ? { profiles: primary.profiles }
        : {}),
      ...(primary.defaultProfileId !== undefined && secondary.defaultProfileId === undefined
        ? { defaultProfileId: primary.defaultProfileId }
        : {}),
      tabs: mergedTabs,
    };
  }
  return {
    ...primary,
    tabs: mergedTabs,
  };
};

const DESKTOP_NAME = "Nostreka on the user's computer";
const UNDECIDED_NAME = "The user must first choose Open new tabs here in one Nostreka";
const CHROMIUM_NAME = "Host Chromium";
const FIREFOX_NAME = "Remote Firefox";

/** Say where a page runs and what that browser lacks, whichever host answered. */
const describeStatus = (host: ClientConnection, status: StatusRecord): StatusRecord => {
  const browser =
    status.browser ??
    (host.remoteFirefox ? FIREFOX_NAME : isServerClient(host.clientId) ? undefined : DESKTOP_NAME);
  const unsupported = PREVIEW_AUTOMATION_SERVER_OPERATIONS.filter(
    (operation) => !host.supportedOperations.has(operation),
  );
  return {
    ...status,
    ...(browser !== undefined && status.tabId !== null ? { browser } : {}),
    ...(unsupported.length > 0 && status.tabId !== null ? { unsupported } : {}),
    ...(status.tabs && browser !== undefined
      ? { tabs: status.tabs.map((tab) => ({ browser, ...tab })) }
      : {}),
  };
};

const supportsOperation = (
  connection: ClientConnection,
  operation: PreviewAutomationOperation,
): boolean => connection.supportedOperations.has(operation);

type RemoteDetailKind = "null" | "array" | "object" | "string" | "number" | "boolean";

function remoteDetailKind(detail: unknown): RemoteDetailKind {
  if (detail === null) return "null";
  if (Array.isArray(detail)) return "array";
  switch (typeof detail) {
    case "string":
      return "string";
    case "number":
      return "number";
    case "boolean":
      return "boolean";
    default:
      return "object";
  }
}

const readRemoteTimeoutMs = (detail: unknown): number | undefined => {
  if (typeof detail !== "object" || detail === null || !("timeoutMs" in detail)) return undefined;
  const timeoutMs = detail.timeoutMs;
  return typeof timeoutMs === "number" && Number.isInteger(timeoutMs) && timeoutMs > 0
    ? timeoutMs
    : undefined;
};

const readRemoteReason = (detail: unknown): string | undefined =>
  typeof detail === "object" &&
  detail !== null &&
  "reason" in detail &&
  typeof detail.reason === "string"
    ? detail.reason
    : undefined;

const MAX_REASON_CHARS = 500;

const truncateReason = (reason: string): string => {
  const last = reason.charCodeAt(MAX_REASON_CHARS - 1);
  const next = reason.charCodeAt(MAX_REASON_CHARS);
  const splitsPair = last >= 0xd800 && last <= 0xdbff && next >= 0xdc00 && next <= 0xdfff;
  return reason.slice(0, splitsPair ? MAX_REASON_CHARS - 1 : MAX_REASON_CHARS);
};
const decodeTimeoutDetail = Schema.decodeUnknownOption(PreviewAutomationTimeoutDetail);

const classifyResponseError = (
  context: PreviewAutomationRequestErrorContext,
  error: NonNullable<PreviewAutomationResponse["error"]>,
  explained: boolean,
): PreviewAutomationError => {
  const remoteDiagnostics = {
    remoteTag: error._tag,
    remoteMessageLength: error.message.length,
    ...(error.detail === undefined ? {} : { remoteDetailKind: remoteDetailKind(error.detail) }),
    cause: error,
  };
  switch (error._tag) {
    case "PreviewAutomationRecordingDesktopUpdateRequiredError":
      return new PreviewAutomationRecordingDesktopUpdateRequiredError({
        threadId: context.threadId,
        cause: error,
      });
    case "PreviewAutomationRecordingTooLargeError":
      return new PreviewAutomationRecordingTooLargeError({
        threadId: context.threadId,
        cause: error,
      });
    case "PreviewAutomationRecordingDeadlineExpiredError":
      return new PreviewAutomationRecordingDeadlineExpiredError({
        threadId: context.threadId,
        cause: error,
      });
    case "PreviewAutomationRecordingTransferError":
      return new PreviewAutomationRecordingTransferError({
        threadId: context.threadId,
        cause: error,
      });
    case "PreviewAutomationNoAvailableHostError":
      return new PreviewAutomationNoAvailableHostError({
        ...context,
        ...remoteDiagnostics,
      });
    case "PreviewAutomationUnsupportedClientError":
      return new PreviewAutomationUnsupportedClientError({
        ...context,
        ...remoteDiagnostics,
        ...(explained ? { reason: truncateReason(error.message) } : {}),
      });
    case "PreviewAutomationTabNotFoundError":
      return new PreviewAutomationTabNotFoundError({
        ...context,
        ...remoteDiagnostics,
      });
    case "PreviewAutomationTimeoutError": {
      const remoteTimeoutMs = readRemoteTimeoutMs(error.detail);
      const detail = decodeTimeoutDetail(error.detail);
      const remoteReason = readRemoteReason(error.detail);
      return new PreviewAutomationTimeoutError({
        ...context,
        ...remoteDiagnostics,
        ...(explained && remoteReason !== undefined
          ? { reason: truncateReason(remoteReason) }
          : {}),
        ...(remoteTimeoutMs === undefined
          ? {}
          : { timeoutMs: Math.min(context.timeoutMs, remoteTimeoutMs) }),
        ...(Option.isSome(detail) ? { pendingStages: detail.value.pendingStages } : {}),
      });
    }
    case "PreviewAutomationControlInterruptedError": {
      const reason = decodeControlReason(error.detail);
      return new PreviewAutomationControlInterruptedError({
        ...context,
        ...remoteDiagnostics,
        ...(Option.isSome(reason) ? { reason: reason.value } : {}),
      });
    }
    case "PreviewAutomationInvalidSelectorError": {
      const staleRef =
        typeof error.detail === "object" &&
        error.detail !== null &&
        "staleRef" in error.detail &&
        error.detail.staleRef === true;
      return new PreviewAutomationInvalidSelectorError({
        ...context,
        ...remoteDiagnostics,
        ...(staleRef ? { staleRef } : {}),
      });
    }
    case "PreviewAutomationTargetNotEditableError": {
      const detail =
        typeof error.detail === "object" && error.detail !== null ? error.detail : undefined;
      const remoteSelectorKind =
        detail &&
        "selectorKind" in detail &&
        (detail.selectorKind === "focused-element" ||
          detail.selectorKind === "locator" ||
          detail.selectorKind === "selector")
          ? detail.selectorKind
          : undefined;
      const remoteSelectorLength =
        detail &&
        "selectorLength" in detail &&
        typeof detail.selectorLength === "number" &&
        Number.isInteger(detail.selectorLength) &&
        detail.selectorLength >= 0
          ? detail.selectorLength
          : undefined;
      return new PreviewAutomationTargetNotEditableError({
        ...context,
        ...remoteDiagnostics,
        ...(remoteSelectorKind === undefined && context.selectorKind === undefined
          ? {}
          : { selectorKind: remoteSelectorKind ?? context.selectorKind }),
        ...(remoteSelectorLength === undefined && context.selectorLength === undefined
          ? {}
          : { selectorLength: remoteSelectorLength ?? context.selectorLength }),
      });
    }
    case "PreviewAutomationResultTooLargeError": {
      const detail =
        typeof error.detail === "object" && error.detail !== null ? error.detail : undefined;
      const maximumBytes =
        detail &&
        "maximumBytes" in detail &&
        typeof detail.maximumBytes === "number" &&
        Number.isInteger(detail.maximumBytes) &&
        detail.maximumBytes > 0
          ? detail.maximumBytes
          : undefined;
      return new PreviewAutomationResultTooLargeError({
        ...context,
        ...remoteDiagnostics,
        ...(maximumBytes === undefined ? {} : { maximumBytes }),
      });
    }
    case "PreviewAutomationUnavailableError":
      return new PreviewAutomationRemoteUnavailableError({
        ...context,
        ...remoteDiagnostics,
      });
    default:
      return new PreviewAutomationExecutionError({
        ...context,
        ...remoteDiagnostics,
        ...(explained ? { reason: truncateReason(error.message) } : {}),
      });
  }
};

export const make = Effect.gen(function* PreviewAutomationBrokerMake() {
  const random = yield* SecureRandom.SecureRandom;
  const downloads = yield* browserDownloads;
  const state = yield* SynchronizedRef.make<BrokerState>({
    clients: new Map(),
    threadHosts: new Map(),
    claims: new Map(),
    reportedClaims: new Map(),
    tabRoutes: new Map(),
    assignments: new Map(),
    pending: new Map(),
    requestSequence: 0,
    focusSequence: 0,
  });

  const closeConnection = Effect.fn("PreviewAutomationBroker.closeConnection")(function* (
    queue: ClientConnection["queue"],
    disconnected: ReadonlyArray<PendingRequest>,
    completeStream = false,
  ) {
    if (completeStream) {
      // Close the evicted generation's RPC stream so a responsive desktop can re-register.
      yield* Queue.clear(queue);
      yield* Queue.end(queue);
    } else {
      // Replaced registrations must not reconnect and displace their successor.
      yield* Queue.shutdown(queue);
    }
    yield* Effect.forEach(
      disconnected,
      ({ deferred, context }) =>
        Deferred.fail(deferred, new PreviewAutomationClientDisconnectedError(context)),
      { discard: true },
    );
  });

  const disconnect = Effect.fn("PreviewAutomationBroker.disconnect")(function* (
    clientId: string,
    queue: ClientConnection["queue"],
    completeStream = false,
  ) {
    yield* SynchronizedRef.modifyEffect(state, (current) => {
      if (current.clients.get(clientId)?.queue !== queue) {
        return Effect.succeed([undefined, current] as const);
      }
      const removed = removeConnectionFromState(current, clientId, queue);
      return closeConnection(queue, removed.disconnected, completeStream).pipe(
        Effect.as([undefined, removed.state] as const),
      );
    });
  });

  const acquireConnection = Effect.fn("PreviewAutomationBroker.acquireConnection")(function* (
    host: PreviewAutomationHost,
    options: PreviewAutomationConnectOptions | undefined,
  ) {
    const clientId = host.clientId;
    const queue = yield* Queue.unbounded<PreviewAutomationStreamEvent, Cause.Done>();
    const connectionId = yield* random.uuidV4();
    yield* Queue.offer(queue, { type: "connected", connectionId });
    const connection: ClientConnection = {
      clientId,
      personalBrowser: options?.personalBrowser === true,
      remoteFirefox: options?.remoteFirefox === true,
      devServers: options?.devServers,
      probeDevServers: options?.probeDevServers,
      standing: options?.standing !== undefined,
      explainsRefusals: isServerClient(clientId) || options?.explainsRefusals === true,
      // A standing desktop joins every run, mostly without a tab. It reports its tabs itself.
      tabChanges: new Map(
        options?.threadId && options.runId && !options.standing
          ? [[options.threadId, options.runId]]
          : [],
      ),
      connectionId,
      environmentId: host.environmentId,
      supportedOperations: new Set(host.supportedOperations ?? PREVIEW_AUTOMATION_V1_OPERATIONS),
      focused: false,
      preferred: options?.preferred ?? false,
      isScopeActive: options?.isScopeActive,
      authorize: options?.authorize,
      threadId: options?.threadId,
      liveTabs: [],
      focusOrder: 0,
      queue,
    };
    const now = Date.now();
    const registration = yield* SynchronizedRef.modify(state, (current) => {
      const previousConnection = current.clients.get(clientId);
      const removed = previousConnection
        ? removeConnectionFromState(current, clientId, previousConnection.queue)
        : { state: current, disconnected: [] };
      const clients = new Map(removed.state.clients);
      const focusSequence = removed.state.focusSequence + 1;
      const registeredConnection = { ...connection, focusOrder: focusSequence };
      clients.set(clientId, registeredConnection);
      const threadHosts =
        connection.threadId === undefined || connection.standing
          ? removed.state.threadHosts
          : new Map(removed.state.threadHosts).set(
              threadKey(host.environmentId, connection.threadId),
              { clientId, isScopeActive: connection.isScopeActive },
            );
      let { claims, reportedClaims } = removed.state;
      const reported = options?.standing?.claimedAt;
      if (
        connection.threadId !== undefined &&
        reported !== undefined &&
        reported !== reportedClaims.get(clientId)
      ) {
        reportedClaims = new Map(reportedClaims).set(clientId, reported);
        // A desktop clock that runs ahead must not hold the thread, nor win it back by reconnecting.
        const claimedAt = Math.min(reported, now);
        const key = threadKey(host.environmentId, connection.threadId);
        const holder = claims.get(key);
        if (claimedAt > (holder?.claimedAt ?? 0))
          claims = new Map(claims).set(key, { clientId, claimedAt });
      }
      return [
        {
          previousConnection,
          disconnected: removed.disconnected,
          registeredConnection,
        },
        { ...removed.state, clients, threadHosts, claims, reportedClaims, focusSequence },
      ] as const;
    });
    if (registration.previousConnection) {
      yield* closeConnection(registration.previousConnection.queue, registration.disconnected);
    }
    return registration.registeredConnection;
  });

  const connect: PreviewAutomationBroker["Service"]["connect"] = Effect.fn(
    "PreviewAutomationBroker.connect",
  )((host, options) =>
    Effect.succeed(
      Stream.unwrap(
        Effect.acquireRelease(acquireConnection(host, options), (connection) =>
          disconnect(connection.clientId, connection.queue),
        ).pipe(Effect.map((connection) => Stream.fromQueue(connection.queue))),
      ),
    ),
  );

  // An attachment or handover can arrive while a tool runs. Tell that executor once,
  // without interrupting the provider or creating a message on an idle thread.
  const takeTabChange: PreviewAutomationBroker["Service"]["takeTabChange"] = (scope) =>
    Effect.gen(function* () {
      const { thread } = scope;
      const executor = thread.previewExecutor;
      if (
        !executor ||
        thread.subagent ||
        scope.client ||
        !scope.capabilities.has("preview") ||
        !(yield* executor.isCurrent)
      )
        return false;
      return yield* SynchronizedRef.modify(state, (current) => {
        for (const host of current.clients.values()) {
          if (
            host.environmentId !== scope.environmentId ||
            host.tabChanges.get(thread.threadId) !== executor.runId
          )
            continue;
          const tabChanges = new Map(host.tabChanges);
          tabChanges.delete(thread.threadId);
          const clients = new Map(current.clients).set(host.clientId, { ...host, tabChanges });
          return [true, { ...current, clients }] as const;
        }
        return [false, current] as const;
      });
    });

  // Take the boundary at dispatch, before asynchronous authorization or delivery.
  const checkpoint: PreviewAutomationBroker["Service"]["checkpoint"] = (
    clientId,
    connectionId,
    change,
  ) =>
    SynchronizedRef.modify(state, (current) => {
      const host = current.clients.get(clientId);
      if (host?.connectionId !== connectionId) return [undefined, current] as const;
      if (!change) return [current.requestSequence, current] as const;
      const tabChanges = new Map(host.tabChanges).set(change.threadId, change.runId);
      const clients = new Map(current.clients).set(clientId, { ...host, tabChanges });
      return [current.requestSequence, { ...current, clients }] as const;
    });

  const focusHost: PreviewAutomationBroker["Service"]["focusHost"] = Effect.fn(
    "PreviewAutomationBroker.focusHost",
  )(function* (host) {
    yield* SynchronizedRef.update(state, (current) => {
      const currentHost = current.clients.get(host.clientId);
      if (
        !currentHost ||
        currentHost.environmentId !== host.environmentId ||
        currentHost.connectionId !== host.connectionId
      ) {
        return current;
      }
      const clients = new Map(current.clients);
      const focusSequence = host.focused ? current.focusSequence + 1 : current.focusSequence;
      clients.set(host.clientId, {
        ...currentHost,
        focused: host.focused,
        liveTabs: host.liveTabs ?? currentHost.liveTabs,
        focusOrder: host.focused ? focusSequence : currentHost.focusOrder,
      });
      return { ...current, clients, focusSequence };
    });
  });

  const respond: PreviewAutomationBroker["Service"]["respond"] = Effect.fn(
    "PreviewAutomationBroker.respond",
  )(function* (response) {
    const pending = yield* SynchronizedRef.modify(state, (current) => {
      const entry = current.pending.get(response.requestId);
      if (
        !entry ||
        entry.context.clientId !== response.clientId ||
        entry.context.connectionId !== response.connectionId
      ) {
        return [undefined, current] as const;
      }
      const next = new Map(current.pending);
      next.delete(response.requestId);
      const explained = current.clients.get(response.clientId)?.explainsRefusals === true;
      return [{ ...entry, explained }, { ...current, pending: next }] as const;
    });
    if (!pending) return false;
    const { explained } = pending;
    if (response.ok) {
      return yield* Deferred.succeed(pending.deferred, response.result);
    } else {
      return yield* Deferred.fail(
        pending.deferred,
        response.error
          ? classifyResponseError(pending.context, response.error, explained)
          : new PreviewAutomationMalformedResponseError(pending.context),
      );
    }
  });

  const recordTabRoutes = (
    environmentId: string,
    threadId: string,
    connection: ClientConnection,
    tabIds: ReadonlyArray<PreviewTabId>,
  ) =>
    tabIds.length === 0
      ? Effect.void
      : SynchronizedRef.update(state, (current) => {
          if (current.clients.get(connection.clientId)?.queue !== connection.queue) return current;
          const targetIsServer = isServerClient(connection.clientId);
          const tabRoutes = new Map(current.tabRoutes);
          let changed = false;
          for (const tabId of tabIds) {
            const key = tabRouteKey(environmentId, threadId, tabId);
            const existing = tabRoutes.get(key);
            // A disconnected tab cannot be claimed by an unrelated host with the same id.
            if (existing && existing.clientId !== connection.clientId) continue;
            tabRoutes.set(key, {
              clientId: connection.clientId,
              connectionId: connection.connectionId,
              queue: connection.queue,
            });
            changed = true;
          }
          if (!changed) return current;
          if (!targetIsServer) pruneStaleDesktopRoutes(current.clients, tabRoutes);
          return { ...current, tabRoutes };
        });

  const clearTabRoute = (
    environmentId: string,
    threadId: string,
    tabId: PreviewTabId,
    connection: ClientConnection,
  ) =>
    SynchronizedRef.update(state, (current) => {
      const key = tabRouteKey(environmentId, threadId, tabId);
      const existing = current.tabRoutes.get(key);
      if (!existing || existing.queue !== connection.queue) return current;
      const tabRoutes = new Map(current.tabRoutes);
      tabRoutes.delete(key);
      return { ...current, tabRoutes };
    });

  const dispatchToConnection = Effect.fn("PreviewAutomationBroker.dispatchToConnection")(function* <
    A = unknown,
  >(args: {
    readonly scope: McpInvocationContext.McpThreadInvocationScope;
    readonly sharedThreadId: PreviewAutomationRequest["threadId"];
    readonly connection: ClientConnection;
    readonly operation: PreviewAutomationOperation;
    readonly input: unknown;
    readonly pageGuard: PreviewAutomationRequest["pageGuard"];
    readonly tabId: PreviewTabId | undefined;
    readonly tabIdExplicit: boolean;
    readonly timeoutMs: number;
    readonly updateCurrentTab: boolean | undefined;
    readonly unauthorizedReason: boolean;
    readonly onTargetTab?: (tabId: PreviewTabId | undefined) => void;
    readonly requestId?: string;
    readonly requestSequence?: number;
    readonly requestContext?: PreviewAutomationRequestErrorContext;
    readonly deferred?: Deferred.Deferred<unknown, PreviewAutomationError>;
  }): Effect.fn.Return<A, PreviewAutomationError> {
    const callerThreadId = args.scope.thread.threadId;
    const targetIsServer = isServerClient(args.connection.clientId);
    const effectiveThreadId =
      targetIsServer && !args.connection.personalBrowser ? args.sharedThreadId : callerThreadId;
    const executor = args.scope.thread.previewExecutor;
    const effectiveAgentSessionId = targetIsServer
      ? sharedServerBrowserAgentId(args.scope.environmentId, callerThreadId)
      : (executor?.id ?? hostAssignmentKey(args.scope));
    const deferred = args.deferred ?? (yield* Deferred.make<unknown, PreviewAutomationError>());
    let requestId = args.requestId;
    let requestSequence = args.requestSequence;
    let requestContext = args.requestContext;
    if (requestId === undefined || requestSequence === undefined || requestContext === undefined) {
      const registered = yield* SynchronizedRef.modify(state, (current) => {
        if (current.clients.get(args.connection.clientId)?.queue !== args.connection.queue) {
          return [undefined, current] as const;
        }
        const seq = current.requestSequence;
        const id = `preview-${seq}`;
        const context: PreviewAutomationRequestErrorContext = {
          operation: args.operation,
          environmentId: args.scope.environmentId,
          threadId: callerThreadId,
          providerSessionId: args.scope.thread.providerSessionId,
          providerInstanceId: args.scope.thread.providerInstanceId,
          clientId: args.connection.clientId,
          connectionId: args.connection.connectionId,
          requestId: id,
          ...(args.tabId === undefined ? {} : { tabId: args.tabId }),
          timeoutMs: args.timeoutMs,
          ...selectorDiagnosticsFromInput(args.input),
        };
        const pending = new Map(current.pending);
        pending.set(id, { queue: args.connection.queue, deferred, context, scope: args.scope });
        return [
          { requestId: id, requestSequence: seq, requestContext: context },
          { ...current, pending, requestSequence: seq + 1 },
        ] as const;
      });
      if (!registered) {
        return yield* new PreviewAutomationNoAvailableHostError({
          browserReason: "disconnected",
          operation: args.operation,
          environmentId: args.scope.environmentId,
          threadId: callerThreadId,
          providerSessionId: args.scope.thread.providerSessionId,
          providerInstanceId: args.scope.thread.providerInstanceId,
        });
      }
      requestId = registered.requestId;
      requestSequence = registered.requestSequence;
      requestContext = registered.requestContext;
    }
    const { timeoutMs } = requestContext;
    args.onTargetTab?.(requestContext.tabId);
    const finalRequestId = requestId;
    const finalRequestSequence = requestSequence;
    const finalRequestContext = requestContext;
    const removePending = SynchronizedRef.update(state, (next) => {
      if (!next.pending.has(finalRequestId)) return next;
      const pending = new Map(next.pending);
      pending.delete(finalRequestId);
      return { ...next, pending };
    });
    const awaitResponse = Effect.fn("PreviewAutomationBroker.awaitResponse")(function* () {
      if (
        (args.connection.authorize && !(yield* args.connection.authorize(args.scope))) ||
        (executor && !(yield* executor.isCurrent))
      ) {
        return yield* new PreviewAutomationNoAvailableHostError({
          ...finalRequestContext,
          ...(args.unauthorizedReason ? { browserReason: "unauthorized" as const } : {}),
        });
      }
      const offered = yield* SynchronizedRef.modifyEffect(state, (current) => {
        // Serialize generation checks and offers with queue closure; routes can outlive eviction.
        if (
          current.clients.get(args.connection.clientId)?.queue !== args.connection.queue ||
          !current.pending.has(finalRequestId)
        ) {
          return Effect.succeed([false, current] as const);
        }
        return Queue.offer(args.connection.queue, {
          type: "request",
          connectionId: args.connection.connectionId,
          request: {
            requestId: finalRequestId,
            ...(!targetIsServer && args.connection.authorize && { sequence: finalRequestSequence }),
            threadId: effectiveThreadId,
            ...(executor && { runId: executor.runId }),
            tabId: finalRequestContext.tabId,
            tabIdExplicit: args.tabIdExplicit,
            agentSessionId: effectiveAgentSessionId,
            operation: args.operation,
            input: args.input,
            ...(args.pageGuard === undefined ? {} : { pageGuard: args.pageGuard }),
            timeoutMs,
          },
        }).pipe(Effect.map((offered) => [offered, current] as const));
      });
      if (!offered) {
        const completion = yield* Deferred.poll(deferred);
        if (Option.isSome(completion)) {
          return (yield* completion.value) as A;
        }
        return yield* new PreviewAutomationRequestQueueClosedError(finalRequestContext);
      }
      // The browser timer starts on delivery; allow its timeout response before evicting the host.
      const responseTimeoutMs =
        args.updateCurrentTab === false ? timeoutMs : timeoutMs + HOST_RESPONSE_GRACE_MS;
      const result = yield* Deferred.await(deferred).pipe(Effect.timeoutOption(responseTimeoutMs));
      return yield* Option.match(result, {
        // The enclosing operation owns the span for this inline handler.
        onNone: Effect.fnUntraced(function* () {
          // Never replay possibly applied actions; slow metadata reads must not evict the host.
          // The in-process server browser is shared by every thread and cannot hang its stream.
          if (args.updateCurrentTab !== false && !targetIsServer) {
            yield* disconnect(args.connection.clientId, args.connection.queue, true);
          }
          return yield* new PreviewAutomationTimeoutError(finalRequestContext);
        }),
        onSome: (value) => Effect.succeed(value as A),
      });
    });
    const assignmentKey = hostAssignmentKey(args.scope);
    const rememberCurrentTab = (tabId: PreviewTabId | null, replacing?: PreviewTabId) =>
      SynchronizedRef.update(state, (current) => {
        const assignment = current.assignments.get(assignmentKey);
        if (
          current.clients.get(args.connection.clientId)?.queue !== args.connection.queue ||
          (assignment?.tabSequence ?? -1) > finalRequestSequence ||
          (replacing !== undefined && assignment?.tabId !== replacing)
        ) {
          return current;
        }
        const assignments = new Map(current.assignments);
        assignments.set(assignmentKey, {
          executorId: executor?.id,
          clientId: args.connection.clientId,
          connectionId: args.connection.connectionId,
          queue: args.connection.queue,
          ...(tabId === null ? {} : { tabId }),
          tabSequence: finalRequestSequence,
        });
        return { ...current, assignments };
      });
    const result = yield* awaitResponse().pipe(
      Effect.ensuring(removePending),
      Effect.catchTags({
        PreviewAutomationTabNotFoundError: (error) => {
          if (args.tabIdExplicit || error.tabId === undefined) return Effect.fail(error);
          // Keep the stale target pinned until an explicit choice or a fresh inventory.
          const { tabId: _tabId, ...fields } = error;
          const implicitError = new PreviewAutomationTabNotFoundError({
            ...fields,
            cause: error.cause,
          });
          return Effect.fail(implicitError);
        },
      }),
    );
    if (
      executor &&
      (!(yield* executor.isCurrent) ||
        ((!targetIsServer || args.connection.personalBrowser) &&
          args.connection.authorize &&
          !(yield* args.connection.authorize(args.scope))))
    ) {
      return yield* new PreviewAutomationClientDisconnectedError(finalRequestContext);
    }
    // JavaScript can return arbitrary objects, including a forged tabId or tabs list.
    if (args.operation === "evaluate") {
      if (args.updateCurrentTab !== false && args.tabIdExplicit && args.tabId)
        yield* rememberCurrentTab(args.tabId);
      return result;
    }
    if (args.operation === "close") {
      if (finalRequestContext.tabId !== undefined) {
        yield* clearTabRoute(
          args.scope.environmentId,
          effectiveThreadId,
          finalRequestContext.tabId,
          args.connection,
        );
        if (args.updateCurrentTab !== false) {
          yield* rememberCurrentTab(null, finalRequestContext.tabId);
        }
      }
      return result;
    }
    const responseTabId = readResultTabId(result);
    if (
      args.tabId &&
      responseTabId !== undefined &&
      responseTabId !== args.tabId &&
      args.operation !== "open"
    ) {
      return yield* new PreviewAutomationMalformedResponseError(finalRequestContext);
    }
    const discoveredTabIds = readResultTabIds(result);
    if (discoveredTabIds.length > 0) {
      yield* recordTabRoutes(
        args.scope.environmentId,
        effectiveThreadId,
        args.connection,
        discoveredTabIds,
      );
    }
    if (args.updateCurrentTab === false) return result;
    const resultTabId =
      responseTabId === undefined ? (args.tabIdExplicit ? args.tabId : undefined) : responseTabId;
    if (resultTabId !== undefined) yield* rememberCurrentTab(resultTabId);
    return result;
  });

  const invoke = Effect.fn("PreviewAutomationBroker.invoke")(function* <A = unknown>(
    input: Parameters<PreviewAutomationBroker["Service"]["invoke"]>[0],
  ): Effect.fn.Return<A, PreviewAutomationError> {
    const callerThreadId = input.scope.thread.threadId;
    const executor = input.scope.thread.previewExecutor;
    const inventory = input.operation === "status" && input.tabId === undefined;
    const threadHostKey = threadKey(input.scope.environmentId, callerThreadId);
    const currentThreadHost = (yield* SynchronizedRef.get(state)).threadHosts.get(threadHostKey);
    if (currentThreadHost?.isScopeActive) {
      const stillActive = yield* currentThreadHost.isScopeActive();
      if (!stillActive) {
        yield* SynchronizedRef.update(state, (current) => {
          if (current.threadHosts.get(threadHostKey) !== currentThreadHost) return current;
          const threadHosts = new Map(current.threadHosts);
          threadHosts.delete(threadHostKey);
          return { ...current, threadHosts };
        });
      }
    }

    // Each standing desktop that this caller may use now. Being connected first decides nothing.
    const currentSnapshot = yield* SynchronizedRef.get(state);
    const candidates = yield* Effect.filter(
      [...currentSnapshot.clients.values()].filter(
        (host) =>
          host.standing &&
          host.threadId === callerThreadId &&
          host.environmentId === input.scope.environmentId,
      ),
      (host) => host.authorize?.(input.scope) ?? Effect.succeed(true),
    );
    const currentServerCandidate = currentSnapshot.clients.get(SERVER_BROWSER_AUTOMATION_CLIENT_ID);
    const currentServer =
      currentServerCandidate?.environmentId === input.scope.environmentId
        ? currentServerCandidate
        : undefined;
    const checksPairedDevPlacement =
      currentServer?.remoteFirefox === true &&
      currentServer.personalBrowser &&
      (inventory ||
        (input.operation === "open" &&
          input.tabId === undefined &&
          (input.remoteDevServer !== undefined || input.loopbackInput !== undefined)));
    const authorizedNonStandingDesktopQueues = checksPairedDevPlacement
      ? new Set(
          (
            yield* Effect.filter(
              [...currentSnapshot.clients.values()].filter(
                (host) =>
                  !host.standing &&
                  host.environmentId === input.scope.environmentId &&
                  !isServerClient(host.clientId) &&
                  (host.threadId === undefined || host.threadId === callerThreadId) &&
                  supportsOperation(host, "open"),
              ),
              (host) => host.authorize?.(input.scope) ?? Effect.succeed(true),
            )
          ).map((host) => host.queue),
        )
      : undefined;
    const serverAuthorizedForDev = checksPairedDevPlacement
      ? currentServer.authorize
        ? yield* currentServer.authorize(input.scope)
        : true
      : false;
    let remoteDevServersReady = false;
    if (
      checksPairedDevPlacement &&
      input.operation === "open" &&
      input.remoteDevServer !== undefined &&
      candidates.length === 0 &&
      authorizedNonStandingDesktopQueues?.size === 0 &&
      serverAuthorizedForDev
    ) {
      remoteDevServersReady = currentServer.probeDevServers
        ? yield* currentServer.probeDevServers(input.scope)
        : (currentServer.devServers?.() ?? false);
    }

    const deferred = yield* Deferred.make<unknown, PreviewAutomationError>();
    let browserReason: PreviewAutomationNoAvailableHostError["browserReason"];
    let desktopRefusal:
      | { context: PreviewAutomationRequestErrorContext; reason: string }
      | undefined;
    const wantsDesktop = input.operation === "open" && isDesktopOpen(input.input);
    const reuseDisabled = input.operation === "open" && isReuseDisabled(input.input);
    const route = yield* SynchronizedRef.modify(state, (current) => {
      const assignmentKey = hostAssignmentKey(input.scope);
      const previous = current.assignments.get(assignmentKey);
      const assigned = previous?.executorId === executor?.id ? previous : undefined;
      const chosenEntry = current.threadHosts.get(threadHostKey);
      const selected =
        chosenEntry === undefined ? undefined : current.clients.get(chosenEntry.clientId);
      const selectedLive =
        selected !== undefined &&
        selected.threadId === callerThreadId &&
        selected.environmentId === input.scope.environmentId;
      const desktops = candidates.filter(
        (host) => current.clients.get(host.clientId)?.queue === host.queue,
      );
      // Without the desktop that has the thread a page opens on the host, never on another
      // desktop. Until one has it, the agent's own page decides, or else the person.
      const claim = current.claims.get(threadHostKey);
      const standing = claim
        ? desktops.find((host) => host.clientId === claim.clientId)
        : desktops.length === 1
          ? desktops[0]
          : desktops.find(
              (host) => previous?.tabId !== undefined && host.clientId === previous.clientId,
            );
      const undecided = !claim && !standing && desktops.length > 1;
      // A share that ended does not hold the thread while its desktop takes agent tabs.
      const selectedEntry = desktops.length > 0 && !selectedLive ? undefined : chosenEntry;
      const serverCandidate = current.clients.get(SERVER_BROWSER_AUTOMATION_CLIENT_ID);
      const serverConnection =
        serverCandidate?.environmentId === input.scope.environmentId ? serverCandidate : undefined;
      const sharedThreadId = serverConnection?.personalBrowser
        ? callerThreadId
        : (input.sharedThreadId ?? callerThreadId);
      const chromiumCandidate = current.clients.get(HOST_CHROMIUM_CLIENT_ID);
      const hostChromium =
        chromiumCandidate?.environmentId === input.scope.environmentId
          ? chromiumCandidate
          : undefined;
      const chromiumThreadId = input.sharedThreadId ?? callerThreadId;
      const supportsRequest = (host: ClientConnection) =>
        (input.operation !== "requestTakeover" || host.personalBrowser) &&
        (input.pageGuard === undefined || isServerClient(host.clientId)) &&
        supportsOperation(host, input.operation);
      const ownsTargetTab = (host: ClientConnection, visibleOnly = false) => {
        const expectedThreadId = isServerClient(host.clientId) ? sharedThreadId : callerThreadId;
        return host.liveTabs.some(
          (tab) =>
            tab.threadId === expectedThreadId &&
            (!visibleOnly || tab.visible === true) &&
            (input.tabId === undefined || tab.tabId === input.tabId),
        );
      };
      const sortHosts = (hosts: ReadonlyArray<ClientConnection>) =>
        [...hosts].sort(
          (left, right) =>
            Number(input.tabId !== undefined && ownsTargetTab(right)) -
              Number(input.tabId !== undefined && ownsTargetTab(left)) ||
            Number(right.preferred) - Number(left.preferred) ||
            Number(ownsTargetTab(right, true)) - Number(ownsTargetTab(left, true)) ||
            Number(ownsTargetTab(right)) - Number(ownsTargetTab(left)) ||
            Number(right.focused) - Number(left.focused) ||
            right.focusOrder - left.focusOrder,
        );
      const envHosts = Array.from(current.clients.values()).filter(
        (host) =>
          host.threadId === undefined &&
          host.environmentId === input.scope.environmentId &&
          host !== hostChromium,
      );
      const desktopEnvHost = sortHosts(
        envHosts.filter((host) => !isServerClient(host.clientId)),
      )[0];
      const defaultEnvHost = sortHosts(envHosts.filter(supportsRequest))[0];
      const assignedConnection = assigned ? current.clients.get(assigned.clientId) : undefined;
      const hasLiveAssignment =
        assigned !== undefined &&
        assignedConnection !== undefined &&
        assignedConnection.environmentId === input.scope.environmentId &&
        assignedConnection.connectionId === assigned.connectionId &&
        assignedConnection.queue === assigned.queue;
      const assignedIsServer = hasLiveAssignment && isServerClient(assignedConnection.clientId);
      const secondaryDesktop = selectedLive ? selected : desktopEnvHost;
      const reject = (reason: PreviewAutomationNoAvailableHostError["browserReason"]) => {
        browserReason = reason;
        return [undefined, current] as const;
      };

      const lastHost = previous && current.clients.get(previous.clientId);
      // The handler asks for a desktop itself when it sends a development server.
      const asksForDesktop = wantsDesktop && input.loopbackInput === undefined;
      const asksForPersonal = isSharedOpen(input.input);
      const byHand = selectedLive ? selected : asksForPersonal ? undefined : desktopEnvHost;
      const opensOnStanding =
        (standing !== undefined || undecided) &&
        input.operation === "open" &&
        input.tabId === undefined &&
        // A personal tab is asked for where the person uses the thread. An isolated tab that they
        // allowed by hand stays available, whoever has the thread.
        (asksForDesktop
          ? (asksForPersonal && standing !== undefined) || !(byHand && supportsRequest(byHand))
          : input.desktop !== undefined &&
            !(input.desktop.website && serverConnection?.remoteFirefox));

      const nonStandingDesktopCanOpen = (host: ClientConnection | undefined) =>
        host !== undefined &&
        supportsOperation(host, "open") &&
        (authorizedNonStandingDesktopQueues !== undefined &&
        currentSnapshot.clients.get(host.clientId)?.queue === host.queue
          ? authorizedNonStandingDesktopQueues.has(host.queue)
          : true);
      const selectedCanOpen = selectedLive && nonStandingDesktopCanOpen(selected);
      const desktopEnvCanOpen = nonStandingDesktopCanOpen(desktopEnvHost);
      const hasAuthorizedOpenDesktop =
        standing !== undefined || undecided || selectedCanOpen || desktopEnvCanOpen;

      let connection: ClientConnection | undefined;
      let explicitTabRoute = false;
      let allowAssignedTab = false;
      let onRemoteDevServer = false;

      if (input.tabId !== undefined) {
        const desktopRoute = current.tabRoutes.get(
          tabRouteKey(input.scope.environmentId, callerThreadId, input.tabId),
        );
        const serverRoute = current.tabRoutes.get(
          tabRouteKey(input.scope.environmentId, sharedThreadId, input.tabId),
        );
        const serverLiveOwnsTab =
          serverConnection !== undefined &&
          serverConnection.liveTabs.some(
            (tab) => tab.threadId === sharedThreadId && tab.tabId === input.tabId,
          );
        const chromiumOwnsTab =
          hostChromium !== undefined &&
          (current.tabRoutes.get(
            tabRouteKey(input.scope.environmentId, chromiumThreadId, input.tabId),
          )?.queue === hostChromium.queue ||
            hostChromium.liveTabs.some(
              (tab) => tab.threadId === chromiumThreadId && tab.tabId === input.tabId,
            ));
        if (chromiumOwnsTab) {
          explicitTabRoute = true;
          if (!supportsRequest(hostChromium)) return reject("unsupported");
          connection = hostChromium;
        } else if (desktopRoute && !isServerClient(desktopRoute.clientId)) {
          explicitTabRoute = true;
          const host = current.clients.get(desktopRoute.clientId);
          if (
            !host ||
            host.connectionId !== desktopRoute.connectionId ||
            host.queue !== desktopRoute.queue ||
            host.environmentId !== input.scope.environmentId
          ) {
            return reject("disconnected");
          }
          if (!supportsRequest(host)) return reject("unsupported");
          connection = host;
        } else if ((serverRoute && isServerClient(serverRoute.clientId)) || serverLiveOwnsTab) {
          explicitTabRoute = true;
          if (!serverConnection) return reject("disconnected");
          if (!supportsRequest(serverConnection)) return reject("unsupported");
          connection = serverConnection;
        } else if (selectedEntry !== undefined) {
          if (!selectedLive) return reject("disconnected");
          if (!supportsRequest(selected)) return reject("unsupported");
          connection = selected;
        } else {
          const liveOwner = sortHosts(envHosts.filter((host) => ownsTargetTab(host)))[0];
          if (liveOwner) {
            if (!supportsRequest(liveOwner)) return reject("unsupported");
            connection = liveOwner;
          } else {
            connection = defaultEnvHost;
          }
        }
      } else if (opensOnStanding) {
        if (!standing) return reject("undecided");
        if (!supportsRequest(standing)) return reject("unsupported");
        connection = standing;
        allowAssignedTab = !isReuseDisabled(input.desktop?.input ?? input.input);
      } else if (
        input.operation !== "open" &&
        lastHost?.standing &&
        (hasLiveAssignment || previous?.executorId !== executor?.id)
      ) {
        // Work stays with the desktop that holds the page, also when a new turn reconnects it.
        if (!supportsRequest(lastHost)) return reject("unsupported");
        connection = lastHost;
        allowAssignedTab = true;
      } else if (
        input.operation === "open" &&
        input.remoteDevServer !== undefined &&
        !hasAuthorizedOpenDesktop &&
        serverConnection?.remoteFirefox &&
        serverConnection.personalBrowser &&
        (serverConnection.devServers ? serverConnection.devServers() : remoteDevServersReady) &&
        supportsRequest(serverConnection)
      ) {
        connection = serverConnection;
        onRemoteDevServer = true;
        allowAssignedTab = false;
      } else if (
        input.loopbackInput !== undefined &&
        hostChromium &&
        !hasAuthorizedOpenDesktop
      ) {
        connection = hostChromium;
        allowAssignedTab = !isReuseDisabled(input.loopbackInput);
      } else if (wantsDesktop) {
        if (selectedEntry !== undefined) {
          if (!selectedLive) return reject("disconnected");
          if (!supportsRequest(selected)) return reject("unsupported");
          connection = selected;
        } else if (desktopEnvHost !== undefined) {
          if (!supportsRequest(desktopEnvHost)) return reject("unsupported");
          connection = desktopEnvHost;
        } else {
          return reject("disconnected");
        }
      } else if (
        input.operation === "open" &&
        serverConnection &&
        supportsRequest(serverConnection)
      ) {
        // Routine preview_open defaults to the server browser, even alongside a scoped personal tab.
        connection = serverConnection;
        allowAssignedTab = !reuseDisabled;
      } else if (assignedIsServer) {
        // A server tab may only support a subset. Never redirect its action to a desktop tab.
        if (!supportsRequest(assignedConnection)) return reject("unsupported");
        // Follow-up calls without tabId stay on the server tab this session just opened/used.
        connection = assignedConnection;
        allowAssignedTab = true;
      } else if (
        inventory &&
        !selectedLive &&
        serverConnection &&
        supportsRequest(serverConnection)
      ) {
        connection = serverConnection;
      } else if (
        input.operation !== "open" &&
        !selectedLive &&
        hostChromium &&
        previous?.queue === hostChromium.queue
      ) {
        // A new turn continues on the loopback page the agent last used.
        if (!supportsRequest(hostChromium)) return reject("unsupported");
        connection = hostChromium;
      } else if (
        selectedEntry !== undefined &&
        !selectedLive &&
        serverConnection &&
        previous?.queue === serverConnection.queue
      ) {
        // The agent last used the server browser, so a share that ended since then was not its target.
        if (!supportsRequest(serverConnection)) return reject("unsupported");
        connection = serverConnection;
      } else if (
        !inventory &&
        input.operation !== "open" &&
        previous &&
        !isServerClient(previous.clientId) &&
        !hasLiveAssignment &&
        // A share renewed for this turn is a new choice, not the tab an earlier turn lost.
        !(selectedLive && previous.executorId !== executor?.id)
      ) {
        return reject("disconnected");
      } else if (selectedEntry !== undefined) {
        // An ordinary open wants the server browser, so its absence is not a lost native tab.
        if (!selectedLive) return reject(input.operation === "open" ? undefined : "disconnected");
        if (!supportsRequest(selected)) return reject("unsupported");
        connection = selected;
        allowAssignedTab = true;
      } else if (input.operation === "open") {
        // The rules above chose no standing desktop, so working on one now is no reason to use it.
        if (reuseDisabled || !hasLiveAssignment || assignedConnection.standing) {
          connection = defaultEnvHost;
        } else if (supportsRequest(assignedConnection)) {
          connection = assignedConnection;
          allowAssignedTab = true;
        }
        if (!connection && desktops.length > 0 && input.desktop) return reject("undecided");
      } else if (hasLiveAssignment) {
        if (!supportsRequest(assignedConnection)) {
          return reject(!isServerClient(assignedConnection.clientId) ? "unsupported" : undefined);
        }
        connection = assignedConnection;
        allowAssignedTab = true;
      } else {
        connection = defaultEnvHost ?? standing ?? (inventory ? desktops[0] : undefined);
        allowAssignedTab = true;
      }

      const onServer = connection !== undefined && isServerClient(connection.clientId);
      if (wantsDesktop && onServer && input.loopbackInput === undefined)
        return reject("unsupported");
      if (!connection) {
        return reject(selected ? "unsupported" : undefined);
      }
      // First open may install Chromium for ten minutes; keep it alive without replaying effects.
      const timeoutMs =
        input.timeoutMs ?? (input.operation === "open" && connection.preferred ? 660_000 : 15_000);
      const canReuseAssignedTab =
        !inventory &&
        allowAssignedTab &&
        assigned != null &&
        assigned.connectionId === connection.connectionId &&
        assigned.queue === connection.queue;
      const requestSequence = current.requestSequence;
      const requestId = `preview-${requestSequence}`;
      const tabId = input.tabId ?? (canReuseAssignedTab ? assigned.tabId : undefined);
      const selectorDiagnostics = selectorDiagnosticsFromInput(input.input);
      const context: PreviewAutomationRequestErrorContext = {
        operation: input.operation,
        environmentId: input.scope.environmentId,
        threadId: callerThreadId,
        providerSessionId: input.scope.thread.providerSessionId,
        providerInstanceId: input.scope.thread.providerInstanceId,
        clientId: connection.clientId,
        connectionId: connection.connectionId,
        requestId,
        ...(tabId === undefined ? {} : { tabId }),
        timeoutMs,
        ...selectorDiagnostics,
      };
      const hasClickModifiers =
        input.operation === "click" &&
        typeof input.input === "object" &&
        input.input !== null &&
        "modifiers" in input.input &&
        Array.isArray(input.input.modifiers) &&
        input.input.modifiers.length > 0;
      const pointClick =
        input.operation === "click" &&
        typeof input.input === "object" &&
        input.input !== null &&
        ("x" in input.input || ("clickCount" in input.input && input.input.clickCount !== 1));
      if (
        !connection.explainsRefusals &&
        (hasClickModifiers || pointClick || input.operation === "drag")
      ) {
        desktopRefusal = {
          context,
          reason: hasClickModifiers
            ? "Connected desktop tabs do not support click modifiers. Use a plain click there, or open the page in the server browser."
            : "Use a single locator click on a shared desktop tab. For coordinates, multiple clicks or drags, open the page in the server browser, or ask the user to update Nostreka.",
        };
        return [undefined, current] as const;
      }
      const pending = new Map(current.pending);
      pending.set(requestId, { queue: connection.queue, deferred, context, scope: input.scope });
      const secondaryStatusHosts = inventory
        ? [
            onServer || connection.standing ? secondaryDesktop : undefined,
            // A tab stays with its desktop after the conversation moves to another one.
            ...desktops,
            serverConnection,
            hostChromium?.liveTabs.some((tab) => tab.threadId === chromiumThreadId)
              ? hostChromium
              : undefined,
          ].filter(
            (host, index, all): host is ClientConnection =>
              host !== undefined &&
              host !== connection &&
              all.indexOf(host) === index &&
              supportsOperation(host, "status"),
          )
        : [];
      const onDesktop = connection.standing && input.desktop !== undefined;
      const onLoopback = connection === hostChromium && input.loopbackInput !== undefined;
      // Tell the agent before it opens anything.
      const usesDesktop =
        standing !== undefined ||
        (serverConnection?.personalBrowser === true && (selectedCanOpen || desktopEnvCanOpen));
      const chromium = serverConnection?.remoteFirefox ? hostChromium : serverConnection;
      // Also when the desktop that has the thread is away and this host has no browser instead.
      const mustChoose =
        undecided || (desktops.length > 0 && !standing && !selectedLive && !defaultEnvHost);
      const website = serverConnection?.remoteFirefox
        ? FIREFOX_NAME
        : mustChoose
          ? UNDECIDED_NAME
          : standing
            ? DESKTOP_NAME
            : serverConnection && CHROMIUM_NAME;
      const opensIn = () => {
        const remoteDevServer =
          serverAuthorizedForDev &&
          serverConnection?.personalBrowser === true &&
          serverConnection.remoteFirefox &&
          serverConnection.devServers?.() === true;
        const devServer = mustChoose
          ? UNDECIDED_NAME
          : usesDesktop
            ? DESKTOP_NAME
            : remoteDevServer
              ? FIREFOX_NAME
              : chromium && CHROMIUM_NAME;
        return { ...(website && { website }), ...(devServer && { devServer }) };
      };
      return [
        {
          connection,
          onDesktop,
          onRemoteDevServer,
          onLoopback,
          opensIn,
          requestId,
          requestContext: context,
          requestSequence,
          explicitTabRoute,
          input: onDesktop
            ? input.desktop?.input
            : onRemoteDevServer
              ? input.remoteDevServer?.input
              : onLoopback
                ? input.loopbackInput
                : input.input,
          secondaryStatusHosts,
        },
        { ...current, pending, requestSequence: current.requestSequence + 1 },
      ] as const;
    });
    if (desktopRefusal) {
      const { context, reason } = desktopRefusal;
      return yield* new PreviewAutomationUnsupportedClientError({
        ...context,
        remoteTag: "PreviewAutomationUnsupportedClientError",
        remoteMessageLength: reason.length,
        reason,
        cause: reason,
      });
    }
    if (!route) {
      return yield* new PreviewAutomationNoAvailableHostError({
        browserReason,
        operation: input.operation,
        environmentId: input.scope.environmentId,
        threadId: callerThreadId,
        providerSessionId: input.scope.thread.providerSessionId,
        providerInstanceId: input.scope.thread.providerInstanceId,
      });
    }
    if (route.onDesktop) input.onDesktop?.();
    if (route.onRemoteDevServer) input.remoteDevServer?.onSelected?.();
    if (route.onLoopback) input.onLoopback?.();
    const sharedThreadId = input.sharedThreadId ?? callerThreadId;
    const request = dispatchToConnection<A>({
      scope: input.scope,
      sharedThreadId,
      connection: route.connection,
      operation: input.operation,
      input: route.input,
      pageGuard: input.pageGuard,
      tabId: route.requestContext.tabId,
      tabIdExplicit: input.tabId !== undefined,
      timeoutMs: route.requestContext.timeoutMs,
      updateCurrentTab: input.updateCurrentTab,
      unauthorizedReason:
        route.connection.threadId !== undefined || wantsDesktop || route.explicitTabRoute,
      ...(input.onTargetTab === undefined ? {} : { onTargetTab: input.onTargetTab }),
      requestId: route.requestId,
      requestSequence: route.requestSequence,
      requestContext: route.requestContext,
      deferred,
    });
    const described = (status: StatusRecord) => ({
      ...status,
      ...(inventory ? { opensIn: route.opensIn() } : {}),
    });
    if (route.secondaryStatusHosts.length === 0) {
      const result = yield* request;
      return input.operation === "status" && isStatusRecord(result)
        ? (described(describeStatus(route.connection, result)) as A)
        : result;
    }
    // Only an untargeted inventory fans out. One unavailable host must not hide the others.
    const others = Effect.forEach(
      route.secondaryStatusHosts,
      (host) =>
        dispatchToConnection<unknown>({
          scope: input.scope,
          sharedThreadId,
          connection: host,
          operation: "status",
          input: input.input,
          pageGuard: input.pageGuard,
          tabId: undefined,
          tabIdExplicit: false,
          timeoutMs: Math.min(route.requestContext.timeoutMs, STATUS_MERGE_TIMEOUT_MS),
          updateCurrentTab: false,
          unauthorizedReason: false,
        }).pipe(
          Effect.map((status) =>
            isStatusRecord(status) ? [{ host, status: describeStatus(host, status) }] : [],
          ),
          Effect.orElseSucceed(() => []),
        ),
      { concurrency: "unbounded" },
    );
    const [outcome, answers] = yield* Effect.all([Effect.result(request), others], {
      concurrency: 2,
    });
    const secondaries = answers.flat();
    const statuses = secondaries.map(({ status }) => status);
    if (Result.isFailure(outcome)) {
      if (statuses.length > 0) return described(statuses.reduce(mergeStatusResults)) as A;
      return yield* outcome.failure;
    }
    if (!isStatusRecord(outcome.success)) return outcome.success;
    const primary = describeStatus(route.connection, outcome.success);
    const secondary = secondaries.find(({ status }) => status.tabId !== null);
    if (input.updateCurrentTab !== false && primary.tabId === null && secondary) {
      const assignmentKey = hostAssignmentKey(input.scope);
      const secondaryHost = secondary.host;
      const secondaryTabId = secondary.status.tabId!;
      yield* SynchronizedRef.update(state, (current) => {
        if (
          current.clients.get(secondaryHost.clientId)?.queue !== secondaryHost.queue ||
          (current.assignments.get(assignmentKey)?.tabSequence ?? -1) > route.requestSequence
        ) {
          return current;
        }
        const assignments = new Map(current.assignments);
        assignments.set(assignmentKey, {
          executorId: executor?.id,
          clientId: secondaryHost.clientId,
          connectionId: secondaryHost.connectionId,
          queue: secondaryHost.queue,
          tabId: secondaryTabId,
          tabSequence: route.requestSequence,
        });
        return { ...current, assignments };
      });
    }
    return described(statuses.reduce<StatusRecord>(mergeStatusResults, primary)) as A;
  });

  return PreviewAutomationBroker.of({
    isBrowserRequestCurrent: (id) =>
      Effect.gen(function* () {
        const current = yield* SynchronizedRef.get(state);
        const pending = current.pending.get(id);
        const host = current.clients.get(SERVER_BROWSER_AUTOMATION_CLIENT_ID);
        if (!pending || !host?.personalBrowser || host.queue !== pending.queue || !host.authorize)
          return false;
        const executor = pending.scope.thread.previewExecutor;
        return !!executor && (yield* host.authorize(pending.scope)) && (yield* executor.isCurrent);
      }),
    downloads: Effect.succeed(downloads),
    usesBrowserService: SynchronizedRef.get(state).pipe(
      Effect.map(
        (s) => s.clients.get(SERVER_BROWSER_AUTOMATION_CLIENT_ID)?.personalBrowser === true,
      ),
    ),
    connect,
    checkpoint,
    focusHost,
    takeTabChange,
    respond,
    invoke,
  });
}).pipe(Effect.withSpan("PreviewAutomationBroker.make"));

export const layer = Layer.effect(PreviewAutomationBroker, make);
