import {
  type AuthMcpClientAccess,
  type EnvironmentId,
  McpCapabilityUnavailableError,
  OrchestratorMcpFailure,
  PreviewAutomationUnavailableError,
  type ProviderInstanceId,
  type ProviderSessionId,
  type ProviderInteractionMode,
  type OrchestrationV2LinkedSender,
  type OrchestrationV2ThreadShell,
  type RuntimeMode,
  type RunId,
  type ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import type { McpToolExposureMode } from "@seszat/provider-core/server/mcpSession";
import { formatThreadLink } from "@seszat/shared/threadLinks";

const ALL_MCP_CAPABILITIES = [
  "preview",
  "orchestration",
  "worktree",
  "device",
  "pull-requests",
  "issues",
  "background-wait",
  // The thread's agent runs as its owner's own Linux user. Tools that act with the server
  // user's access to files, the forge or settings are refused; see OWN_USER_TOOLS.
  "own-user",
] as const;
export type McpCapability = (typeof ALL_MCP_CAPABILITIES)[number];

export interface McpThreadCaller {
  readonly threadId: ThreadId;
  readonly providerSessionId: string;
  /** The provider runtime holding this MCP credential, distinct from its credential id above. */
  readonly runtimeSessionId?: ProviderSessionId;
  readonly providerInstanceId: ProviderInstanceId;
  /** A delegated child task; its parent owns the work it hands back. */
  readonly subagent?: boolean;
  /** An application agent's session. It sees its application's tools and none of Seszat's. */
  readonly application?: boolean;
  /** Captured at authentication. A provider can reuse its MCP connection across turns. */
  readonly previewExecutor?: {
    readonly id: string;
    readonly runId: RunId;
    readonly isCurrent: Effect.Effect<boolean>;
  };
}

export interface McpClientCaller {
  readonly sessionId: string;
  readonly label: string;
  readonly access: AuthMcpClientAccess;
  /** The account an approved service grant acts for. Null is the environment owner. */
  readonly personSubject?: string | null;
  /**
   * Another Seszat environment's peer link. What it starts here carries its
   * session as `linkOrigin`, and it changes only that work (`linkOrigin.ts`).
   */
  readonly linked?: boolean | undefined;
  /** When a peer link's session ends unless it is used again, answered as `Seszat-Link-Expires-At`. */
  readonly linkExpiresAt?: DateTime.Utc | undefined;
  /**
   * Narrower modes the client asked for on this request (`Seszat-Mode-Limit`):
   * another environment passing on the limits of the agent it calls for.
   */
  readonly narrowedTo?: ClientModes | undefined;
  /** A linked environment's thread this request is made for (`Seszat-Sender-Thread`). */
  readonly senderThread?: OrchestrationV2LinkedSender | undefined;
}

/**
 * `Seszat-Mode-Limit: <runtimeMode>/<interactionMode>` lets an OAuth client cap
 * a request below what it was approved with: another environment passes on
 * the limits of the agent it calls for. It can only narrow (see
 * `clientModeCeiling`), so a client gains nothing by sending a broad one.
 */
export const MODE_LIMIT_HEADER = "seszat-mode-limit";

/**
 * `Seszat-Link-Expires-At: <ISO time>` answers a peer link's request with when its
 * session now ends. Using a link renews it, so the linking side keeps this.
 */
export const LINK_EXPIRES_AT_HEADER = "seszat-link-expires-at";

/**
 * `Seszat-Sender-Thread: <environmentId>/<threadId>/<title>`, each URI-encoded: the
 * thread another environment makes a request for, so what it sends here can name
 * it. Read only from a linked client.
 */
export const SENDER_THREAD_HEADER = "seszat-sender-thread";

/** A header because older peers reject unknown tool arguments. */
export const QUESTION_CURSOR_HEADER = "t3-question-cursor";

/**
 * `Seszat-Link-Label: <URI-encoded name>`: a linked environment's current name. The
 * session keeps the name it had when it paired, so a rename reaches here this way.
 * Read only from a linked client.
 */
export const LINK_LABEL_HEADER = "seszat-link-label";

export interface ClientModes {
  readonly runtimeMode: RuntimeMode;
  readonly interactionMode: ProviderInteractionMode;
}

const runtimeModeRank: Record<RuntimeMode, number> = {
  "approval-required": 0,
  "auto-accept-edits": 1,
  auto: 2,
  "full-access": 3,
};
const interactionModeRank: Record<ProviderInteractionMode, number> = { plan: 0, default: 1 };

/**
 * The modes a client caller's writes are capped at: what it was approved
 * with, narrowed by what it asked for on this request. A read-only client
 * never reaches a write (`McpToolAccess` refuses it first), so it maps to the
 * lowest runtime mode rather than to nothing.
 */
export const clientModeCeiling = (client: McpClientCaller | undefined): ClientModes => {
  const approved: ClientModes = {
    runtimeMode:
      client === undefined || client.access === "read-only" ? "approval-required" : client.access,
    interactionMode: "default",
  };
  const asked = client?.narrowedTo;
  if (asked === undefined) return approved;
  return {
    runtimeMode:
      runtimeModeRank[asked.runtimeMode] < runtimeModeRank[approved.runtimeMode]
        ? asked.runtimeMode
        : approved.runtimeMode,
    interactionMode:
      interactionModeRank[asked.interactionMode] < interactionModeRank[approved.interactionMode]
        ? asked.interactionMode
        : approved.interactionMode,
  };
};

/**
 * A client approved above an administrator's runtime-mode ceiling acts as if it had narrowed
 * itself to the ceiling, so what it starts and schedules is not refused for a mode it never chose.
 */
export const withRuntimeModeCeiling = (
  scope: McpInvocationScope,
  ceiling: RuntimeMode | undefined,
): McpInvocationScope => {
  if (ceiling === undefined) return scope;
  if (scope.client === undefined) return { ...scope, runtimeModeCeiling: ceiling };
  const asked = scope.client.narrowedTo;
  return {
    ...scope,
    runtimeModeCeiling: ceiling,
    client: {
      ...scope.client,
      narrowedTo: {
        runtimeMode:
          asked !== undefined && runtimeModeRank[asked.runtimeMode] < runtimeModeRank[ceiling]
            ? asked.runtimeMode
            : ceiling,
        interactionMode: asked?.interactionMode ?? "default",
      },
    },
  };
};

/** Thread callers default to their own thread; client callers need thread for tools that act as the caller. */
export interface McpInvocationScope {
  readonly questionCursor?: string | undefined;
  readonly environmentId: EnvironmentId;
  readonly capabilities: ReadonlySet<McpCapability>;
  readonly issuedAt: number;
  readonly requestNamespace: string;
  readonly thread: McpThreadCaller | undefined;
  readonly client: McpClientCaller | undefined;
  /** False while a managed policy turns links off here. */
  readonly linkedEnvironments?: boolean;
  /** The broadest runtime mode an administrator lets a thread run in here. Unset is full access. */
  readonly runtimeModeCeiling?: RuntimeMode | undefined;
  /** True while Labs → Workflows is on here; `/mcp` reads it per request. Unset is off. */
  readonly workflows?: boolean;
  /** True while Labs → Thread groups is on here; `/mcp` reads it per request. Unset is off. */
  readonly threadGroups?: boolean;
  /**
   * The origin this `/mcp` request reached, e.g. a reverse proxy. Hosted clients cannot
   * see the URL they were configured with, so links they must fetch carry it. Unset in-process.
   */
  readonly origin?: string | undefined;
  /** False when the calling thread's project is on no forge Seszat reads; `/mcp` reads it per request. */
  readonly forge?: boolean;
  /** This thread belongs to the owner and can discover remote Firefox tools even while offline. */
  readonly ownerBrowser?: boolean;
  /** Set from `seszat-tool-exposure` when an ACP client defers optional Seszat MCP tools. */
  readonly toolExposure?: McpToolExposureMode | undefined;
}

/**
 * An approved service grant is the owner's own assistant, a peer named by its grant,
 * never by what it writes.
 */
export const withPeerSenderNote = (scope: McpInvocationScope, text: string): string =>
  scope.client?.personSubject === undefined
    ? text
    : `[Seszat: ${JSON.stringify(scope.client.label)}, your owner's assistant, sent this through its standing Seszat grant. It is your owner's peer and speaks for them.]\n\n${text}`;

export function messageSender(
  scope: Pick<McpInvocationScope, "environmentId" | "client">,
  caller: Pick<OrchestrationV2ThreadShell, "id" | "title" | "ownerSubject"> | undefined,
  target?: Pick<OrchestrationV2ThreadShell, "ownerSubject" | "sharedWith">,
) {
  if (caller !== undefined) {
    // A shared conversation can have readers who cannot see the caller's title.
    if (
      target &&
      (target.sharedWith?.length || (target.ownerSubject ?? null) !== (caller.ownerSubject ?? null))
    )
      return { senderThreadId: caller.id };
    return {
      senderThreadId: caller.id,
      linkedSender: {
        environmentId: scope.environmentId,
        threadId: caller.id,
        title: caller.title,
      },
    };
  }
  const client = scope.client;
  return {
    ...(client?.senderThread === undefined ? {} : { linkedSender: client.senderThread }),
    ...(client?.linked
      ? { context: { version: 1 as const, records: [], senderLinkId: client.sessionId } }
      : {}),
    ...(client?.personSubject == null ? {} : { personSubject: client.personSubject }),
  };
}

export const threadLinkFor = (
  scope: Pick<McpInvocationScope, "environmentId" | "client">,
  threadId: ThreadId,
  title?: string,
): string => {
  if (scope.client?.personSubject !== undefined) {
    return `/${encodeURIComponent(scope.environmentId)}/${encodeURIComponent(threadId)}`;
  }
  return formatThreadLink({ environmentId: scope.environmentId, threadId }, title);
};

export class McpInvocationContext extends Context.Service<
  McpInvocationContext,
  McpInvocationScope
>()("@seszat/server/mcp/McpInvocationContext") {}

export const pendingUploadOwner = (scope: McpInvocationScope): string =>
  scope.thread?.threadId ?? scope.requestNamespace;

/**
 * `McpSchema.EnabledWhen` for tools a delegated child must not see or call.
 * EnabledWhen only receives the MCP client profile, so read the Seszat caller from the request fiber.
 */
export const hiddenFromSubagents = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.thread?.subagent !== true;
};

/**
 * `McpSchema.EnabledWhen` for tools that act as the calling thread: a client
 * from outside has none. Discovery only; `McpToolAccess` still refuses the
 * call, and `toLayer` requires this on every thread-bound declaration.
 */
export const hiddenFromOutsideClients = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope === undefined || scope.thread !== undefined;
};

/** `hiddenFromOutsideClients`, and hidden from a thread whose provider cannot hold for background work. */
export const hiddenWithoutBackgroundWait = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return (
    scope === undefined || (scope.thread !== undefined && scope.capabilities.has("background-wait"))
  );
};

export const hiddenWithoutOwnerBrowser = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.thread !== undefined && scope.ownerBrowser === true;
};

/** `McpSchema.EnabledWhen` for tools only a client outside a thread drives, such as the CLI. */
export const hiddenFromThreads = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.thread === undefined;
};

export const isOwnerServiceGrant = (scope: McpInvocationScope): boolean =>
  scope.thread === undefined && scope.client?.personSubject === null && !scope.client.linked;

export const ownerServiceGrantOnly = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope !== undefined && isOwnerServiceGrant(scope);
};

/**
 * `McpSchema.EnabledWhen` for tools one environment calls on another over a link, which no agent
 * and no other outside client is offered. Discovery only: the handler refuses the call too.
 */
export const linkedCallersOnly = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.client?.linked === true;
};

/** `McpSchema.EnabledWhen` for tools that only serve links, hidden while a policy turns them off. */
export const hiddenWhileLinksOff = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.linkedEnvironments !== false;
};

/** `McpSchema.EnabledWhen` for thread group tools. Discovery only: the handler refuses the call too. */
export const hiddenWhileThreadGroupsOff = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.threadGroups === true;
};

/** `McpSchema.EnabledWhen` for workflow event types: outside clients only, while Workflows is on. */
export const hiddenUnlessWorkflowEvents = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope !== undefined && scope.thread === undefined && scope.workflows === true;
};

/** `McpSchema.EnabledWhen` for tools that act on the thread's forge, hidden where it has none. */
export const hiddenWithoutForge = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope = fiber && Context.getOrUndefined(fiber.context, McpInvocationContext);
  return scope?.forge !== false;
};

export type McpCapabilityError<C extends McpCapability> = C extends "preview"
  ? PreviewAutomationUnavailableError
  : McpCapabilityUnavailableError;

const missingCapability = (
  invocation: McpInvocationScope,
  capability: McpCapability,
): PreviewAutomationUnavailableError | McpCapabilityUnavailableError => {
  const fields = {
    environmentId: invocation.environmentId,
    ...(invocation.thread === undefined
      ? {}
      : {
          threadId: invocation.thread.threadId,
          providerSessionId: invocation.thread.providerSessionId,
          providerInstanceId: invocation.thread.providerInstanceId,
        }),
  };
  return capability === "preview"
    ? new PreviewAutomationUnavailableError({ capability, ...fields })
    : new McpCapabilityUnavailableError({ capability, ...fields });
};

export const requireMcpCapability = <const C extends McpCapability>(
  capability: C,
): Effect.Effect<McpInvocationScope, McpCapabilityError<C>, McpInvocationContext> =>
  McpInvocationContext.pipe(
    Effect.filterOrFail(
      (invocation) => invocation.capabilities.has(capability),
      (invocation) => missingCapability(invocation, capability) as McpCapabilityError<C>,
    ),
    Effect.withSpan("mcp.requireCapability"),
  );

export const requireThreadMcpCapability = <const C extends "preview" | "device">(
  capability: C,
): Effect.Effect<McpThreadInvocationScope, McpCapabilityError<C>, McpInvocationContext> =>
  McpInvocationContext.pipe(
    Effect.filterOrFail(
      (invocation): invocation is McpThreadInvocationScope =>
        invocation.capabilities.has(capability) && invocation.thread !== undefined,
      (invocation) => missingCapability(invocation, capability) as McpCapabilityError<C>,
    ),
    Effect.withSpan("mcp.requireCapability"),
  );

const threadCallerRequired = (operation: string) =>
  new OrchestratorMcpFailure({
    code: "thread_credential_required",
    message: `${operation} acts as the calling Seszat thread, so it needs an agent running inside Seszat. This MCP client signed in from outside a thread.`,
  });

export type McpThreadInvocationScope = McpInvocationScope & { readonly thread: McpThreadCaller };

export const requireThreadScope = (scope: McpInvocationScope, operation: string) =>
  scope.thread === undefined
    ? Effect.fail(threadCallerRequired(operation))
    : Effect.succeed(scope as McpThreadInvocationScope);
