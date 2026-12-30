import {
  type ApplicationAgent,
  type ApplicationAgentEvent,
  type ApplicationAgentCommand,
  type AuthCreatePairingCredentialInput,
  type ChatAttachment,
  CommandId,
  type ConversationLocationChangeInput,
  type EnvironmentId,
  MessageId,
  type ModelSelection,
  type NewThreadModelSelection,
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationMessageContext,
  type OrchestrationV2Command,
  type OrchestrationV2CreationSource,
  type OrchestrationV2OlderSettledCursor,
  type OrchestrationV2Run,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2SearchThreadInput,
  type OrchestrationV2SearchThreadsInput,
  type OrchestrationV2ThreadForkSourcePoint,
  type OrchestrationV2ThreadLaunchWorkspaceStrategy,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type ProjectId,
  type ProviderApprovalDecision,
  type ProviderInstanceId,
  type ProviderInteractionMode,
  type ProviderUserInputAnswers,
  type ReactionEmoji,
  type RunId,
  type RuntimeMode,
  type RuntimeRequestId,
  type ServerConfig,
  type StorageCleanupPreviewInput,
  type ManagedStoragePreview,
  ThreadId,
  type TurnItemId,
  type UserInputAttachments,
  WS_METHODS,
  isListedThreadLineage,
  type GuidanceForRoles,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as ManagedRuntime from "effect/ManagedRuntime";
import * as Option from "effect/Option";
import * as Pull from "effect/Pull";
import * as Result from "effect/Result";
import * as Redacted from "effect/Redacted";
import type * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as HttpClient from "effect/http/HttpClient";
import * as Socket from "effect/socket/Socket";

import {
  type ConnectionState,
  type DirectConnection,
  type DirectConnectionOptions,
  type DurableSubscriptionOptions,
  makeDirectConnection,
  type ResyncingShellSubscriptionOptions,
  type ResyncingShellUpdate,
  type ResyncingThreadSubscriptionOptions,
  type ResyncingThreadUpdate,
} from "./connection.ts";
import type { DirectPairingInput } from "./endpoint.ts";
import {
  isLostTransportCause,
  isTerminalRunStatus,
  messageNotFoundError,
  SeszatConnectionError,
  type SeszatMessageNotFoundError,
  type SeszatWaitTimeoutError,
  waitTimeoutError,
} from "./errors.ts";
import {
  createPairingCredential,
  fetchEnvironmentDescriptor,
  fetchShellSnapshot,
  fetchThreadBoundedSnapshot,
  fetchThreadHistoryPage,
  fetchThreadSnapshot,
  fetchThreadTranscript,
  getSessionState,
  layerHttpClient,
  pairDirect,
  type DirectAuth,
  type DpopSigner,
  type PairedDirectConnection,
  type ShellSnapshotQuery,
  type ThreadBoundedSnapshotQuery,
  type ThreadHistoryPageQuery,
} from "./http.ts";
import {
  type ConversationMessageView,
  extractConversationMessages,
  type MessageContextResult,
} from "./projection.ts";
import type {
  SdkRpcFailure,
  SdkRpcInput,
  SdkRpcStreamValue,
  SdkRpcSuccess,
  SdkStreamCommandRpcTag,
  SdkSubscriptionRpcTag,
  SdkUnaryRpcTag,
} from "./protocol.ts";

export interface SeszatEffectClientOptions extends DirectConnectionOptions {
  readonly creationSource?: OrchestrationV2CreationSource;
  readonly generateId?: () => string;
}

export interface CreateThreadInput {
  /** Await applicationAgents.register on this client before launching a bound conversation. */
  readonly applicationAgentId?: string;
  readonly threadId?: ThreadId;
  readonly commandId?: CommandId;
  readonly title?: string;
  readonly generateTitle?: boolean;
  /** Defaults to null (project-free conversation). */
  readonly projectId?: ProjectId | null;
  /** Pass the user's exact selection, including their default. Omit for automatic standard routing. */
  readonly modelSelection?: NewThreadModelSelection;
  readonly runtimeMode?: RuntimeMode;
  readonly interactionMode?: ProviderInteractionMode;
  readonly creationSource?: OrchestrationV2CreationSource;
  readonly workspaceStrategy?: OrchestrationV2ThreadLaunchWorkspaceStrategy;
  readonly initialMessage?: {
    readonly text: string;
    readonly messageId?: MessageId;
    readonly attachments?: ReadonlyArray<ChatAttachment>;
    readonly context?: OrchestrationMessageContext;
    readonly outputSchema?: Readonly<Record<string, Schema.Json>>;
  };
}

export interface CreateThreadResult {
  readonly threadId: ThreadId;
  readonly commandId: CommandId;
  readonly sequence: number;
  readonly messageId?: MessageId;
  readonly messageSequence?: number;
}

export type MessageDeliveryMode = "auto" | "steer" | "restart" | "queue" | "start";

export interface SendMessageInput {
  readonly text: string;
  readonly commandId?: CommandId;
  readonly messageId?: MessageId;
  readonly attachments?: ReadonlyArray<ChatAttachment>;
  readonly context?: OrchestrationMessageContext;
  readonly titleSeed?: string;
  readonly modelSelection?: ModelSelection;
  readonly delivery?: MessageDeliveryMode;
  readonly targetRunId?: RunId;
  readonly freshContext?: boolean;
  /**
   * Asks the run for a result as data matching this JSON Schema. The message never joins a running
   * turn, except with `delivery: "steer"`: a steer that reaches the running turn ignores the schema
   * (that run keeps its own), and one that starts a new run instead, because the turn already ended
   * or cannot take it yet, asks that run for the result.
   */
  readonly outputSchema?: Readonly<Record<string, Schema.Json>>;
  readonly creationSource?: OrchestrationV2CreationSource;
  readonly retryOnLostAck?: boolean;
}

export interface SendMessageResult {
  readonly threadId: ThreadId;
  readonly commandId: CommandId;
  readonly messageId: MessageId;
  readonly sequence: number;
}

export interface ListThreadsOptions {
  /** Omit to list across all threads including project-free ones; pass `null` for only project-free threads. */
  readonly projectId?: ProjectId | null;
  readonly includeArchived?: boolean;
  readonly includeOlderSettled?: boolean;
  readonly includeSubagents?: boolean;
  readonly limit?: number;
}

export interface WaitForThreadOptions {
  readonly runId?: RunId;
  readonly messageId?: MessageId;
  readonly timeoutMs?: number;
  readonly stopOnPendingRequest?: boolean;
  readonly untilOutput?: boolean;
}

export interface WaitForThreadResult {
  readonly threadId: ThreadId;
  readonly run: OrchestrationV2Run | null;
  readonly status: OrchestrationV2Run["status"] | "idle" | "pending-request";
  readonly projection: OrchestrationV2ThreadProjection;
  readonly latestAssistantMessage: ConversationMessageView | null;
  readonly pendingRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>;
}

export type ReadMessageContextInput = SdkRpcInput<
  typeof ORCHESTRATION_V2_WS_METHODS.getMessageContext
>;

export interface RespondToRequestInput {
  readonly requestId: RuntimeRequestId;
  /** Start a message-mode answer in a new provider session, as on send. Live replies keep their turn. */
  readonly freshContext?: boolean;
  readonly decision?: ProviderApprovalDecision;
  readonly feedback?: string;
  readonly answers?: ProviderUserInputAnswers;
  /**
   * Key uploads by question id. The question's persisted answer keeps the files separate
   * from the answer text. Live questions in application threads accept UTF-8 text files
   * (text/* or .txt, 32 KiB total). A rejected upload leaves the question open.
   */
  readonly attachmentsByQuestionId?: UserInputAttachments;
  readonly commandId?: CommandId;
}

export interface ForkThreadInput {
  readonly targetThreadId?: ThreadId;
  readonly sourcePoint?: OrchestrationV2ThreadForkSourcePoint;
  readonly title?: string;
  readonly sideChat?: boolean;
  readonly commandId?: CommandId;
  readonly creationSource?: OrchestrationV2CreationSource;
}

function latestAssistantMessageFromProjection(
  projection: OrchestrationV2ThreadProjection,
): ConversationMessageView | null {
  const messages = extractConversationMessages(projection);
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    const message = messages[index]!;
    if (message.role === "assistant") return message;
  }
  return null;
}

function findTargetRun(
  projection: OrchestrationV2ThreadProjection,
  options: WaitForThreadOptions,
): OrchestrationV2Run | null {
  if (options.runId !== undefined) {
    return projection.runs.find((run) => run.id === options.runId) ?? null;
  }
  if (options.messageId !== undefined) {
    return projection.runs.find((run) => run.userMessageId === options.messageId) ?? null;
  }
  return projection.runs.length > 0 ? projection.runs[projection.runs.length - 1]! : null;
}

function evaluateWaitCondition(
  projection: OrchestrationV2ThreadProjection,
  options: WaitForThreadOptions,
): WaitForThreadResult | null {
  const pendingRequests = projection.runtimeRequests.filter(
    (request) => request.status === "pending",
  );
  const run = findTargetRun(projection, options);

  if (options.stopOnPendingRequest === true && pendingRequests.length > 0) {
    return {
      threadId: projection.thread.id,
      run,
      status: "pending-request",
      projection,
      latestAssistantMessage: latestAssistantMessageFromProjection(projection),
      pendingRequests,
    };
  }

  if (options.runId !== undefined || options.messageId !== undefined) {
    if (run === null) return null;
    if (options.untilOutput === true && run.output !== undefined) {
      return {
        threadId: projection.thread.id,
        run,
        status: run.status,
        projection,
        latestAssistantMessage: latestAssistantMessageFromProjection(projection),
        pendingRequests,
      };
    }
    if (!isTerminalRunStatus(run.status)) return null;
    if (options.untilOutput === true && run.output === undefined && run.status === "completed") {
      return null;
    }
    return {
      threadId: projection.thread.id,
      run,
      status: run.status,
      projection,
      latestAssistantMessage: latestAssistantMessageFromProjection(projection),
      pendingRequests,
    };
  }

  if (run === null) {
    return {
      threadId: projection.thread.id,
      run: null,
      status: "idle",
      projection,
      latestAssistantMessage: latestAssistantMessageFromProjection(projection),
      pendingRequests,
    };
  }
  if (!isTerminalRunStatus(run.status)) return null;
  return {
    threadId: projection.thread.id,
    run,
    status: run.status,
    projection,
    latestAssistantMessage: latestAssistantMessageFromProjection(projection),
    pendingRequests,
  };
}

export const makeSeszatEffectClient = Effect.fn("SeszatSdk.makeSeszatEffectClient")(function* (
  options: SeszatEffectClientOptions,
) {
  const httpClient = yield* HttpClient.HttpClient;
  const secureRandom = yield* SecureRandom.SecureRandom;
  const connection = yield* makeDirectConnection(options);
  const defaultCreationSource: OrchestrationV2CreationSource = options.creationSource ?? "sdk";

  const nextId = options.generateId
    ? Effect.sync(() => options.generateId!())
    : secureRandom.uuidV4();

  const nextCommandId = (provided?: CommandId) =>
    provided === undefined ? Effect.map(nextId, CommandId.make) : Effect.succeed(provided);
  const nextThreadId = (provided?: ThreadId) =>
    provided === undefined ? Effect.map(nextId, ThreadId.make) : Effect.succeed(provided);
  const nextMessageId = (provided?: MessageId) =>
    provided === undefined ? Effect.map(nextId, MessageId.make) : Effect.succeed(provided);

  const withHttp = <A, E>(effect: Effect.Effect<A, E, HttpClient.HttpClient>) =>
    Effect.provideService(effect, HttpClient.HttpClient, httpClient);

  const getConfig = connection.currentSession.pipe(
    Effect.flatMap((active) => active.currentConfig),
  );

  const subscribeConfig = () =>
    connection.subscribe(WS_METHODS.subscribeServerConfig, {
      omitKeybindings: true,
      workspaceSnapshotsOnDemand: true,
      ...options.serverConfigInput,
    });

  const dispatchCommand = Effect.fn("SeszatSdk.dispatchCommand")(function* (
    command: OrchestrationV2Command,
    retryOnLostAck = false,
  ) {
    const startGeneration = (yield* SubscriptionRef.get(connection.state)).generation;
    const first = yield* connection
      .request(ORCHESTRATION_V2_WS_METHODS.dispatchCommand, command)
      .pipe(Effect.exit);
    if (first._tag === "Success") return first.value;
    if (
      !retryOnLostAck ||
      options.reconnect?.enabled === false ||
      !isLostTransportCause(first.cause)
    ) {
      return yield* Effect.failCause(first.cause);
    }
    const waitNextSession = SubscriptionRef.changes(connection.state).pipe(
      Stream.filter(
        (current) =>
          (current.phase === "connected" && current.generation > startGeneration) ||
          current.phase === "blocked" ||
          current.phase === "closed",
      ),
      Stream.runHead,
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(
              new SeszatConnectionError({
                reason: "closed",
                detail: "Connection closed while retrying command after lost transport.",
              }),
            ),
          onSome: (current) =>
            current.phase === "connected"
              ? Effect.void
              : Effect.fail(
                  current.lastError ??
                    new SeszatConnectionError({
                      reason: current.phase === "closed" ? "closed" : "authentication",
                      detail: `Connection entered ${current.phase} state while retrying command.`,
                    }),
                ),
        }),
      ),
    );
    if (options.connectTimeoutMs === undefined) {
      yield* waitNextSession;
    } else {
      yield* waitNextSession.pipe(
        Effect.timeoutOrElse({
          duration: Duration.millis(options.connectTimeoutMs),
          orElse: () =>
            Effect.fail(
              new SeszatConnectionError({
                reason: "timeout",
                detail: `Timed out after ${options.connectTimeoutMs}ms waiting to reconnect for command retry.`,
              }),
            ),
        }),
      );
    }
    return yield* connection.request(ORCHESTRATION_V2_WS_METHODS.dispatchCommand, command);
  });

  const sendMessage = Effect.fn("SeszatSdk.sendMessage")(function* (
    threadId: ThreadId,
    input: SendMessageInput,
  ) {
    const commandId = yield* nextCommandId(input.commandId);
    const messageId = yield* nextMessageId(input.messageId);
    const requestedMode = input.delivery ?? "auto";
    const dispatchMode =
      requestedMode === "queue"
        ? ({ type: "queue_after_active" } as const)
        : requestedMode === "steer" && input.targetRunId !== undefined
          ? ({ type: "steer_active", targetRunId: input.targetRunId } as const)
          : requestedMode === "restart" && input.targetRunId !== undefined
            ? ({ type: "restart_active", targetRunId: input.targetRunId } as const)
            : ({ type: "start_immediately" } as const);

    const command: Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }> = {
      type: "message.dispatch",
      commandId,
      threadId,
      messageId,
      text: input.text,
      attachments: input.attachments ?? [],
      createdBy: "user",
      creationSource: input.creationSource ?? defaultCreationSource,
      ...(input.context === undefined ? {} : { context: input.context }),
      ...(input.titleSeed === undefined ? {} : { titleSeed: input.titleSeed }),
      ...(input.modelSelection === undefined ? {} : { modelSelection: input.modelSelection }),
      ...(input.freshContext === true ? { freshContext: true } : {}),
      ...(input.outputSchema === undefined ? {} : { outputSchema: input.outputSchema }),
      ...(requestedMode === "auto" || requestedMode === "steer" || requestedMode === "restart"
        ? { deliveryIntent: requestedMode }
        : {}),
      ...(requestedMode === "queue" ? { explicitQueue: true as const } : {}),
      dispatchMode,
    };

    const result = yield* dispatchCommand(command, input.retryOnLostAck ?? true);
    return {
      threadId,
      commandId,
      messageId,
      sequence: result.sequence,
    } satisfies SendMessageResult;
  });

  const createThread = Effect.fn("SeszatSdk.createThread")(function* (
    input: CreateThreadInput = {},
  ) {
    const commandId = yield* nextCommandId(input.commandId);
    const threadId = yield* nextThreadId(input.threadId);
    const config = yield* getConfig;
    const modelSelection = input.modelSelection ?? { complexity: "standard" as const };
    const initialMessage =
      input.initialMessage === undefined
        ? undefined
        : {
            ...input.initialMessage,
            messageId: yield* nextMessageId(input.initialMessage.messageId),
            attachments: input.initialMessage.attachments ?? [],
          };
    const launched = yield* connection.request(ORCHESTRATION_V2_WS_METHODS.launchThread, {
      commandId,
      threadId,
      ...(input.applicationAgentId === undefined
        ? {}
        : { applicationAgentId: input.applicationAgentId }),
      projectId: input.projectId ?? null,
      title: input.title?.trim() || "New thread",
      ...(input.generateTitle === undefined ? {} : { generateTitle: input.generateTitle }),
      modelSelection,
      runtimeMode: input.runtimeMode ?? config.settings.defaultRuntimeMode,
      interactionMode: input.interactionMode ?? "default",
      workspaceStrategy: input.workspaceStrategy ?? { type: "root" },
      creationSource: input.creationSource ?? defaultCreationSource,
      ...(initialMessage === undefined ? {} : { initialMessage }),
    });
    return {
      threadId: launched.threadId,
      commandId,
      sequence: launched.sequence ?? 0,
      ...(initialMessage === undefined ? {} : { messageId: initialMessage.messageId }),
      ...(launched.sequence === undefined || initialMessage === undefined
        ? {}
        : { messageSequence: launched.sequence }),
    } satisfies CreateThreadResult;
  });

  const listThreads = Effect.fn("SeszatSdk.listThreads")(function* (
    listOptions: ListThreadsOptions = {},
  ) {
    const shellQuery: ShellSnapshotQuery = {
      ...(listOptions.includeSubagents !== true ? { omitIdleSubagents: true } : {}),
      ...(listOptions.includeOlderSettled !== true ? { omitOlderSettled: true } : {}),
    };
    const fetchShell = withHttp(
      fetchShellSnapshot({
        httpBaseUrl: connection.httpBaseUrl,
        authState: connection.authState,
        query: shellQuery,
      }),
    );
    const [httpShell, archived] =
      listOptions.includeArchived === true
        ? yield* Effect.all(
            [
              fetchShell,
              connection.request(ORCHESTRATION_V2_WS_METHODS.getArchivedShellSnapshot, {}),
            ],
            { concurrency: 2 },
          )
        : [yield* fetchShell, null] as const;

    const byId = new Map<ThreadId, OrchestrationV2ThreadShell>();
    if (!("resumable" in httpShell)) {
      for (const thread of httpShell.threads) byId.set(thread.id, thread);
      if (listOptions.includeArchived === true) {
        for (const thread of httpShell.archivedThreads) byId.set(thread.id, thread);
      }
      if (listOptions.includeOlderSettled === true && httpShell.olderSettled !== undefined) {
        let cursor: OrchestrationV2OlderSettledCursor | null = {
          settledAt: httpShell.olderSettled.before,
        };
        while (cursor !== null) {
          const page: SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads> =
            yield* connection.request(ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads, {
              before: cursor,
              limit: 50,
              ...(listOptions.projectId != null ? { projectIds: [listOptions.projectId] } : {}),
            });
          for (const thread of page.threads) {
            if (!byId.has(thread.id)) byId.set(thread.id, thread);
          }
          const last = page.threads[page.threads.length - 1];
          cursor =
            page.threads.length === 50 && last?.settledAt != null
              ? { settledAt: DateTime.formatIso(last.settledAt), threadId: last.id }
              : null;
        }
      }
    }

    if (archived !== null) {
      for (const thread of archived.threads) {
        if (!byId.has(thread.id)) byId.set(thread.id, thread);
      }
    }

    let threads = Array.from(byId.values());
    if (listOptions.includeSubagents !== true) {
      threads = threads.filter((thread) => isListedThreadLineage(thread.lineage));
    }
    if (listOptions.projectId !== undefined) {
      threads = threads.filter((thread) => thread.projectId === listOptions.projectId);
    }
    threads.sort(
      (left, right) =>
        DateTime.toEpochMillis(right.updatedAt) - DateTime.toEpochMillis(left.updatedAt),
    );
    return listOptions.limit === undefined ? threads : threads.slice(0, listOptions.limit);
  });

  const readMessageContext = Effect.fn("SeszatSdk.readMessageContext")(function* (
    input: ReadMessageContextInput,
  ): Effect.fn.Return<
    MessageContextResult,
    | SeszatMessageNotFoundError
    | SeszatConnectionError
    | SdkRpcFailure<typeof ORCHESTRATION_V2_WS_METHODS.getMessageContext>
  > {
    const context = yield* connection.request(ORCHESTRATION_V2_WS_METHODS.getMessageContext, input);
    const index =
      context?.messages.findIndex((message) => message.messageId === context.messageId) ?? -1;
    if (context === null || index === -1) {
      return yield* messageNotFoundError({
        threadId: input.threadId,
        ...(input.messageId === undefined ? {} : { messageId: input.messageId }),
        ...(input.turnItemId === undefined ? {} : { turnItemId: input.turnItemId }),
      });
    }
    return {
      thread: context.thread,
      target: context.messages[index]!,
      messages: context.messages,
      before: context.messages.slice(0, index),
      after: context.messages.slice(index + 1),
      targetIndex: context.targetIndex,
      totalMessages: context.totalMessages,
    };
  });

  const waitForThread = Effect.fn("SeszatSdk.waitForThread")(function* (
    threadId: ThreadId,
    waitOptions: WaitForThreadOptions = {},
  ): Effect.fn.Return<
    WaitForThreadResult,
    | SeszatWaitTimeoutError
    | SeszatConnectionError
    | Stream.Error<ReturnType<DirectConnection["subscribeThread"]>>
  > {
    const waitStream = connection
      .subscribeThread(threadId, {
        acceptBoundedSnapshot: true,
        acceptDeferredWork: true,
        acceptCompactTurnItems: true,
        acceptDedupedBodies: true,
        acceptTextDeltas: true,
        acceptPrunedOffWindowMessages: true,
      })
      .pipe(
        Stream.map((update) => {
          if (
            update.state.projection === null ||
            update.item.kind === "text-delta" ||
            update.item.kind === "locations-changed" ||
            update.item.kind === "unknown-event"
          ) {
            return null;
          }
          return evaluateWaitCondition(update.state.projection, waitOptions);
        }),
      Stream.filter((result): result is WaitForThreadResult => result !== null),
      Stream.runHead,
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(
              new SeszatConnectionError({
                reason: "closed",
                detail: `Thread subscription for ${threadId} ended before settling.`,
              }),
            ),
          onSome: Effect.succeed,
        }),
      ),
    );

    if (waitOptions.timeoutMs === undefined) {
      return yield* waitStream;
    }
    return yield* waitStream.pipe(
      Effect.timeoutOrElse({
        duration: Duration.millis(waitOptions.timeoutMs),
        orElse: () =>
          Effect.fail(
            waitTimeoutError({
              threadId,
              ...(waitOptions.runId === undefined ? {} : { runId: waitOptions.runId }),
              timeoutMs: waitOptions.timeoutMs!,
            }),
          ),
      }),
    );
  });

  return {
    connection,
    httpBaseUrl: connection.httpBaseUrl,
    wsBaseUrl: connection.wsBaseUrl,
    state: connection.state,
    connect: connection.connect.pipe(
      Effect.andThen(connection.waitUntilConnected(options.connectTimeoutMs)),
    ),
    disconnect: connection.disconnect,
    reconnect: connection.reconnect,
    close: connection.close,
    probe: connection.probe,
    getConfig,
    previewManagedStorage: (input: StorageCleanupPreviewInput = {}) =>
      Effect.gen(function* () {
        if (!(yield* getConfig).environment.capabilities.managedStorage) return null;
        const preview = yield* connection.request(WS_METHODS.serverPreviewStorageCleanup, {
          ...input,
          includeManagedStorage: true,
        });
        return preview.managedStorage ?? null;
      }),
    subscribeConfig,
    getDescriptor: (timeoutMs?: number) =>
      withHttp(
        fetchEnvironmentDescriptor({
          httpBaseUrl: connection.httpBaseUrl,
          ...(timeoutMs === undefined ? {} : { timeoutMs }),
        }),
      ),
    getSessionState: (timeoutMs?: number) =>
      withHttp(
        getSessionState({
          httpBaseUrl: connection.httpBaseUrl,
          authState: connection.authState,
          ...(timeoutMs === undefined ? {} : { timeoutMs }),
        }),
      ),
    createPairingCredential: (payload?: AuthCreatePairingCredentialInput, timeoutMs?: number) =>
      withHttp(
        createPairingCredential({
          httpBaseUrl: connection.httpBaseUrl,
          authState: connection.authState,
          ...(payload === undefined ? {} : { payload }),
          ...(timeoutMs === undefined ? {} : { timeoutMs }),
        }),
      ),
    rpc: connection.request,
    stream: connection.runStream,
    subscribe: connection.subscribe,
    subscribeDynamic: connection.subscribeDynamic,
    shell: {
      getSnapshot: (query?: ShellSnapshotQuery, timeoutMs?: number) =>
        withHttp(
          fetchShellSnapshot({
            httpBaseUrl: connection.httpBaseUrl,
            authState: connection.authState,
            ...(query === undefined ? {} : { query }),
            ...(timeoutMs === undefined ? {} : { timeoutMs }),
          }),
        ),
      subscribe: connection.subscribeShell,
    },
    threads: {
      list: listThreads,
      listArchived: () =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.getArchivedShellSnapshot, {}),
      listOlderSettled: (
        input: SdkRpcInput<typeof ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads>,
      ) => connection.request(ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads, input),
      get: (threadId: ThreadId) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.getThreadProjection, { threadId }),
      getSnapshot: (
        threadId: ThreadId,
        snapshotOptions?: {
          readonly bounded?: boolean;
          readonly query?: ThreadBoundedSnapshotQuery;
          readonly timeoutMs?: number;
        },
      ) =>
        snapshotOptions?.bounded === true
          ? withHttp(
              fetchThreadBoundedSnapshot({
                httpBaseUrl: connection.httpBaseUrl,
                authState: connection.authState,
                threadId,
                ...(snapshotOptions.query === undefined ? {} : { query: snapshotOptions.query }),
                ...(snapshotOptions.timeoutMs === undefined
                  ? {}
                  : { timeoutMs: snapshotOptions.timeoutMs }),
              }),
            )
          : withHttp(
              fetchThreadSnapshot({
                httpBaseUrl: connection.httpBaseUrl,
                authState: connection.authState,
                threadId,
                ...(snapshotOptions?.timeoutMs === undefined
                  ? {}
                  : { timeoutMs: snapshotOptions.timeoutMs }),
              }),
            ),
      getHistoryPage: (threadId: ThreadId, query: ThreadHistoryPageQuery, timeoutMs?: number) =>
        withHttp(
          fetchThreadHistoryPage({
            httpBaseUrl: connection.httpBaseUrl,
            authState: connection.authState,
            threadId,
            query,
            ...(timeoutMs === undefined ? {} : { timeoutMs }),
          }),
        ),
      getTranscript: (threadId: ThreadId, timeoutMs?: number) =>
        withHttp(
          fetchThreadTranscript({
            httpBaseUrl: connection.httpBaseUrl,
            authState: connection.authState,
            threadId,
            ...(timeoutMs === undefined ? {} : { timeoutMs }),
          }),
        ),
      getTurnItem: (threadId: ThreadId, itemId: TurnItemId, revision?: string) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.getTurnItem, {
          threadId,
          itemId,
          ...(revision === undefined ? {} : { revision }),
        }),
      getFamily: (threadId: ThreadId) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.getThreadFamily, { threadId }),
      getTitles: (threadIds: ReadonlyArray<ThreadId>) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.getThreadTitles, { threadIds }),
      getLinkMetadata: (threadIds: ReadonlyArray<ThreadId>) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.getThreadLinkMetadata, { threadIds }),
      getTurnUsage: (input: SdkRpcInput<typeof ORCHESTRATION_V2_WS_METHODS.getThreadTurnUsage>) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.getThreadTurnUsage, input),
      create: createThread,
      send: sendMessage,
      wait: waitForThread,
      subscribe: connection.subscribeThread,
      search: (input: OrchestrationV2SearchThreadsInput) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.searchThreads, input),
      searchInThread: (input: OrchestrationV2SearchThreadInput) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.searchThread, input),
      subscribeSearchInThread: (input: OrchestrationV2SearchThreadInput) =>
        connection.subscribe(ORCHESTRATION_V2_WS_METHODS.searchThreadStream, input),
      readMessageContext,
      dispatch: dispatchCommand,
      stop: (
        threadId: ThreadId,
        stopOptions?: {
          readonly reason?: string;
          readonly stopDelegatedTasks?: boolean;
          readonly commandId?: CommandId;
        },
      ) =>
        nextCommandId(stopOptions?.commandId).pipe(
          Effect.flatMap((commandId) =>
            dispatchCommand({
              type: "thread.stop",
              commandId,
              threadId,
              ...(stopOptions?.reason === undefined ? {} : { reason: stopOptions.reason }),
              ...(stopOptions?.stopDelegatedTasks === undefined
                ? {}
                : { stopDelegatedTasks: stopOptions.stopDelegatedTasks }),
            }),
          ),
        ),
      interruptRun: (
        threadId: ThreadId,
        runId: RunId,
        interruptOptions?: {
          readonly reason?: string;
          readonly holdQueue?: boolean;
          readonly commandId?: CommandId;
        },
      ) =>
        nextCommandId(interruptOptions?.commandId).pipe(
          Effect.flatMap((commandId) =>
            dispatchCommand({
              type: "run.interrupt",
              commandId,
              threadId,
              runId,
              ...(interruptOptions?.reason === undefined
                ? {}
                : { reason: interruptOptions.reason }),
              ...(interruptOptions?.holdQueue === undefined
                ? {}
                : { holdQueue: interruptOptions.holdQueue }),
            }),
          ),
        ),
      forceStop: (threadId: ThreadId, runId?: RunId) =>
        connection.request(ORCHESTRATION_V2_WS_METHODS.forceStopThread, {
          threadId,
          ...(runId === undefined ? {} : { runId }),
        }),
      respondToRequest: (threadId: ThreadId, input: RespondToRequestInput) =>
        nextCommandId(input.commandId).pipe(
          Effect.flatMap((commandId) =>
            dispatchCommand({
              type: "runtime-request.respond",
              commandId,
              threadId,
              requestId: input.requestId,
              ...(input.freshContext === true ? { freshContext: true } : {}),
              ...(input.decision === undefined ? {} : { decision: input.decision }),
              ...(input.feedback === undefined ? {} : { feedback: input.feedback }),
              ...(input.answers === undefined ? {} : { answers: input.answers }),
              ...(input.attachmentsByQuestionId === undefined
                ? {}
                : { attachmentsByQuestionId: input.attachmentsByQuestionId }),
            }),
          ),
        ),
      dismissUserInput: (threadId: ThreadId, requestId: RuntimeRequestId, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "thread.user-input.dismiss",
              commandId: id,
              threadId,
              requestId,
            }),
          ),
        ),
      archive: (threadId: ThreadId, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({ type: "thread.archive", commandId: id, threadId }),
          ),
        ),
      unarchive: (threadId: ThreadId, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({ type: "thread.unarchive", commandId: id, threadId }),
          ),
        ),
      react: (
        threadId: ThreadId,
        itemId: TurnItemId,
        reaction: ReactionEmoji | null,
        commandId?: CommandId,
      ) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "thread.message.react",
              commandId: id,
              threadId,
              itemId,
              reaction,
            }),
          ),
        ),
      settle: (threadId: ThreadId, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({ type: "thread.settle", commandId: id, threadId }),
          ),
        ),
      unsettle: (threadId: ThreadId, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "thread.unsettle",
              commandId: id,
              threadId,
              reason: "user",
            }),
          ),
        ),
      delete: (
        threadId: ThreadId,
        deleteOptions?: {
          readonly onlyIfUnused?: boolean;
          readonly deleteFiles?: boolean;
          readonly commandId?: CommandId;
        },
      ) =>
        nextCommandId(deleteOptions?.commandId).pipe(
          Effect.flatMap((commandId) =>
            dispatchCommand({
              type: "thread.delete",
              commandId,
              threadId,
              ...(deleteOptions?.onlyIfUnused === undefined
                ? {}
                : { onlyIfUnused: deleteOptions.onlyIfUnused }),
              ...(deleteOptions?.deleteFiles === undefined
                ? {}
                : { deleteFiles: deleteOptions.deleteFiles }),
            }),
          ),
        ),
      rename: (threadId: ThreadId, title: string, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "thread.metadata.update",
              commandId: id,
              threadId,
              title,
            }),
          ),
        ),
      setRuntimeMode: (threadId: ThreadId, runtimeMode: RuntimeMode, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "thread.runtime-mode.set",
              commandId: id,
              threadId,
              runtimeMode,
            }),
          ),
        ),
      setInteractionMode: (
        threadId: ThreadId,
        interactionMode: ProviderInteractionMode,
        commandId?: CommandId,
      ) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "thread.interaction-mode.set",
              commandId: id,
              threadId,
              interactionMode,
            }),
          ),
        ),
      setModelSelection: (
        threadId: ThreadId,
        modelSelection: ModelSelection,
        commandId?: CommandId,
      ) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "thread.model-selection.set",
              commandId: id,
              threadId,
              modelSelection,
            }),
          ),
        ),
      fork: Effect.fn("SeszatSdk.forkThread")(function* (
        sourceThreadId: ThreadId,
        forkInput: ForkThreadInput = {},
      ) {
        const commandId = yield* nextCommandId(forkInput.commandId);
        const targetThreadId = yield* nextThreadId(forkInput.targetThreadId);
        const result = yield* dispatchCommand({
          type: "thread.fork",
          commandId,
          sourceThreadId,
          targetThreadId,
          sourcePoint: forkInput.sourcePoint ?? { type: "latest_stable" },
          ...(forkInput.title === undefined ? {} : { title: forkInput.title }),
          ...(forkInput.sideChat === undefined ? {} : { sideChat: forkInput.sideChat }),
          createdBy: "user",
          creationSource: forkInput.creationSource ?? defaultCreationSource,
        });
        return { threadId: targetThreadId, commandId, sequence: result.sequence };
      }),
      cancelQueuedRun: (threadId: ThreadId, runId: RunId, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({ type: "queued-run.cancel", commandId: id, threadId, runId }),
          ),
        ),
      resumeQueue: (
        threadId: ThreadId,
        expectedHeldRunIds?: ReadonlyArray<RunId>,
        commandId?: CommandId,
      ) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            dispatchCommand({
              type: "queue.resume",
              commandId: id,
              threadId,
              ...(expectedHeldRunIds === undefined ? {} : { expectedHeldRunIds }),
            }),
          ),
        ),
    },
    locations: {
      read: (threadId: ThreadId) =>
        connection.request(WS_METHODS.conversationLocationsRead, { threadId }),
      change: (input: ConversationLocationChangeInput) =>
        connection.request(WS_METHODS.conversationLocationsChange, input),
      retry: (threadId: ThreadId, commandId?: CommandId) =>
        nextCommandId(commandId).pipe(
          Effect.flatMap((id) =>
            connection.request(WS_METHODS.conversationLocationsRetry, {
              threadId,
              commandId: id,
            }),
          ),
        ),
    },
  };
});

export type SeszatEffectClient = Effect.Success<ReturnType<typeof makeSeszatEffectClient>>;

export interface SeszatClientOptions extends Omit<SeszatEffectClientOptions, "httpBaseUrl"> {
  /** Base HTTP(S) or WS(S) URL of the Seszat host (e.g. `http://127.0.0.1:3773`). */
  readonly url: string;
  /** Optional fetch implementation (defaults lazily to globalThis.fetch). */
  readonly fetch?: typeof globalThis.fetch;
  /** Optional WebSocket constructor (defaults lazily to globalThis.WebSocket). */
  readonly webSocketConstructor?: Socket.WebSocketConstructor["Service"];
}

export interface PairDirectHostOptions extends DirectPairingInput {
  readonly expectedEnvironmentId?: EnvironmentId;
  readonly clientMetadata?: DirectConnectionOptions["clientMetadata"];
  readonly dpopSigner?: DpopSigner;
  readonly timeoutMs?: number;
  readonly fetch?: typeof globalThis.fetch;
}

export async function pairDirectHost(
  options: PairDirectHostOptions,
): Promise<PairedDirectConnection> {
  const { fetch: fetchFn, ...pairingOptions } = options;
  return Effect.runPromise(
    pairDirect({
      ...(pairingOptions.pairingUrl === undefined ? {} : { pairingUrl: pairingOptions.pairingUrl }),
      ...(pairingOptions.host === undefined ? {} : { host: pairingOptions.host }),
      ...(pairingOptions.pairingCode === undefined
        ? {}
        : { pairingCode: pairingOptions.pairingCode }),
      ...(pairingOptions.expectedEnvironmentId === undefined
        ? {}
        : { expectedEnvironmentId: pairingOptions.expectedEnvironmentId }),
      ...(pairingOptions.clientMetadata === undefined
        ? {}
        : { clientMetadata: pairingOptions.clientMetadata }),
      ...(pairingOptions.dpopSigner === undefined ? {} : { dpopSigner: pairingOptions.dpopSigner }),
      ...(pairingOptions.timeoutMs === undefined ? {} : { timeoutMs: pairingOptions.timeoutMs }),
    }).pipe(Effect.provide(layerHttpClient(fetchFn))),
  );
}

function streamToAsyncIterable<A, E, R>(
  runtime: ManagedRuntime.ManagedRuntime<R, never>,
  stream: Stream.Stream<A, E, R>,
  signal?: AbortSignal,
): AsyncIterable<A> {
  return {
    [Symbol.asyncIterator]() {
      let scope: Scope.Closeable | null = null;
      let pull: Pull.Pull<ReadonlyArray<A>, E, void, never> | null = null;
      let buffer: Array<A> = [];
      let index = 0;
      let done = false;

      const close = async () => {
        if (done) return;
        done = true;
        if (scope !== null) {
          const activeScope = scope;
          scope = null;
          await runtime.runPromise(Scope.close(activeScope, Exit.void));
        }
      };

      const onAbort = () => {
        void close();
      };
      if (signal !== undefined) {
        if (signal.aborted) {
          done = true;
        } else {
          signal.addEventListener("abort", onAbort, { once: true });
        }
      }

      return {
        async next(): Promise<IteratorResult<A>> {
          if (done) return { done: true, value: undefined };
          while (index >= buffer.length) {
            if (pull === null) {
              const opened = await runtime.runPromise(
                Effect.gen(function* () {
                  const s = yield* Scope.make();
                  const p = yield* Stream.toPull(stream).pipe(
                    Effect.provideService(Scope.Scope, s),
                  );
                  return { s, p };
                }),
              );
              scope = opened.s;
              pull = opened.p;
            }
            const activePull = pull;
            const nextBatch = await runtime.runPromise(Effect.result(activePull));
            if (Result.isFailure(nextBatch)) {
              signal?.removeEventListener("abort", onAbort);
              await close();
              if (Cause.isDone(nextBatch.failure)) {
                return { done: true, value: undefined };
              }
              throw nextBatch.failure;
            }
            buffer = [...nextBatch.success];
            index = 0;
          }
          const value = buffer[index++]!;
          return { done: false, value };
        },
        async return(): Promise<IteratorResult<A>> {
          signal?.removeEventListener("abort", onAbort);
          await close();
          return { done: true, value: undefined };
        },
      };
    },
  };
}

export type ApplicationToolCall = Omit<Extract<ApplicationAgentEvent, { type: "call" }>, "type"> & {
  readonly signal: AbortSignal;
};
/** Closing the registration disconnects tools and leaves the thread bound. */
export interface ApplicationAgentRegistration {
  readonly bind: (threadId: ThreadId) => Promise<void>;
  /** The event ID is unique within this thread. A retry must send the same text. */
  readonly notify: (
    threadId: ThreadId,
    event: { readonly eventId: string; readonly text: string },
  ) => Promise<void>;
  /**
   * Starts an event turn on a bound thread. The model gets `text`; the conversation gets no
   * message, and the turn's own text, reasoning and tool activity are never kept. The turn waits
   * for a running turn, and a message sent meanwhile waits for it. Every callback of the turn
   * carries `event`. The same event ID starts nothing new; different text for it fails. `kind`
   * is the application's label (up to 64 letters, digits, `_` or `-`). As on a send,
   * `freshContext: true` starts a new provider session without the previous context.
   */
  readonly startEventTurn: (
    threadId: ThreadId,
    event: {
      readonly eventId: string;
      readonly kind: string;
      readonly text: string;
      readonly freshContext?: boolean;
    },
  ) => Promise<void>;
  /**
   * Posts the agent's assistant message for the event, from a tool call of that event's running
   * turn. One message per event, shared with `notify`. The same text again succeeds without
   * posting, even after the turn ended or the thread was archived; different text always fails.
   */
  readonly say: (
    threadId: ThreadId,
    message: { readonly eventId: string; readonly text: string },
  ) => Promise<void>;
  readonly close: () => Promise<void>;
}

export interface OwnerLibrarySkillSummary {
  readonly name: string;
  readonly purpose: string;
  readonly invocation?: "auto" | "explicit";
}

export interface OwnerLibrarySnapshot {
  readonly revision: string;
  readonly rules: string;
  readonly skills: ReadonlyArray<OwnerLibrarySkillSummary>;
}

export interface OwnerLibraryEditRequest {
  readonly action: "save" | "remove" | "list";
  readonly kind?: "instruction" | "skill";
  readonly name?: string;
  readonly purpose?: string;
  readonly instructions?: string;
  readonly forRoles?: GuidanceForRoles;
  readonly reason?: string;
  readonly threadId: ThreadId;
  readonly runId: string;
  readonly userMessageId: string;
  readonly userMessageText: string;
}

export interface OwnerLibraryHandlers {
  readonly snapshot: (input: {
    readonly driver: string;
    readonly instanceId: ProviderInstanceId;
    readonly threadId: ThreadId;
    readonly isSubagent: boolean;
    readonly signal: AbortSignal;
  }) => Promise<OwnerLibrarySnapshot | null> | OwnerLibrarySnapshot | null;
  readonly readSkill: (input: {
    readonly revision: string;
    readonly skill: string;
    readonly path?: string;
    readonly driver: string;
    readonly instanceId: ProviderInstanceId;
    readonly threadId: ThreadId;
    readonly isSubagent: boolean;
    readonly signal: AbortSignal;
  }) => Promise<string> | string;
  readonly editGuidance?: (
    input: OwnerLibraryEditRequest & { readonly signal: AbortSignal },
  ) => Promise<Schema.Json> | Schema.Json;
}

export interface OwnerLibraryRegistration {
  readonly close: () => Promise<void>;
}

export interface SeszatClient {
  readonly ownerLibrary: {
    /**
     * Registers the authenticated owner's unified Rules & Skills library for this host.
     * Supplies compiled worker rules + skill catalog snapshots, on-demand `read_skill` file reads
     * against a turn-pinned revision, and symmetric `edit_guidance` handling.
     */
    readonly register: (handlers: OwnerLibraryHandlers) => Promise<OwnerLibraryRegistration>;
  };
  readonly applicationAgents: {
    /**
     * Requires orchestration:read and orchestration:operate; wait for acknowledgement before creating
     * a thread. Pass a stable private 32-byte hex `installationKey` to survive credential rotation,
     * and authorize side effects inside the handler using the supplied IDs and abort signal.
     * With turnContext set, handle seszat_turn_context privately for the routed driver, instanceId
     * and sessionState ("fresh" | "warm"). Return a string or `{ context?, messageTail? }` for
     * application context (warm tails are capped at 2 KiB), or work entries and on-demand
     * seszat_read_skill results. Set `idleTimeoutMs` to configure the warm in-memory session lifetime.
     * A call with `event` belongs to an event turn (see `startEventTurn`); without it, to a
     * person's message.
     */
    readonly register: (
      agent: ApplicationAgent & { readonly installationKey?: string },
      handle: (call: ApplicationToolCall) => Promise<Schema.Json> | Schema.Json,
    ) => Promise<ApplicationAgentRegistration>;
  };
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly connect: () => Promise<void>;
  readonly disconnect: () => Promise<void>;
  readonly reconnect: () => Promise<void>;
  readonly probe: () => Promise<void>;
  readonly close: () => Promise<void>;
  readonly [Symbol.asyncDispose]: () => Promise<void>;
  readonly getState: () => Promise<ConnectionState>;
  readonly subscribeState: (signal?: AbortSignal) => AsyncIterable<ConnectionState>;
  readonly getConfig: () => Promise<ServerConfig>;
  readonly previewManagedStorage: (
    input?: StorageCleanupPreviewInput,
  ) => Promise<ManagedStoragePreview | null>;
  readonly subscribeConfig: (
    signal?: AbortSignal,
  ) => AsyncIterable<SdkRpcStreamValue<typeof WS_METHODS.subscribeServerConfig>>;
  readonly getDescriptor: (
    timeoutMs?: number,
  ) => Promise<Effect.Success<ReturnType<SeszatEffectClient["getDescriptor"]>>>;
  readonly getSessionState: (
    timeoutMs?: number,
  ) => Promise<Effect.Success<ReturnType<SeszatEffectClient["getSessionState"]>>>;
  readonly createPairingCredential: (
    payload?: AuthCreatePairingCredentialInput,
    timeoutMs?: number,
  ) => Promise<Effect.Success<ReturnType<SeszatEffectClient["createPairingCredential"]>>>;
  readonly rpc: <TTag extends SdkUnaryRpcTag>(
    tag: TTag,
    input: SdkRpcInput<TTag>,
    signal?: AbortSignal,
  ) => Promise<SdkRpcSuccess<TTag>>;
  readonly stream: <TTag extends SdkStreamCommandRpcTag>(
    tag: TTag,
    input: SdkRpcInput<TTag>,
    signal?: AbortSignal,
  ) => AsyncIterable<SdkRpcStreamValue<TTag>>;
  readonly subscribe: <TTag extends SdkSubscriptionRpcTag>(
    tag: TTag,
    input: SdkRpcInput<TTag>,
    options?: DurableSubscriptionOptions<TTag> & { readonly signal?: AbortSignal },
  ) => AsyncIterable<SdkRpcStreamValue<TTag>>;
  readonly shell: {
    readonly getSnapshot: (
      query?: ShellSnapshotQuery,
      timeoutMs?: number,
    ) => Promise<Effect.Success<ReturnType<SeszatEffectClient["shell"]["getSnapshot"]>>>;
    readonly subscribe: (
      options?: ResyncingShellSubscriptionOptions & { readonly signal?: AbortSignal },
    ) => AsyncIterable<ResyncingShellUpdate>;
  };
  readonly threads: {
    readonly list: (
      options?: ListThreadsOptions,
    ) => Promise<ReadonlyArray<OrchestrationV2ThreadShell>>;
    readonly listArchived: () => Promise<
      SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getArchivedShellSnapshot>
    >;
    readonly listOlderSettled: (
      input: SdkRpcInput<typeof ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads>,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads>>;
    readonly get: (threadId: ThreadId) => Promise<OrchestrationV2ThreadProjection>;
    readonly getSnapshot: (
      threadId: ThreadId,
      options?: {
        readonly bounded?: boolean;
        readonly query?: ThreadBoundedSnapshotQuery;
        readonly timeoutMs?: number;
      },
    ) => Promise<Effect.Success<ReturnType<SeszatEffectClient["threads"]["getSnapshot"]>>>;
    readonly getHistoryPage: (
      threadId: ThreadId,
      query: ThreadHistoryPageQuery,
      timeoutMs?: number,
    ) => Promise<Effect.Success<ReturnType<SeszatEffectClient["threads"]["getHistoryPage"]>>>;
    readonly getTranscript: (
      threadId: ThreadId,
      timeoutMs?: number,
    ) => Promise<Effect.Success<ReturnType<SeszatEffectClient["threads"]["getTranscript"]>>>;
    readonly getTurnItem: (
      threadId: ThreadId,
      itemId: TurnItemId,
      revision?: string,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getTurnItem>>;
    readonly getFamily: (
      threadId: ThreadId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getThreadFamily>>;
    readonly getTitles: (
      threadIds: ReadonlyArray<ThreadId>,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getThreadTitles>>;
    readonly getLinkMetadata: (
      threadIds: ReadonlyArray<ThreadId>,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getThreadLinkMetadata>>;
    readonly getTurnUsage: (
      input: SdkRpcInput<typeof ORCHESTRATION_V2_WS_METHODS.getThreadTurnUsage>,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.getThreadTurnUsage>>;
    readonly create: (input?: CreateThreadInput) => Promise<CreateThreadResult>;
    readonly send: (threadId: ThreadId, input: SendMessageInput) => Promise<SendMessageResult>;
    readonly wait: (
      threadId: ThreadId,
      options?: WaitForThreadOptions & { readonly signal?: AbortSignal },
    ) => Promise<WaitForThreadResult>;
    readonly subscribe: (
      threadId: ThreadId,
      options?: ResyncingThreadSubscriptionOptions & { readonly signal?: AbortSignal },
    ) => AsyncIterable<ResyncingThreadUpdate>;
    readonly search: (
      input: OrchestrationV2SearchThreadsInput,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.searchThreads>>;
    readonly searchInThread: (
      input: OrchestrationV2SearchThreadInput,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.searchThread>>;
    readonly subscribeSearchInThread: (
      input: OrchestrationV2SearchThreadInput,
      signal?: AbortSignal,
    ) => AsyncIterable<SdkRpcStreamValue<typeof ORCHESTRATION_V2_WS_METHODS.searchThreadStream>>;
    readonly readMessageContext: (input: ReadMessageContextInput) => Promise<MessageContextResult>;
    readonly dispatch: (
      command: OrchestrationV2Command,
      retryOnLostAck?: boolean,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly stop: (
      threadId: ThreadId,
      options?: {
        readonly reason?: string;
        readonly stopDelegatedTasks?: boolean;
        readonly commandId?: CommandId;
      },
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly interruptRun: (
      threadId: ThreadId,
      runId: RunId,
      options?: {
        readonly reason?: string;
        readonly holdQueue?: boolean;
        readonly commandId?: CommandId;
      },
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly forceStop: (
      threadId: ThreadId,
      runId?: RunId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.forceStopThread>>;
    readonly respondToRequest: (
      threadId: ThreadId,
      input: RespondToRequestInput,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly dismissUserInput: (
      threadId: ThreadId,
      requestId: RuntimeRequestId,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly archive: (
      threadId: ThreadId,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly unarchive: (
      threadId: ThreadId,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly react: (
      threadId: ThreadId,
      itemId: TurnItemId,
      reaction: ReactionEmoji | null,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly settle: (
      threadId: ThreadId,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly unsettle: (
      threadId: ThreadId,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly delete: (
      threadId: ThreadId,
      options?: { readonly onlyIfUnused?: boolean; readonly commandId?: CommandId },
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly rename: (
      threadId: ThreadId,
      title: string,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly setRuntimeMode: (
      threadId: ThreadId,
      runtimeMode: RuntimeMode,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly setInteractionMode: (
      threadId: ThreadId,
      interactionMode: ProviderInteractionMode,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly setModelSelection: (
      threadId: ThreadId,
      modelSelection: ModelSelection,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly fork: (
      sourceThreadId: ThreadId,
      input?: ForkThreadInput,
    ) => Promise<{
      readonly threadId: ThreadId;
      readonly commandId: CommandId;
      readonly sequence: number;
    }>;
    readonly cancelQueuedRun: (
      threadId: ThreadId,
      runId: RunId,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
    readonly resumeQueue: (
      threadId: ThreadId,
      expectedHeldRunIds?: ReadonlyArray<RunId>,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof ORCHESTRATION_V2_WS_METHODS.dispatchCommand>>;
  };
  readonly locations: {
    readonly read: (
      threadId: ThreadId,
    ) => Promise<SdkRpcSuccess<typeof WS_METHODS.conversationLocationsRead>>;
    readonly change: (
      input: ConversationLocationChangeInput,
    ) => Promise<SdkRpcSuccess<typeof WS_METHODS.conversationLocationsChange>>;
    readonly retry: (
      threadId: ThreadId,
      commandId?: CommandId,
    ) => Promise<SdkRpcSuccess<typeof WS_METHODS.conversationLocationsRetry>>;
  };
}

export function createSeszatClient(options: SeszatClientOptions): SeszatClient {
  const { url, fetch: fetchFn, webSocketConstructor, ...rest } = options;
  const socketLayer =
    webSocketConstructor === undefined
      ? Socket.layerWebSocketConstructorGlobal
      : Layer.succeed(Socket.WebSocketConstructor, webSocketConstructor);
  const baseLayer = Layer.mergeAll(
    layerHttpClient(fetchFn),
    socketLayer,
    SecureRandom.layerWebCrypto,
  );
  const runtime = ManagedRuntime.make(baseLayer);

  let clientScope: Scope.Closeable | null = null;
  let effectClientPromise: Promise<SeszatEffectClient> | null = null;
  let disposed = false;

  const ensureClient = (): Promise<SeszatEffectClient> => {
    if (disposed) {
      return Promise.reject(
        new SeszatConnectionError({ reason: "closed", detail: "Seszat client is closed." }),
      );
    }
    if (effectClientPromise === null) {
      effectClientPromise = runtime.runPromise(
        Effect.gen(function* () {
          const scope = yield* Scope.make();
          clientScope = scope;
          return yield* makeSeszatEffectClient({
            ...rest,
            httpBaseUrl: url,
          }).pipe(Effect.provideService(Scope.Scope, scope));
        }),
      );
    }
    return effectClientPromise;
  };

  const run = async <A, E>(
    fn: (client: SeszatEffectClient) => Effect.Effect<A, E, never>,
  ): Promise<A> => {
    const client = await ensureClient();
    return runtime.runPromise(fn(client));
  };

  const runWithAbort = async <A, E>(
    fn: (client: SeszatEffectClient) => Effect.Effect<A, E, never>,
    signal?: AbortSignal,
  ): Promise<A> => {
    const client = await ensureClient();
    if (signal === undefined) {
      return runtime.runPromise(fn(client));
    }
    return runtime.runPromise(
      Effect.gen(function* () {
        if (signal.aborted) {
          return yield* new SeszatConnectionError({
            reason: "closed",
            detail: "Operation aborted.",
          });
        }
        const fiber = yield* Effect.forkChild(fn(client));
        const onAbort = () => {
          void runtime.runPromise(Fiber.interrupt(fiber));
        };
        signal.addEventListener("abort", onAbort, { once: true });
        return yield* Fiber.join(fiber).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              signal.removeEventListener("abort", onAbort);
            }),
          ),
        );
      }),
    );
  };

  const lazyStream = <A, E>(
    make: (client: SeszatEffectClient) => Stream.Stream<A, E, never>,
    signal?: AbortSignal,
  ): AsyncIterable<A> =>
    streamToAsyncIterable(
      runtime,
      Stream.unwrap(Effect.promise(ensureClient).pipe(Effect.map(make))),
      signal,
    );

  const registrations = new Map<
    string,
    { registration: ApplicationAgentRegistration; ready: Promise<void> }
  >();
  const register: SeszatClient["applicationAgents"]["register"] = async (agent, handle) => {
    const { installationKey, ...definition } = agent;
    const { agentId } = definition;
    if (registrations.has(agentId))
      throw new Error("This application agent is already registered.");
    if (installationKey !== undefined && !/^[a-f0-9]{64}$/i.test(installationKey))
      throw new Error("Expected a 32-byte hexadecimal installation key.");
    const controller = new AbortController();
    const calls = new Map<string, AbortController>();
    const cancelCalls = () => {
      for (const call of calls.values()) call.abort();
      calls.clear();
    };
    const command = (input: ApplicationAgentCommand) =>
      runWithAbort(
        (client) => client.rpc(ORCHESTRATION_V2_WS_METHODS.applicationAgentCommand, input),
        controller.signal,
      );
    const ready = Promise.withResolvers<void>();
    const respond = async (event: Extract<ApplicationAgentEvent, { type: "call" }>) => {
      const { callId } = event;
      const call = new AbortController();
      calls.set(callId, call);
      let result: Extract<ApplicationAgentCommand, { type: "result" }>["result"];
      try {
        result = { ok: true, value: await handle({ ...event, signal: call.signal }) };
      } catch (error) {
        result = {
          ok: false,
          error: error instanceof Error ? error.message : "Application tool failed.",
        };
      }
      if (call.signal.aborted) return;
      calls.delete(callId);
      await command({ type: "result", agentId, callId, result });
    };
    const subscription = runWithAbort(
      (client) =>
        client
          .subscribe(ORCHESTRATION_V2_WS_METHODS.registerApplicationAgent, {
            ...definition,
            ...(installationKey === undefined
              ? {}
              : { installationKey: Redacted.make(installationKey) }),
          })
          .pipe(
            Stream.runForEach((event) =>
              Effect.sync(() => {
                if (event.type === "ready") {
                  cancelCalls();
                  if (event.turnContext !== definition.turnContext) {
                    ready.reject(
                      new Error("The server did not accept the private context callback."),
                    );
                    controller.abort();
                    return;
                  }
                  ready.resolve();
                } else if (event.type === "cancel") {
                  calls.get(event.callId)?.abort();
                  calls.delete(event.callId);
                } else {
                  // The run may have ended in the interval between a callback and its reply.
                  void respond(event).catch(() => calls.delete(event.callId));
                }
              }),
            ),
            Effect.raceFirst(
              SubscriptionRef.changes(client.state).pipe(
                Stream.runForEach((state) =>
                  Effect.sync(() => {
                    if (state.phase !== "connected") cancelCalls();
                  }),
                ),
              ),
            ),
          ),
      controller.signal,
    );
    const registration: ApplicationAgentRegistration = {
      bind: (threadId) => command({ type: "bind", agentId, threadId }),
      notify: (threadId, { eventId, text }) =>
        command({ type: "notify", agentId, threadId, eventId, text }),
      startEventTurn: (threadId, { eventId, kind, text, freshContext }) =>
        command({
          type: "event",
          agentId,
          threadId,
          eventId,
          kind,
          text,
          ...(freshContext === true ? { freshContext: true } : {}),
        }),
      say: (threadId, { eventId, text }) =>
        command({ type: "say", agentId, threadId, eventId, text }),
      close: async () => {
        controller.abort();
        await settled;
      },
    };
    registrations.set(agentId, { registration, ready: ready.promise });
    const settled = subscription
      .catch((error) => ready.reject(error))
      .finally(() => {
        ready.reject(new Error("Application agent registration closed."));
        registrations.delete(agentId);
        controller.abort();
        cancelCalls();
      });
    const timeout = AbortSignal.timeout(15000);
    const onTimeout = () =>
      ready.reject(new Error("The server did not acknowledge application agent registration."));
    timeout.addEventListener("abort", onTimeout);
    try {
      await ready.promise;
      return registration;
    } catch (error) {
      await registration.close();
      throw error;
    } finally {
      timeout.removeEventListener("abort", onTimeout);
    }
  };

  const close = async (): Promise<void> => {
    if (disposed) return;
    disposed = true;
    await Promise.all([...registrations.values()].map(({ registration }) => registration.close()));
    const scope = clientScope;
    clientScope = null;
    if (scope !== null) {
      await runtime.runPromise(Scope.close(scope, Exit.void));
    }
    await runtime.dispose();
  };

  const initialHttpUrl = url.trim();
  const httpBaseUrl = new URL(
    /^[a-zA-Z][a-zA-Z\d+-]*:\/\//.test(initialHttpUrl)
      ? initialHttpUrl
      : `http://${initialHttpUrl}`,
  );
  if (httpBaseUrl.protocol === "ws:") httpBaseUrl.protocol = "http:";
  if (httpBaseUrl.protocol === "wss:") httpBaseUrl.protocol = "https:";
  httpBaseUrl.pathname = "/";
  httpBaseUrl.search = "";
  httpBaseUrl.hash = "";
  const wsUrl = new URL(rest.wsBaseUrl ?? httpBaseUrl.toString());
  wsUrl.protocol = wsUrl.protocol === "https:" || wsUrl.protocol === "wss:" ? "wss:" : "ws:";
  wsUrl.pathname = "/";
  wsUrl.search = "";
  wsUrl.hash = "";

  const registerOwnerLibrary: SeszatClient["ownerLibrary"]["register"] = async (handlers) => {
    const registration = await register(
      {
        agentId: "seszat-owner-library",
        instructions: "Owner Rules & Skills",
        tools: [],
        turnContext: "owner",
      },
      async (call) => {
        const args = call.arguments as Record<string, unknown>;
        if (call.name === "seszat_owner_snapshot") {
          const snapshot = await handlers.snapshot({
            driver: String(args.driver ?? ""),
            instanceId: String(args.instanceId ?? "") as ProviderInstanceId,
            threadId: call.threadId,
            isSubagent: args.isSubagent === true,
            signal: call.signal,
          });
          return (snapshot ?? null) as unknown as Schema.Json;
        }
        if (call.name === "seszat_read_skill") {
          return await handlers.readSkill({
            revision: String(args.revision ?? ""),
            skill: String(args.skill ?? ""),
            ...(typeof args.path === "string" ? { path: args.path } : {}),
            driver: String(args.driver ?? ""),
            instanceId: String(args.instanceId ?? "") as ProviderInstanceId,
            threadId: call.threadId,
            isSubagent: args.isSubagent === true,
            signal: call.signal,
          });
        }
        if (call.name === "seszat_edit_guidance") {
          if (!handlers.editGuidance) throw new Error("Guidance editing is unavailable.");
          return await handlers.editGuidance({
            action: args.action as OwnerLibraryEditRequest["action"],
            ...(args.kind === "instruction" || args.kind === "skill" ? { kind: args.kind } : {}),
            ...(typeof args.name === "string" ? { name: args.name } : {}),
            ...(typeof args.purpose === "string" ? { purpose: args.purpose } : {}),
            ...(typeof args.instructions === "string" ? { instructions: args.instructions } : {}),
            ...(args.forRoles === undefined ? {} : { forRoles: args.forRoles as GuidanceForRoles }),
            ...(typeof args.reason === "string" ? { reason: args.reason } : {}),
            threadId: call.threadId,
            runId: call.runId,
            userMessageId: call.userMessageId,
            userMessageText: String(args.userMessageText ?? ""),
            signal: call.signal,
          });
        }
        throw new Error(`Unsupported owner library callback: ${call.name}`);
      },
    );
    return { close: registration.close };
  };

  return {
    ownerLibrary: { register: registerOwnerLibrary },
    applicationAgents: { register },
    httpBaseUrl: httpBaseUrl.toString(),
    wsBaseUrl: wsUrl.toString(),
    connect: () => run((client) => client.connect.pipe(Effect.asVoid)),
    disconnect: () => run((client) => client.disconnect),
    reconnect: () => run((client) => client.reconnect),
    probe: () => run((client) => client.probe),
    close,
    [Symbol.asyncDispose]: close,
    getState: () => run((client) => SubscriptionRef.get(client.state)),
    subscribeState: (signal) =>
      lazyStream((client) => SubscriptionRef.changes(client.state), signal),
    getConfig: () => run((client) => client.getConfig),
    previewManagedStorage: (input) => run((client) => client.previewManagedStorage(input)),
    subscribeConfig: (signal) => lazyStream((client) => client.subscribeConfig(), signal),
    getDescriptor: (timeoutMs) => run((client) => client.getDescriptor(timeoutMs)),
    getSessionState: (timeoutMs) => run((client) => client.getSessionState(timeoutMs)),
    createPairingCredential: (payload, timeoutMs) =>
      run((client) => client.createPairingCredential(payload, timeoutMs)),
    rpc: (tag, input, signal) => runWithAbort((client) => client.rpc(tag, input), signal),
    stream: (tag, input, signal) => lazyStream((client) => client.stream(tag, input), signal),
    subscribe: (tag, input, subOptions) => {
      const { signal, ...restOptions } = subOptions ?? {};
      return lazyStream((client) => client.subscribe(tag, input, restOptions), signal);
    },
    shell: {
      getSnapshot: (query, timeoutMs) =>
        run((client) => client.shell.getSnapshot(query, timeoutMs)),
      subscribe: (subOptions) => {
        const { signal, ...restOptions } = subOptions ?? {};
        return lazyStream((client) => client.shell.subscribe(restOptions), signal);
      },
    },
    threads: {
      list: (listOptions) => run((client) => client.threads.list(listOptions)),
      listArchived: () => run((client) => client.threads.listArchived()),
      listOlderSettled: (input) => run((client) => client.threads.listOlderSettled(input)),
      get: (threadId) => run((client) => client.threads.get(threadId)),
      getSnapshot: (threadId, snapOptions) =>
        run((client) => client.threads.getSnapshot(threadId, snapOptions)),
      getHistoryPage: (threadId, query, timeoutMs) =>
        run((client) => client.threads.getHistoryPage(threadId, query, timeoutMs)),
      getTranscript: (threadId, timeoutMs) =>
        run((client) => client.threads.getTranscript(threadId, timeoutMs)),
      getTurnItem: (threadId, itemId, revision) =>
        run((client) => client.threads.getTurnItem(threadId, itemId, revision)),
      getFamily: (threadId) => run((client) => client.threads.getFamily(threadId)),
      getTitles: (threadIds) => run((client) => client.threads.getTitles(threadIds)),
      getLinkMetadata: (threadIds) => run((client) => client.threads.getLinkMetadata(threadIds)),
      getTurnUsage: (input) => run((client) => client.threads.getTurnUsage(input)),
      create: async (input) => {
        if (input?.applicationAgentId !== undefined) {
          const entry = registrations.get(input.applicationAgentId);
          if (!entry)
            throw new Error(
              "Register the application agent on this client before creating a thread.",
            );
          await entry.ready;
        }
        return run((client) => client.threads.create(input));
      },
      send: (threadId, input) => run((client) => client.threads.send(threadId, input)),
      wait: (threadId, waitOptions) => {
        const { signal, ...restWait } = waitOptions ?? {};
        return runWithAbort((client) => client.threads.wait(threadId, restWait), signal);
      },
      subscribe: (threadId, subOptions) => {
        const { signal, ...restOptions } = subOptions ?? {};
        return lazyStream((client) => client.threads.subscribe(threadId, restOptions), signal);
      },
      search: (input) => run((client) => client.threads.search(input)),
      searchInThread: (input) => run((client) => client.threads.searchInThread(input)),
      subscribeSearchInThread: (input, signal) =>
        lazyStream((client) => client.threads.subscribeSearchInThread(input), signal),
      readMessageContext: (input) => run((client) => client.threads.readMessageContext(input)),
      dispatch: (command, retryOnLostAck) =>
        run((client) => client.threads.dispatch(command, retryOnLostAck)),
      stop: (threadId, stopOptions) => run((client) => client.threads.stop(threadId, stopOptions)),
      interruptRun: (threadId, runId, interruptOptions) =>
        run((client) => client.threads.interruptRun(threadId, runId, interruptOptions)),
      forceStop: (threadId, runId) => run((client) => client.threads.forceStop(threadId, runId)),
      respondToRequest: (threadId, input) =>
        run((client) => client.threads.respondToRequest(threadId, input)),
      dismissUserInput: (threadId, requestId, commandId) =>
        run((client) => client.threads.dismissUserInput(threadId, requestId, commandId)),
      archive: (threadId, commandId) =>
        run((client) => client.threads.archive(threadId, commandId)),
      unarchive: (threadId, commandId) =>
        run((client) => client.threads.unarchive(threadId, commandId)),
      react: (threadId, itemId, reaction, commandId) =>
        run((client) => client.threads.react(threadId, itemId, reaction, commandId)),
      settle: (threadId, commandId) => run((client) => client.threads.settle(threadId, commandId)),
      unsettle: (threadId, commandId) =>
        run((client) => client.threads.unsettle(threadId, commandId)),
      delete: (threadId, deleteOptions) =>
        run((client) => client.threads.delete(threadId, deleteOptions)),
      rename: (threadId, title, commandId) =>
        run((client) => client.threads.rename(threadId, title, commandId)),
      setRuntimeMode: (threadId, runtimeMode, commandId) =>
        run((client) => client.threads.setRuntimeMode(threadId, runtimeMode, commandId)),
      setInteractionMode: (threadId, interactionMode, commandId) =>
        run((client) => client.threads.setInteractionMode(threadId, interactionMode, commandId)),
      setModelSelection: (threadId, modelSelection, commandId) =>
        run((client) => client.threads.setModelSelection(threadId, modelSelection, commandId)),
      fork: (sourceThreadId, forkInput) =>
        run((client) => client.threads.fork(sourceThreadId, forkInput)),
      cancelQueuedRun: (threadId, runId, commandId) =>
        run((client) => client.threads.cancelQueuedRun(threadId, runId, commandId)),
      resumeQueue: (threadId, expectedHeldRunIds, commandId) =>
        run((client) => client.threads.resumeQueue(threadId, expectedHeldRunIds, commandId)),
    },
    locations: {
      read: (threadId) => run((client) => client.locations.read(threadId)),
      change: (input) => run((client) => client.locations.change(input)),
      retry: (threadId, commandId) => run((client) => client.locations.retry(threadId, commandId)),
    },
  };
}

export async function connectSeszat(options: SeszatClientOptions): Promise<SeszatClient> {
  const client = createSeszatClient(options);
  try {
    await client.connect();
    return client;
  } catch (error) {
    await client.close();
    throw error;
  }
}

export function authFromPairedConnection(
  paired: PairedDirectConnection,
  options?: {
    readonly dpopSigner?: DpopSigner;
    readonly onCredentialUpdated?: Extract<
      DirectAuth,
      { readonly type: "dpop" }
    >["onCredentialUpdated"];
  },
): DirectAuth {
  if (paired.credential.type === "bearer") {
    return { type: "bearer", token: paired.credential.token };
  }
  if (options?.dpopSigner === undefined) {
    throw new SeszatConnectionError({
      reason: "authentication",
      detail: "A DPoP paired connection requires dpopSigner to authenticate requests.",
    });
  }
  return {
    type: "dpop",
    accessToken: paired.credential.accessToken,
    expiresAtEpochMs: paired.credential.expiresAtEpochMs,
    signer: options.dpopSigner,
    ...(options.onCredentialUpdated === undefined
      ? {}
      : { onCredentialUpdated: options.onCredentialUpdated }),
  };
}
