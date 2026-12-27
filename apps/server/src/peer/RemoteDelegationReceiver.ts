import {
  CommandId,
  MessageId,
  OrchestratorMcpFailure,
  ThreadId,
  type OrchestrationV2ThreadShell,
  type OrchestratorMcpRemoteTaskStart,
  type OrchestratorMcpRemoteTaskStarted,
  type OrchestratorMcpThreadSendResult,
} from "@seszat/contracts";
import * as KeyedLock from "@seszat/shared/KeyedLock";
import { backgroundWorkHoldsCompletion } from "@seszat/shared/orchestrationV2PendingBackgroundWork";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Stream from "effect/Stream";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import type { StartedModes } from "../mcp/McpToolAccess.ts";
import {
  providerOptionDescriptors,
  refuseAgentModePick,
  resolveRuntimeMode,
} from "../mcp/delegatedTaskModes.ts";
import { assertTargetWithinLimits, dispatchFailure, unavailable } from "../mcp/threadAccess.ts";
import {
  ModelRoutingService,
  REMOTE_CLOSE_COMMAND_PREFIX,
  REMOTE_DELEGATE_PREFIX,
} from "../orchestration-v2/ModelRoutingService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";

/** Longer than a provider gets to answer an interrupt. */
const STOP_WAIT = Duration.seconds(20);

const denied = () =>
  new OrchestratorMcpFailure({
    code: "capability_denied",
    message: "Only the linked parent can manage this delegated task.",
  });

const linkedParent = Effect.fn("RemoteDelegation.linkedParent")(function* (
  scope: McpInvocationScope,
) {
  const client = scope.client;
  if (
    scope.thread !== undefined ||
    client?.linked !== true ||
    client.senderThread === undefined ||
    client.access === "read-only" ||
    client.personSubject != null ||
    scope.capabilities.has("own-user") ||
    !scope.capabilities.has("orchestration")
  )
    return yield* denied();
  return { sessionId: client.sessionId, sender: client.senderThread };
});

const checkParent = Effect.fn("RemoteDelegation.checkParent")(function* (
  scope: McpInvocationScope,
  shell: OrchestrationV2ThreadShell | null,
) {
  const { sessionId, sender } = yield* linkedParent(scope);
  if (
    shell === null ||
    shell.ownerSubject != null ||
    shell.linkOrigin?.sessionId !== sessionId ||
    shell.delegatedFrom?.environmentId !== sender.environmentId ||
    shell.delegatedFrom.threadId !== sender.threadId
  )
    return yield* denied();
  return shell;
});

export const make = Effect.gen(function* () {
  const routing = yield* ModelRoutingService;
  const threads = yield* ThreadManagementService;
  const providers = yield* ProviderRegistry;
  const crypto = yield* Digest.Digest;
  const random = yield* SecureRandom.SecureRandom;
  const children = yield* KeyedLock.make<ThreadId>();

  const receive = Effect.fn("RemoteDelegation.receive")(function* (
    scope: McpInvocationScope,
    input: OrchestratorMcpRemoteTaskStart,
    modes: StartedModes,
  ): Effect.fn.Return<OrchestratorMcpRemoteTaskStarted, OrchestratorMcpFailure> {
    const { sessionId, sender } = yield* linkedParent(scope);
    const linkOrigin = modes.linkOrigin;
    if (scope.linkedEnvironments === false || linkOrigin?.sessionId !== sessionId)
      return yield* denied();
    const key = [sessionId, sender.environmentId, sender.threadId, input.clientRequestId]
      .map(encodeURIComponent)
      .join(":");
    const id = Hex.encode(yield* crypto.digest(Digest.sha256, new TextEncoder().encode(key)));
    const threadId = ThreadId.make(REMOTE_DELEGATE_PREFIX + id);
    const messageId = MessageId.make(`message:remote-delegate:${id}`);
    return yield* children.withLock(
      threadId,
      Effect.gen(function* () {
        const existing = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
        if (existing !== null) {
          yield* checkParent(scope, existing);
          yield* assertTargetWithinLimits(modes, existing, scope.client);
          if (existing.deletedAt !== null) return yield* denied();
        }
        const decision = yield* routing
          .allocate({
            executionId: threadId,
            complexity: input.complexity,
            role: input.role,
            excludeFamilies: input.excludeFamilies,
            context: { repositoryFree: true, locationContext: false },
          })
          .pipe(
            Effect.mapError(
              (error) =>
                new OrchestratorMcpFailure({
                  code: error.retryable ? "orchestration_error" : "invalid_request",
                  message: error.message,
                }),
            ),
          );
        const title =
          existing?.title ??
          input.title ??
          input.task.split("\n")[0]?.trim().slice(0, 100) ??
          "Delegated task";
        if (existing === null) {
          yield* Effect.gen(function* () {
            const commandId = CommandId.make(`command:remote-delegate:${id}`);
            yield* threads
              .assertProviderInstanceEnabled({
                projectId: null,
                instanceId: decision.selection.instanceId,
                commandId,
              })
              .pipe(Effect.mapError(dispatchFailure));
            const provider = (yield* providers.getProviders).find(
              (p) => p.instanceId === decision.selection.instanceId,
            );
            if (provider === undefined) return yield* unavailable();
            const runtimeMode = yield* resolveRuntimeMode(modes.runtimeMode, input.runtimeMode, {
              modelSelection: decision.selection,
              supportedRuntimeModes: provider.supportedRuntimeModes,
            });
            yield* refuseAgentModePick({
              callerRuntimeMode: runtimeMode,
              picked: decision.selection.options,
              held: undefined,
              descriptors: providerOptionDescriptors(provider),
            });
            yield* threads
              .dispatch({
                type: "thread.create",
                commandId,
                threadId,
                title,
                projectId: null,
                workspaceRoot: null,
                branch: null,
                worktreePath: null,
                runtimeMode,
                interactionMode: modes.interactionMode,
                modelSelection: decision.selection,
                linkOrigin,
                delegatedFrom: sender,
                createdBy: "agent",
                creationSource: "mcp",
                initialMessage: {
                  messageId,
                  text: input.task,
                  attachments: [],
                  linkedSender: sender,
                  context: { version: 1, records: [], senderLinkId: sessionId },
                },
              })
              .pipe(Effect.mapError(dispatchFailure));
          }).pipe(
            Effect.tapError(() =>
              threads.getThreadShell(threadId).pipe(
                Effect.flatMap((shell) =>
                  shell === null ? routing.releaseExecution(threadId, "startFailed") : Effect.void,
                ),
                Effect.ignore({ log: true }),
              ),
            ),
          );
        }
        const { runs } = yield* threads
          .getThreadRecords(threadId, ["runs"])
          .pipe(Effect.mapError(unavailable));
        const run = runs.find((candidate) => candidate.userMessageId === messageId);
        if (run === undefined) return yield* unavailable();
        return {
          threadId,
          runId: run.id,
          title,
          modelSelection: decision.selection,
          modelFamily: decision.modelFamily,
          reason: decision.reason,
        };
      }).pipe(Effect.uninterruptible),
    );
  });

  /** Stop is accepted before the provider has ended the work, and a thread with work cannot settle. */
  const stoppedWorkEnded = (threadId: ThreadId) =>
    Effect.gen(function* () {
      const afterSequence = yield* threads.getThreadEventSequence(threadId);
      const ended = threads
        .getThreadShell(threadId)
        .pipe(
          Effect.map(
            (shell) =>
              shell === null ||
              (shell.activityRunStatus == null &&
                !backgroundWorkHoldsCompletion(shell.pendingBackgroundTasks ?? [])),
          ),
        );
      if (yield* ended) return;
      yield* threads.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
        Stream.mapEffect(() => ended),
        Stream.filter((done) => done),
        Stream.runHead,
      );
    }).pipe(
      Effect.interruptible,
      // When this runs out, settling answers with what still runs there.
      Effect.timeoutOption(STOP_WAIT),
      Effect.mapError(unavailable),
    );

  const closeReceived = Effect.fn("RemoteDelegation.closeReceived")(
    function* (scope: McpInvocationScope, threadId: ThreadId) {
      const shell = yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable));
      const target = yield* checkParent(scope, shell);
      if (target.deletedAt === null) {
        const stop = (commandId: string) =>
          threads
            .dispatch({ type: "thread.stop", threadId, commandId: CommandId.make(commandId) })
            .pipe(Effect.mapError(dispatchFailure));
        const stopped = yield* stop(REMOTE_CLOSE_COMMAND_PREFIX + threadId);
        if (target.settledAt === null && target.archivedAt === null) {
          // A refused command keeps its answer, so every attempt to close needs its own id.
          const attempt = yield* random.uuidV4();
          // An earlier attempt stopped the thread but could not settle it. Work may have started since.
          if (stopped.replayed) yield* stop(`command:remote-close-retry:${threadId}:${attempt}`);
          yield* stoppedWorkEnded(threadId);
          yield* threads
            .dispatch({
              type: "thread.settle",
              threadId,
              commandId: CommandId.make(`command:remote-settle:${threadId}:${attempt}`),
            })
            .pipe(Effect.mapError(dispatchFailure));
        }
      }
      if (threadId.startsWith(REMOTE_DELEGATE_PREFIX)) {
        const { runs } = yield* threads
          .getThreadRecords(threadId, ["runs"], { recentCommandRuns: { keepRunIds: [] } })
          .pipe(Effect.mapError(unavailable));
        const latest = runs.at(-1)?.status;
        yield* routing
          .releaseExecution(
            threadId,
            latest === "completed" || latest === "failed" ? latest : "cancelled",
          )
          .pipe(Effect.mapError(unavailable));
      }
      return {};
    },
    (effect, _scope, threadId) => children.withLock(threadId, Effect.uninterruptible(effect)),
  );

  const sendToChild = (
    scope: McpInvocationScope,
    threadId: ThreadId,
    send: Effect.Effect<OrchestratorMcpThreadSendResult, OrchestratorMcpFailure>,
  ) =>
    children.withLock(
      threadId,
      Effect.gen(function* () {
        yield* checkParent(
          scope,
          yield* threads.getThreadShell(threadId).pipe(Effect.mapError(unavailable)),
        );
        if ((yield* routing.remoteAllocation(threadId).pipe(Effect.mapError(unavailable))) === null)
          return yield* new OrchestratorMcpFailure({
            code: "thread_not_sendable",
            message: "This remote delegation is closed.",
          });
        return yield* send;
      }),
    );

  return { receive, closeReceived, sendToChild };
});
