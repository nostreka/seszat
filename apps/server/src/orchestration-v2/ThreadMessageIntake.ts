import * as KeyedLock from "@seszat/shared/KeyedLock";
import { remapComposerContextAttachments } from "@seszat/shared/composerContextReferences";
import { makeApplicationAttachmentReader } from "../provider/userInputAttachments.ts";
import {
  AuthProvidersManageScope,
  CommandId,
  ConversationLocationError,
  type ConversationLocationChangeInput,
  type ThreadId,
  type ChatAttachment,
  type OrchestrationV2Command,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import { ManagedProjectFolders } from "../project/ManagedProjectFolders.ts";
import { ProjectService } from "../project/ProjectService.ts";
import { TaskFolders } from "../workspace/TaskFolders.ts";
import { GitWorkflowService } from "../git/GitWorkflowService.ts";
import * as Schema from "effect/Schema";
import { extractedTextPath } from "../attachmentPaths.ts";
import { resolveAttachmentPath } from "../attachmentStore.ts";
import { rpcAuthorizationError } from "../auth/RpcAuthorization.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ServerConfig from "../config.ts";
import * as Orchestrator from "./Orchestrator.ts";

import * as AttachmentClaims from "./AttachmentClaims.ts";
import { isProviderSignOutPrompt } from "./CommandPolicy.ts";
import { ProjectionStoreThreadNotFoundError } from "./ProjectionStore.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

// These failures precede commitCommand; generic dispatch errors can follow commits and remain ambiguous.
function dispatchWasNotAccepted(
  error: Orchestrator.OrchestratorV2Error | ThreadManagement.ThreadManagementError,
) {
  switch (error._tag) {
    case "OrchestratorCommandRejectedError":
    case "OrchestratorThreadAlreadyExistsError":
    case "OrchestratorProjectionError":
    case "OrchestratorProviderAdapterError":
    case "OrchestratorCommandPreviouslyRejectedError":
    case "OrchestratorCommandIdConflictError":
    case "OrchestratorSubagentThreadReadOnlyError":
    case "OrchestratorThreadMovedError":
    case "OrchestratorThreadAboveModeLimitError":
    case "OrchestratorProviderSelectionBusyError":
    case "OrchestratorRuntimeModeAboveCeilingError":
    case "OrchestratorSteerBlockedByQuestionError":
    case "ThreadManagementProviderInstanceDisabledError":
    case "ThreadManagementWorktreeRestoreError":
      return true;
    default:
      return false;
  }
}
const isOrchestratorError = Schema.is(Orchestrator.OrchestratorV2Error);
const isThreadManagementError = Schema.is(ThreadManagement.ThreadManagementError);
const isThreadLaunchError = Schema.is(ThreadLaunch.ThreadLaunchError);
const isAttachmentClaimError = Schema.is(AttachmentClaims.AttachmentClaimError);
const isProviderDisabledError = Schema.is(
  ThreadManagement.ThreadManagementProviderInstanceDisabledError,
);

const releaseUnusedClaims = Effect.fn("ThreadMessageIntake.releaseUnusedClaims")(function* (
  claimedPaths: ReadonlyArray<string>,
  accepted: ReadonlyArray<ChatAttachment>,
) {
  if (claimedPaths.length === 0) return;
  const config = yield* ServerConfig.ServerConfig;
  const retained = new Set(
    accepted.flatMap((attachment) => {
      const path = resolveAttachmentPath({
        attachmentsDir: config.attachmentsDir,
        attachment,
      });
      return path ? [path, extractedTextPath(path)] : [];
    }),
  );
  yield* AttachmentClaims.releaseClaimedAttachments(
    claimedPaths.filter((path) => !retained.has(path)),
  );
});

/**
 * A guest message goes out with the files the guest attached, never ones a client names. They
 * are already the thread's attachments. A message no longer waiting gets none; the orchestrator
 * then refuses or replays the send.
 */
const withGuestAttachments = Effect.fn("ThreadMessageIntake.withGuestAttachments")(function* (
  command: Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>,
) {
  if (command.guestMessageId === undefined) return command;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { threadId } = command;
  const { thread } = yield* threads.getThreadRecords(threadId, []).pipe(
    // Record reads include deleted threads. Keep the snapshot's not-found error for them.
    Effect.filterOrFail(
      ({ thread }) => thread.deletedAt === null,
      () =>
        new Orchestrator.OrchestratorProjectionError({
          threadId,
          cause: new ProjectionStoreThreadNotFoundError({ threadId }),
        }),
    ),
    Effect.mapError(
      (cause) =>
        new AttachmentClaims.AttachmentClaimError({
          message: "Failed to read the guest message.",
          cause,
        }),
    ),
  );
  const message = thread.guestShare?.messages.find(
    (candidate) => candidate.id === command.guestMessageId && candidate.status === "pending",
  );
  return { ...command, attachments: message?.attachments ?? [] };
});

/**
 * For a caller without `providers:manage`. An edit that omits `attachments` keeps the queued
 * ones, so `/logout` signs out only when the queued message has none. The edit goes on with
 * the files read here, so an edit racing this one cannot strip them afterwards.
 */
export const withQueuedAttachmentsOnSignOutText = Effect.fn(
  "ThreadMessageIntake.withQueuedAttachmentsOnSignOutText",
)(function* (command: Extract<OrchestrationV2Command, { readonly type: "queued-run.edit" }>) {
  if (
    command.attachments !== undefined ||
    !isProviderSignOutPrompt({ text: command.text, attachments: [] })
  ) {
    return command;
  }
  const threads = yield* ThreadManagement.ThreadManagementService;
  // A retry of an accepted edit replays its receipt, even after its run left the queue.
  if (yield* threads.hasReceipt(command.commandId)) return command;
  const { runs } = yield* threads.getThreadRecords(command.threadId, ["runs"], {
    runIds: [command.runId],
  });
  const queuedRun = runs.find((run) => run.id === command.runId && run.status === "queued");
  const attachments =
    queuedRun === undefined
      ? []
      : ((yield* threads.getMessagesById(command.threadId, [queuedRun.userMessageId])).get(
          queuedRun.userMessageId,
        )?.attachments ?? []);
  if (attachments.length === 0) return yield* rpcAuthorizationError(AuthProvidersManageScope);
  return { ...command, attachments };
});

/**
 * `sender.managesProviders` is whether the caller holds `providers:manage`. RPC authorization
 * has already checked every command whose payload shows a provider sign-out; a queued edit
 * that keeps its attachments is the one case decided here.
 */
export const dispatchCommand = Effect.fn("ThreadMessageIntake.dispatchCommand")(function* (
  incoming: OrchestrationV2Command,
  sender: { readonly managesProviders: boolean },
) {
  const command =
    incoming.type === "message.dispatch"
      ? yield* withGuestAttachments(incoming)
      : incoming.type === "queued-run.edit" && !sender.managesProviders
        ? yield* withQueuedAttachmentsOnSignOutText(incoming)
        : incoming;
  const threads = yield* ThreadManagement.ThreadManagementService;
  if (command.type === "runtime-request.respond" && command.attachmentsByQuestionId) {
    const config = yield* ServerConfig.ServerConfig;
    const incomingByQuestionId = command.attachmentsByQuestionId;
    yield* AttachmentClaims.validateAttachmentLimits(Object.values(incomingByQuestionId).flat());
    const claimedPaths: string[] = [];
    const prepared = yield* Effect.gen(function* () {
      const attachmentsByQuestionId: import("@seszat/contracts").UserInputAttachments = {};
      for (const [questionId, attachments] of Object.entries(incomingByQuestionId)) {
        const claimed = yield* AttachmentClaims.claimPendingAttachments({
          threadId: command.threadId,
          attachments,
        });
        claimedPaths.push(...claimed.claimedPaths);
        Object.defineProperty(attachmentsByQuestionId, questionId, {
          value: claimed.attachments,
          enumerable: true,
        });
      }
      // Message answers use normal turn inputs, including native images and audio.
      const { thread, runtimeRequests } = yield* threads
        .getThreadRecords(command.threadId, ["runtimeRequests"], {
          runtimeRequestStatuses: ["pending"],
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new AttachmentClaims.AttachmentClaimError({
                message: "Failed to read the question.",
                cause,
              }),
          ),
        );
      const request = runtimeRequests.find((request) => request.id === command.requestId);
      if (request?.responseCapability.type === "live") {
        const fs = yield* FileSystem.FileSystem;
        const documents = yield* DocumentText.DocumentText;
        const read = makeApplicationAttachmentReader(fs, config.attachmentsDir, command.threadId);
        for (const attachment of Object.values(attachmentsByQuestionId).flat()) {
          if (thread.applicationAgent) {
            // Reject before resolving the question. Delivery reads the claimed copy again
            // so neither the command nor its durable effects need to store file contents.
            yield* read(attachment).pipe(
              Effect.mapError(
                (error) => new AttachmentClaims.AttachmentClaimError({ message: error.issue }),
              ),
            );
            continue;
          }
          const path = resolveAttachmentPath({ attachmentsDir: config.attachmentsDir, attachment });
          if (!path || !(yield* fs.exists(path).pipe(Effect.orElseSucceed(() => false)))) {
            return yield* new AttachmentClaims.AttachmentClaimError({
              message: `Attachment '${attachment.name}' is no longer available. Attach it again.`,
            });
          }
          yield* documents.ensure(path);
        }
      }
      return attachmentsByQuestionId;
    }).pipe(Effect.onError(() => AttachmentClaims.releaseClaimedAttachments(claimedPaths)));
    return yield* threads
      .dispatch({
        ...command,
        answers: command.answers ?? {},
        attachmentsByQuestionId: prepared,
      })
      .pipe(
        Effect.tap((result) => {
          // Replayed receipts refer to the first answer; release this attempt's unused copies only with a resolved item.
          // Missing questionAnswer means no accepted attachments; missing resolution leaves delivery ambiguous.
          const answeredItems = result.storedEvents.flatMap(({ event }) =>
            event.type === "turn-item.updated" &&
            event.payload.type === "user_input_request" &&
            event.payload.requestId === command.requestId
              ? [event.payload]
              : [],
          );
          return answeredItems.length > 0
            ? releaseUnusedClaims(
                claimedPaths,
                answeredItems.flatMap((item) =>
                  item.questionAnswer === undefined
                    ? []
                    : Object.values(item.questionAnswer.attachmentsByQuestionId).flat(),
                ),
              )
            : Effect.void;
        }),
        Effect.tapError((error) =>
          dispatchWasNotAccepted(error)
            ? AttachmentClaims.releaseClaimedAttachments(claimedPaths)
            : Effect.void,
        ),
      );
  }
  if (
    command.type !== "message.dispatch" &&
    (command.type !== "queued-run.edit" || command.attachments === undefined)
  )
    return yield* threads.dispatch(command);
  // An accepted edit's retry replays its receipt even if a later cleanup removed its files.
  if (command.type === "queued-run.edit" && !(yield* threads.hasReceipt(command.commandId))) {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    // A stale view can keep a file that another client's edit dropped and deleted.
    for (const attachment of command.attachments ?? []) {
      if (AttachmentClaims.attachmentIsPendingUpload(attachment)) continue;
      const path = resolveAttachmentPath({ attachmentsDir: config.attachmentsDir, attachment });
      if (
        path !== null &&
        !(yield* fileSystem.exists(path).pipe(Effect.orElseSucceed(() => false)))
      ) {
        return yield* new AttachmentClaims.AttachmentClaimError({
          message: `Attachment '${attachment.name}' cannot be sent: attachment not found.`,
        });
      }
    }
  }
  const claimed = yield* AttachmentClaims.claimPendingAttachments({
    threadId: command.threadId,
    attachments: command.attachments ?? [],
  });
  return yield* threads
    .dispatch({
      ...command,
      attachments: claimed.attachments,
      ...(command.context
        ? {
            context: remapComposerContextAttachments(
              command.context,
              command.attachments ?? [],
              claimed.attachments,
            ),
          }
        : {}),
    })
    .pipe(
      Effect.tap((result) =>
        releaseUnusedClaims(
          claimed.claimedPaths,
          result.storedEvents.flatMap(({ event }) =>
            event.type === "message.updated" ? event.payload.attachments : [],
          ),
        ),
      ),
      Effect.tapError((error) =>
        dispatchWasNotAccepted(error)
          ? AttachmentClaims.releaseClaimedAttachments(claimed.claimedPaths)
          : Effect.void,
      ),
    );
});

class AttachmentSendConflictError extends Schema.TaggedError<AttachmentSendConflictError>()(
  "AttachmentSendConflictError",
  {},
) {
  override get message(): string {
    return "This clientRequestId was already used for another send. Use a new key for a new message.";
  }
}

const sendToThread = Effect.fn("ThreadMessageIntake.sendToThread")(function* (
  input: ThreadManagement.ThreadManagementSendInput,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const claimed = yield* AttachmentClaims.claimPendingAttachments(input);
  return yield* threads.sendToThread({ ...input, attachments: claimed.attachments }).pipe(
    Effect.tap((result) => releaseUnusedClaims(claimed.claimedPaths, result.message.attachments)),
    Effect.tapError((error) =>
      dispatchWasNotAccepted(error)
        ? AttachmentClaims.releaseClaimedAttachments(claimed.claimedPaths)
        : Effect.void,
    ),
  );
});

export const makeAttachmentSender = Effect.gen(function* () {
  const sends = yield* KeyedLock.make<CommandId>();
  return Effect.fn("ThreadMessageIntake.sendAttachments")(function* ({
    retryable,
    ...input
  }: ThreadManagement.ThreadManagementSendInput & { readonly retryable: boolean }) {
    if (!retryable) return yield* sendToThread(input);
    // Claims happen before dispatch takes the thread lock. Only the first call needs the pending files.
    return yield* sends.withLock(
      input.commandId,
      Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        if (!(yield* threads.hasReceipt(input.commandId))) return yield* sendToThread(input);
        const { runs } = yield* threads.getScopedThreadRecords(input, ["runs"], {
          runForMessageId: input.messageId,
        });
        const run = runs[0];
        if (run === undefined) return yield* new AttachmentSendConflictError();
        return { run };
      }),
    );
  });
});

export const launchThread = Effect.fn("ThreadMessageIntake.launchThread")(function* (
  input: ThreadLaunch.ThreadLaunchInput,
) {
  const launches = yield* ThreadLaunch.ThreadLaunchService;
  yield* AttachmentClaims.validateAttachmentLimits(input.initialMessage?.attachments ?? []);
  if (!input.initialMessage?.attachments.some(AttachmentClaims.attachmentIsPendingUpload)) {
    return yield* launches.launch(input);
  }
  if (input.threadId === undefined) {
    return yield* new AttachmentClaims.AttachmentClaimError({
      message: "Uploaded attachments need a thread id at launch.",
    });
  }
  const claimed = yield* AttachmentClaims.claimPendingAttachments({
    threadId: input.threadId,
    attachments: input.initialMessage.attachments,
  });
  return yield* launches
    .launch({
      ...input,
      initialMessage: {
        ...input.initialMessage,
        attachments: claimed.attachments,
        ...(input.initialMessage.context
          ? {
              context: remapComposerContextAttachments(
                input.initialMessage.context,
                input.initialMessage.attachments,
                claimed.attachments,
              ),
            }
          : {}),
      },
    })
    .pipe(
      Effect.tap((result) =>
        releaseUnusedClaims(
          claimed.claimedPaths,
          result.projection.messages.flatMap((message) => message.attachments),
        ),
      ),
      Effect.tapError((error) => {
        if (error._tag === "ThreadManagementProviderInstanceDisabledError") {
          return AttachmentClaims.releaseClaimedAttachments(claimed.claimedPaths);
        }
        // Model checks and project/receipt reads precede dispatch. Create errors may follow a commit.
        const notAccepted =
          error.operation === "resolve-project" ||
          error.operation === "read-receipt" ||
          error.operation === "select-model" ||
          ((error.operation === "create-thread" || error.operation === "dispatch-message") &&
            (isOrchestratorError(error.cause) || isThreadManagementError(error.cause)) &&
            // Projection errors under create-thread can occur after the message commit.
            (error.operation !== "create-thread" ||
              error.cause._tag !== "OrchestratorProjectionError") &&
            dispatchWasNotAccepted(error.cause));
        return notAccepted
          ? AttachmentClaims.releaseClaimedAttachments(claimed.claimedPaths)
          : Effect.void;
      }),
    );
});

export const launchThreadWithWorkspace = Effect.fn("ThreadMessageIntake.launchThreadWithWorkspace")(
  function* (input: ThreadLaunch.ThreadLaunchInput) {
    const projects = yield* ProjectService;
    const scratch = yield* ManagedProjectFolders;
    const locations = yield* ConversationLocationService;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const taskFolders = yield* TaskFolders;
    const git = yield* GitWorkflowService;
    if (input.projectId === null) return yield* launchThread(input);
    const repositoryId = input.projectId;
    const repository = yield* projects.getById(repositoryId);
    const scratchRoot = yield* scratch.scratchRoot;
    if (
      Option.isNone(repository) ||
      (Option.isSome(scratchRoot) && repository.value.workspaceRoot === scratchRoot.value)
    ) {
      return yield* launchThread(input);
    }
    if ("instanceId" in input.modelSelection) {
      yield* locations.requireProviderSupport(input.modelSelection.instanceId);
    }
    const { projectId } = yield* scratch.ensureScratchProject;
    const { workspaceStrategy } = input;
    const prepare = workspaceStrategy.type === "worktree";
    const directory =
      workspaceStrategy.type === "existing_worktree"
        ? workspaceStrategy.worktreePath
        : repository.value.workspaceRoot;
    const cwd =
      (yield* git.repositoryRoot(directory).pipe(Effect.orElseSucceed(() => null))) ?? directory;
    const apply = Effect.fn("ThreadMessageIntake.applyLaunchLocation")(function* (
      threadId: ThreadId,
      suffix: string,
      change: ConversationLocationChangeInput["change"],
    ) {
      const commandId = CommandId.make(`${input.commandId}:${suffix}`);
      const requested = yield* locations.request({ threadId, commandId, change });
      if (requested.status === "failed") yield* locations.retry({ threadId, commandId });
      const completed = yield* locations.awaitResult(commandId);
      if (completed.status !== "ready") {
        return yield* new ConversationLocationError({
          message: completed.error ?? "The location could not be attached.",
        });
      }
    });
    return yield* launchThread({
      ...input,
      projectId,
      workspaceStrategy: { type: "root" },
      attachLocation: Effect.fn("ThreadMessageIntake.attachLaunchWorkspace")(function* (threadId) {
        const previous =
          !prepare && workspaceStrategy.type !== "existing_worktree"
            ? null
            : yield* locations.operation(threadId, CommandId.make(`${input.commandId}:worktree:0`));
        const attachCheckouts = Effect.fn("ThreadMessageIntake.attachCheckouts")(function* (
          path: string,
        ) {
          const taskFolder = yield* taskFolders
            .find(path)
            .pipe(
              Effect.mapError((cause) => new ConversationLocationError({ message: cause.message })),
            );
          const attach = (index: number, cwd: string, additionalCheckouts?: readonly string[]) =>
            apply(threadId, `worktree:${index}`, {
              type: "attach",
              source: { type: "path", cwd },
              role: "working",
              projectId: repositoryId,
              preparedWorktree: true,
              ...(additionalCheckouts === undefined ? {} : { additionalCheckouts }),
            });
          if (!taskFolder) return yield* attach(0, path);
          const checkouts = taskFolder.repositories.map(({ worktreePath }) => worktreePath);
          // A launch interrupted before batching has one persisted request per checkout.
          // Reuse those command IDs with their original payloads on recovery.
          if (
            previous?.change.type === "attach" &&
            previous.change.additionalCheckouts === undefined
          ) {
            for (const [index, cwd] of [taskFolder.projectPath, ...checkouts].entries())
              yield* attach(index, cwd);
            return;
          }
          yield* attach(0, taskFolder.projectPath, checkouts);
        });
        if (workspaceStrategy.type === "existing_worktree") {
          yield* attachCheckouts(cwd);
          return;
        }
        yield* apply(threadId, "attach", {
          type: "attach",
          source: { type: "path", cwd },
          role: prepare ? "reference" : "working",
          projectId: repositoryId,
        });
        if (!prepare) return;
        if (previous?.change.type === "attach" && previous.change.source.type === "path") {
          yield* attachCheckouts(previous.change.source.cwd);
          return;
        }
        yield* launches
          .prepareWorktreeForAttachment(
            {
              ...input,
              projectId: repositoryId,
              commandId: CommandId.make(`${input.commandId}:worktree`),
            },
            threadId,
            attachCheckouts,
          )
          .pipe(
            Effect.mapError(
              (error) =>
                new ConversationLocationError({
                  message: error.cause instanceof Error ? error.cause.message : error.message,
                }),
            ),
          );
      }),
    });
  },
  (effect, input) =>
    Effect.mapError(effect, (cause) =>
      isThreadLaunchError(cause) || isAttachmentClaimError(cause) || isProviderDisabledError(cause)
        ? cause
        : new ThreadLaunch.ThreadLaunchError({
            commandId: input.commandId,
            projectId: input.projectId,
            operation: "resolve-project",
            cause,
          }),
    ),
);
