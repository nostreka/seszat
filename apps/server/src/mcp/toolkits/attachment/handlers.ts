import { type ChatAttachment, MessageId, OrchestratorMcpFailure } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import { attachmentDownload } from "../../../assets/AssetAccess.ts";
import {
  parseThreadSegmentFromAttachmentId,
  toSafeThreadAttachmentSegment,
} from "../../../attachmentStore.ts";
import * as AssetSigner from "../../../assets/AssetSigner.ts";
import * as PendingUploadOwners from "../../../assets/PendingUploadOwners.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as Upload from "../../../assets/AttachmentUpload.ts";
import * as Claims from "../../../orchestration-v2/AttachmentClaims.ts";
import * as ThreadMessageIntake from "../../../orchestration-v2/ThreadMessageIntake.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { isThreadManagementError, threadManagementFailure } from "../../OrchestratorMcpService.ts";
import {
  actingPerson,
  assertSendableThread,
  dispatchFailure,
  newCommandId,
  readThread,
  readThreadMutationCaller,
  unavailable,
} from "../../threadAccess.ts";
import { AttachmentToolkit } from "./tools.ts";

export function resolveAttachmentReferences(
  requested: ReadonlyArray<ChatAttachment>,
  stored: ReadonlyArray<ChatAttachment>,
) {
  const owned = new Map(stored.map((attachment) => [attachment.id, attachment]));
  return Effect.forEach(requested, (attachment) => {
    const canonical = Claims.attachmentIsPendingUpload(attachment)
      ? attachment
      : owned.get(attachment.id);
    return canonical === undefined
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Attachments must be pending uploads or already belong to the target thread.",
          }),
        )
      : Effect.succeed(canonical);
  });
}

export const layer = McpToolAccess.toLayer(
  AttachmentToolkit,
  Effect.gen(function* () {
    const assetSigner = yield* AssetSigner.AssetSigner;
    const uploadOwners = yield* PendingUploadOwners.PendingUploadOwners;
    return {
      // A pending upload belongs to its caller until a send claims it, so
      // linked callers may stage the uploads their own sends need.
      t3_attachment_prepare_upload: McpToolAccess.writes(
        (input) =>
          Effect.gen(function* () {
            const result = yield* Upload.issueAttachmentUploadUrl(input.upload).pipe(
              Effect.provideService(AssetSigner.AssetSigner, assetSigner),
              Effect.mapError(unavailable),
            );
            const scope = yield* McpInvocationContext.McpInvocationContext;
            yield* uploadOwners.record(
              result.attachmentId,
              McpInvocationContext.pendingUploadOwner(scope),
            );
            const { origin } = scope;
            return origin === undefined
              ? result
              : { ...result, uploadUrl: `${origin}${result.relativeUrl}` };
          }),
        { linkedCallers: "allowed" },
      ),
      t3_attachment_discard: McpToolAccess.writes(
        (input) =>
          Effect.gen(function* () {
            const scope = yield* McpInvocationContext.McpInvocationContext;
            if (
              !uploadOwners.owns(input.attachmentId, McpInvocationContext.pendingUploadOwner(scope))
            ) {
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "Only the caller that prepared a pending upload can discard it.",
              });
            }
            yield* Upload.deletePendingAttachment(input.attachmentId);
            yield* uploadOwners.forget(input.attachmentId);
            return {};
          }),
        { linkedCallers: "allowed" },
      ),
      t3_attachment_publish: McpToolAccess.actsAsCaller(({ attachment }) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const { thread } = yield* McpInvocationContext.requireThreadScope(scope, "publish");
          if (
            !Claims.attachmentIsPendingUpload(attachment) ||
            !uploadOwners.owns(attachment.id, McpInvocationContext.pendingUploadOwner(scope))
          ) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "Publish only a pending upload prepared in this thread.",
            });
          }
          const { attachments } = yield* Claims.claimPendingAttachments({
            threadId: thread.threadId,
            attachments: [attachment],
          }).pipe(Effect.mapError(unavailable));
          yield* uploadOwners.forget(attachment.id);
          return { publishedFile: attachments[0]! };
        }),
      ),
      t3_attachment_download: McpToolAccess.readsAsCaller(({ messageId, index }) =>
        Effect.gen(function* () {
          const { caller, scope, threads } = yield* readThreadMutationCaller("download");
          const messages = yield* threads
            .getMessagesById(caller.id, [messageId])
            .pipe(Effect.mapError(unavailable));
          const message = messages.get(messageId);
          const file = message?.attachments[index];
          if (
            !scope.origin ||
            message?.threadId !== caller.id ||
            !file ||
            parseThreadSegmentFromAttachmentId(file.id) !== toSafeThreadAttachmentSegment(caller.id)
          ) {
            return yield* unavailable();
          }
          const { relativeUrl } = yield* attachmentDownload(file.id).pipe(
            Effect.provideService(AssetSigner.AssetSigner, assetSigner),
            Effect.mapError(unavailable),
          );
          return { name: file.name, downloadUrl: scope.origin + relativeUrl };
        }),
      ),
      t3_thread_send_attachments: McpToolAccess.writesThreads(
        (input) => [input.threadId],
        (input) =>
          Effect.gen(function* () {
            const { caller, scope, projection } = yield* readThread(
              input.threadId,
              [],
              undefined,
              "control",
            );
            yield* assertSendableThread(projection.thread, caller?.id);
            if (projection.thread.archivedAt !== null)
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "Unarchive the target thread before sending attachments.",
              });
            const stored = input.attachments.some((file) => !Claims.attachmentIsPendingUpload(file))
              ? (yield* readThread(projection.thread.id, ["messages"])).projection.messages.flatMap(
                  (message) => message.attachments,
                )
              : [];
            const attachments = yield* resolveAttachmentReferences(input.attachments, stored);
            const commandId = yield* newCommandId();
            const messageId = MessageId.make(commandId);
            const result = yield* ThreadMessageIntake.sendToThread({
              scope: { person: actingPerson({ scope, caller }), purpose: "control" },
              threadId: projection.thread.id,
              commandId,
              messageId,
              ...McpInvocationContext.messageSender(scope, caller, projection.thread),
              ...(scope.client?.personSubject == null
                ? {}
                : { personSubject: scope.client.personSubject }),
              text: McpInvocationContext.withPeerSenderNote(scope, input.message ?? ""),
              attachments,
              mode: "auto",
              createdBy: "agent",
              creationSource: "mcp",
            }).pipe(
              Effect.mapError((error) =>
                error._tag === "AttachmentClaimError"
                  ? new OrchestratorMcpFailure({
                      code: "orchestration_error",
                      message: error.message,
                    })
                  : isThreadManagementError(error)
                    ? threadManagementFailure(error)
                    : dispatchFailure(error),
              ),
            );
            return {
              threadId: projection.thread.id,
              messageId,
              runId: result.run.id,
              status: result.run.status,
            };
          }),
      ),
    };
  }),
);
