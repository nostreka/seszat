import * as Path from "effect/Path";
import { withWorkspaceLease } from "../../../workspace/workspaceLease.ts";
import { ServerConfig } from "../../../config.ts";
import { makeIsServerInternalPath } from "../../../auth/serverInternalPaths.ts";
import { htmlCandidates } from "../../../htmlRender/HtmlRender.ts";
import {
  type Candidate,
  publicationContext,
  checkPublication,
  invalidPublication,
} from "../../../documentPublication.ts";
import { deliverFile, deliveryEnabled } from "../../../fileDelivery.ts";
import { capture } from "./capture.ts";
import { publications } from "./publications.ts";
import {
  type ChatAttachment,
  MessageId,
  OrchestratorMcpFailure,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
} from "@seszat/contracts";
import { stableStringify } from "@seszat/shared/stableStringify";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import type { Tool } from "effect/ai";
import { attachmentDownload } from "../../../assets/AssetAccess.ts";
import {
  createDeterministicAttachmentId,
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
import {
  isThreadManagementError,
  stableCommandId,
  threadManagementFailure,
} from "../../OrchestratorMcpService.ts";
import {
  actingPerson,
  assertLiveCaller,
  loadCaller,
  assertSendableThread,
  dispatchFailure,
  newCommandId,
  readThread,
  readThreadMutationCaller,
  unavailable,
} from "../../threadAccess.ts";
import { AttachmentToolkit } from "./tools.ts";

const attachmentSendIds = Effect.fn("mcp.attachmentSendIds")(function* (
  scope: McpInvocationContext.McpInvocationScope,
  threadId: string,
  input: Tool.Parameters<typeof AttachmentToolkit.tools.t3_thread_send_attachments>,
) {
  if (input.clientRequestId === undefined) {
    const commandId = yield* newCommandId();
    return { commandId, messageId: MessageId.make(commandId) };
  }
  const commandId = stableCommandId({
    scope,
    requestKey: input.clientRequestId,
    operation: "thread-send-attachments",
  });
  // A key identifies one command. Hash the request into its message id before claims replace the upload ids.
  const crypto = yield* Digest.Digest;
  const bytes = new TextEncoder().encode(
    stableStringify([commandId, threadId, input.message ?? "", input.attachments]),
  );
  const digest = yield* crypto.digest(Digest.sha256, bytes).pipe(Effect.mapError(unavailable));
  return { commandId, messageId: MessageId.make(`message:mcp:attachments:${Hex.encode(digest)}`) };
});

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
    const sendToThread = yield* ThreadMessageIntake.makeAttachmentSender;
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
      t3_document_list: McpToolAccess.readsAsCaller(({ kind }) =>
        Effect.gen(function* () {
          const caller = yield* loadCaller();
          yield* assertLiveCaller(caller);
          const { thread } = yield* McpInvocationContext.requireThreadScope(
            caller.scope,
            "list documents",
          );
          const extension = kind.toLowerCase().replace(/^\./, "");
          const documents: Array<typeof Candidate.Type> = (yield* publications(
            thread.threadId,
          )).candidates(extension);
          if (extension === "html")
            documents.push(
              ...(yield* htmlCandidates(thread.threadId).pipe(Effect.mapError(unavailable))),
            );
          return { documents };
        }),
      ),
      t3_attachment_publish: McpToolAccess.actsAsCaller((input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const { thread } = yield* McpInvocationContext.requireThreadScope(scope, "publish");
          const paths = yield* Path.Path;
          const { stateDir, attachmentsDir } = yield* ServerConfig;
          const key = createDeterministicAttachmentId(thread.threadId, thread.threadId);
          if (!key) return yield* unavailable();
          return yield* withWorkspaceLease(
            paths.join(stateDir, "attachment-versions", key),
            Effect.gen(function* () {
              const caller = yield* loadCaller();
              yield* assertLiveCaller(caller);
              const { attachment, path, clientRequestId, revisionOf } = input;
              if ((attachment === undefined) === (path === undefined))
                return yield* invalidPublication("Provide exactly one of path or attachment.");
              if (
                path !== undefined &&
                (scope.capabilities.has("own-user") ||
                  caller.limits.runtimeMode !== "full-access" ||
                  (yield* (yield* makeIsServerInternalPath)(path)))
              ) {
                return yield* new OrchestratorMcpFailure({
                  code: "capability_denied",
                  message: "This path is unavailable. Use your own prepared upload.",
                });
              }
              const index = yield* publications(thread.threadId);
              const fingerprint = createDeterministicAttachmentId(
                thread.threadId,
                stableStringify(input),
              )!;
              const context = { threadId: thread.threadId, ...(yield* publicationContext(caller)) };
              const result = (entry: (typeof index.entries)[number]) =>
                deliverFile(context, attachmentsDir, index.deliveryFile(entry), true).pipe(
                  Effect.orElseSucceed(() => undefined),
                  Effect.map((delivered) => ({ publishedFile: { ...entry.file, ...delivered } })),
                );
              const retry =
                clientRequestId &&
                index.entries.find((entry) => entry.requestId === clientRequestId);
              if (retry) {
                if (retry.fingerprint !== fingerprint)
                  return yield* invalidPublication(
                    "clientRequestId already used for a different publication.",
                  );
                return yield* result(retry);
              }
              const candidates = index.candidates(
                paths
                  .extname(attachment?.name ?? path!)
                  .slice(1)
                  .toLowerCase(),
              );
              const legacy =
                attachment !== undefined && !clientRequestId && !input.scope && !revisionOf;
              const error = checkPublication(input, candidates, legacy);
              if (error) return yield* error;
              const previous = candidates.find((c) => c.revisionId === revisionOf);
              if (
                attachment &&
                (!Claims.attachmentIsPendingUpload(attachment) ||
                  !uploadOwners.owns(attachment.id, McpInvocationContext.pendingUploadOwner(scope)))
              ) {
                return yield* invalidPublication(
                  "Publish only a pending upload prepared in this thread.",
                );
              }
              const claim = (pending: ChatAttachment) =>
                Claims.claimPendingAttachments({
                  threadId: thread.threadId,
                  attachments: [pending],
                }).pipe(Effect.mapError((error) => invalidPublication(error.message)));
              const publish = (pending: ChatAttachment) =>
                Effect.gen(function* () {
                  const claimed = yield* claim(pending);
                  const { id, name, mimeType, sizeBytes } = claimed.attachments[0]!;
                  const file = {
                    id,
                    name,
                    mimeType,
                    sizeBytes: Math.min(sizeBytes, PROVIDER_SEND_TURN_MAX_FILE_BYTES),
                    ...(sizeBytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES && {
                      fullSizeBytes: sizeBytes,
                    }),
                    fileId: previous?.fileId ?? id,
                    version: (previous?.version ?? 0) + 1,
                    ...(previous ? { revisionOf: previous.revisionId } : {}),
                  };
                  const entry = {
                    messageId: context.messageId,
                    requestId: clientRequestId,
                    fingerprint,
                    sourcePath: path,
                    scope: input.scope ?? name,
                    file,
                  };
                  yield* index.append(entry).pipe(
                    Effect.onError(() => Claims.releaseClaimedAttachments(claimed.claimedPaths)),
                    Effect.uninterruptible,
                  );
                  if (attachment) yield* uploadOwners.forget(attachment.id);
                  return yield* result(entry);
                });
              if (attachment) return yield* publish(attachment);
              return yield* Effect.acquireUseRelease(
                capture(path!, deliveryEnabled(context).pipe(Effect.orElseSucceed(() => false))),
                (pending) =>
                  publish(pending).pipe(
                    Effect.catch((error) =>
                      Effect.gen(function* () {
                        const retry = yield* index.retain(pending);
                        return yield* new OrchestratorMcpFailure({
                          code: error.code,
                          message: retry
                            ? "Only on this computer · Not saved. Retry with path: " +
                              JSON.stringify(retry)
                            : "Not saved. No recovery copy was made. Retry from the original while it exists.",
                        });
                      }),
                    ),
                  ),
                (pending) => Upload.deletePendingAttachment(pending.id),
              );
            }),
          );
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
            const { commandId, messageId } = yield* attachmentSendIds(
              scope,
              projection.thread.id,
              input,
            );
            const result = yield* sendToThread({
              retryable: input.clientRequestId !== undefined,
              scope: { person: actingPerson({ scope, caller }), purpose: "control" },
              threadId: projection.thread.id,
              commandId,
              messageId,
              ...McpInvocationContext.messageSender(scope, caller, projection.thread),
              text: McpInvocationContext.withPeerSenderNote(scope, input.message ?? ""),
              attachments,
              mode: "auto",
              createdBy: "agent",
              creationSource: "mcp",
            }).pipe(
              Effect.mapError((error) => {
                switch (error._tag) {
                  case "AttachmentSendConflictError":
                    return new OrchestratorMcpFailure({
                      code: "invalid_request",
                      message: error.message,
                    });
                  case "AttachmentClaimError":
                    return new OrchestratorMcpFailure({
                      code: "orchestration_error",
                      message: error.message,
                    });
                  default:
                    return isThreadManagementError(error)
                      ? threadManagementFailure(error)
                      : dispatchFailure(error);
                }
              }),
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
