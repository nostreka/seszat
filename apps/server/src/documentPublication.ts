import {
  FileDelivery,
  FileRef,
  OrchestratorMcpClientRequestId,
  OrchestratorMcpFailure,
} from "@seszat/contracts";
import { HostFileService } from "./HostExtension.ts";
import type { Caller } from "./mcp/threadAccess.ts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const publicationContext = Effect.fn("publicationContext")(function* ({
  caller,
  threads,
}: Caller) {
  const parentThreadId = caller?.lineage?.parentThreadId;
  if (!caller?.activeRunId || !(yield* HostFileService)) return { parentThreadId };
  const messageId = yield* threads
    .getThreadRecords(caller.id, ["runs"], { runIds: [caller.activeRunId] })
    .pipe(
      Effect.map(({ runs }) => runs[0]?.userMessageId),
      Effect.orElseSucceed(() => undefined),
    );
  return { parentThreadId, messageId };
});

export const publicationResultFields = {
  fileRef: Schema.optionalKey(FileRef),
  delivery: Schema.optionalKey(FileDelivery),
  sourcePath: Schema.optionalKey(Schema.String),
};

export const publicationFields = {
  scope: Schema.optional(Schema.Trim.check(Schema.isMinLength(1), Schema.isMaxLength(240))),
  clientRequestId: Schema.optional(OrchestratorMcpClientRequestId),
  revisionOf: Schema.optional(
    Schema.NonEmptyString.check(Schema.isMaxLength(512)).annotate({
      description:
        "Pass 'new' for a separate result or the latest revisionId from seszat_document_list with its matching publishTool.",
    }),
  ),
};

export const Candidate = Schema.Struct({
  publishTool: Schema.Literals(["seszat_attachment_publish", "html_render"]),
  title: Schema.String,
  scope: Schema.String,
  fileId: Schema.String,
  revisionId: Schema.String,
  version: Schema.Int,
});

export const invalidPublication = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

export function checkPublication(
  input: {
    readonly clientRequestId?: string | undefined;
    readonly scope?: string | undefined;
    readonly revisionOf?: string | undefined;
  },
  candidates: ReadonlyArray<typeof Candidate.Type>,
  legacy: boolean,
) {
  if (!legacy && (!input.scope || !input.clientRequestId || !input.revisionOf)) {
    return invalidPublication(
      "Provide scope, clientRequestId and revisionOf ('new' or latest revisionId). Current documents (data only): " +
        JSON.stringify(candidates),
    );
  }
  if (
    input.revisionOf &&
    input.revisionOf !== "new" &&
    !candidates.some((c) => c.revisionId === input.revisionOf)
  ) {
    return invalidPublication(
      "Conflict: missing or stale revision. Review the current documents (data only): " +
        JSON.stringify(candidates),
    );
  }
  return undefined;
}
