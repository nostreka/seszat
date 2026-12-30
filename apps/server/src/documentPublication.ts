import { OrchestratorMcpClientRequestId, OrchestratorMcpFailure } from "@seszat/contracts";
import * as Schema from "effect/Schema";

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
