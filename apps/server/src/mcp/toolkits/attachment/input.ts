import { AgentChatFileAttachment, ChatImageAttachment } from "@seszat/contracts";
import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";

// An agent cannot name a `fileRef`; reused attachments take the stored one.
// Keep screenshot provenance in app metadata; its recursive tree breaks model tool schemas.
export const McpAttachmentInput = Schema.Union([
  ChatImageAttachment.mapFields(
    Struct.omit(["source", "fileRef", "delivery", "reuse", "forwarded"]),
  ),
  AgentChatFileAttachment,
]);
