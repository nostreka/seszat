import { MessageId, type OrchestrationV2TurnItem, type RunId } from "@seszat/contracts";
import {
  extractMarkdownLinkHrefs,
  markdownDestinationHostPath,
} from "@seszat/shared/markdownLinks";
import { htmlRenderFromToolItem, publishedFileFromToolItem } from "@seszat/shared/toolOutput";

const correctionPrefix = "message:temporary-output:";
export const temporaryOutputWarning =
  "Only on this computer · Not saved. The temporary link in this answer may expire during cleanup. If no attachment follows, ask the agent to retry while the file is available.";

export function correctionRequest(runId: RunId) {
  return {
    messageId: MessageId.make(`${correctionPrefix}${runId}`),
    delivery: "message_text" as const,
    notification: {
      source: { kind: "background_task" as const },
      sourceRunId: runId,
      outcome: "updated" as const,
      summary: "Check temporary file delivery",
    },
    // Never interpolate a Markdown destination into an instruction.
    detail: [
      "Check the temporary links in your preceding answer. A link alone never authorizes sharing.",
      "For each result you created for the user and may share, check for an existing delivery first.",
      "Check seszat_document_list by extension. For an update use the row's publishTool and set revisionOf to its latest revisionId.",
      'For a separate result use revisionOf "new". Use seszat_attachment_publish for files, including HTML attachments, and html_render for inline pages. Give a short scope and stable clientRequestId.',
      "Otherwise mark the link as a reference. Never upload private originals, secrets, code references or symlinks.",
      "If delivery fails, report the actual local recovery path if returned, otherwise warn that cleanup may remove the original.",
    ].join(" "),
  };
}

type Answer = Extract<OrchestrationV2TurnItem, { type: "assistant_message" }>;
type Tool = Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>;

/** Observe root snapshots only. No path in an answer is opened, resolved on disk or copied. */
export function trackTemporaryOutput(messageId: MessageId) {
  if (messageId.startsWith(correctionPrefix)) return undefined;
  let answer = "";
  const published = new Set<string>();
  return {
    observe(
      item:
        | Pick<Answer, "type" | "text" | "phase" | "delivery" | "streaming" | "status">
        | Pick<Tool, "type" | "status" | "toolName" | "input" | "output">,
    ) {
      if (item.status !== "completed") return;
      if (item.type === "assistant_message") {
        if (!item.streaming && !item.delivery && (!item.phase || item.phase === "final_answer")) {
          answer = item.text;
        }
        return;
      }
      const args = item.input;
      if (
        args &&
        typeof args === "object" &&
        "path" in args &&
        typeof args.path === "string" &&
        (publishedFileFromToolItem(item) || htmlRenderFromToolItem(item))
      ) {
        published.add(args.path);
      }
    },
    needsCorrection(root: string | null | undefined) {
      if (!root || !answer.includes("](")) return false;
      const prefix = `${root}/`;
      return extractMarkdownLinkHrefs(answer).some((href) => {
        const path = markdownDestinationHostPath(href);
        if (!path?.startsWith(prefix) || published.has(path)) return false;
        const relative = path.slice(prefix.length);
        return (
          !/[\\\p{Cc}]/u.test(relative) &&
          relative.split("/").every((part) => part && !part.startsWith(".")) &&
          /\.(?:pdf|docx?|xlsx?|pptx?|od[stp]|rtf|txt|csv|tsv|html?|md|zip|png|jpe?g|webp|gif|svg|mp[34]|mov|webm|wav)$/i.test(
            relative,
          )
        );
      });
    },
  };
}
