import { T3_MCP_SERVER_NAME } from "@seszat/contracts/t3McpNaming";

import type { ProviderAdapterRuntimePolicy } from "./ProviderAdapter.ts";

/** Session-invariant; harnesses with a native system-prompt append can carry it once per session. */
export const PULL_REQUEST_LINKING_INSTRUCTIONS = `<pull_request_linking>
When the ${T3_MCP_SERVER_NAME} MCP server exposes link_pull_request, you must use it to register every pull request you create or work on for this thread. Call link_pull_request with the full PR URL immediately after creating a PR or starting work on an existing PR. For a stack, call it for every layer, not just the current branch or the top PR. This applies when creating or updating PRs through gh, gh stack, another CLI, or the host API: those operations do not register the PRs with this thread. Linking an already-linked PR is safe. Before finishing PR work, call list_thread_pull_requests and link any PR from your work that is missing. Do not link unrelated PRs mentioned only as background. If a linking call fails, report that failure instead of claiming the PR is linked.
Once a tool accepts a PR for review or merge, do not wait for it or watch it. The tool calls you back if it needs you.
When you are responsible for monitoring a PR, including when asked to watch or babysit it, call watch_pull_request if available. When you also need the base branch's CI after the merge, watch with until "merge-checks". Act on passing or failing checks in the result now. Seszat wakes you on later changes to checks, comments, or conflicts. Do not poll or run your own watcher.
After handing over a PR or starting a watch, continue work already requested in this thread that can proceed without the result, even within the same task. End your turn when no such work remains. When you hand the work back to the user, call unwatch_pull_request first so the thread returns to their inbox.
</pull_request_linking>`;

/**
 * What a harness's native system-prompt append carries instead of the prompt: the owner's
 * instructions it opened with, then the linking instructions.
 */
export function buildSessionSystemPrompt(ownerInstructions: string | undefined): string {
  return !ownerInstructions
    ? PULL_REQUEST_LINKING_INSTRUCTIONS
    : `${ownerInstructions}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`;
}

/** Omit model and effort when the harness manages them dynamically. */
export function buildRuntimeInstructions(runtime: {
  readonly harness: string;
  readonly model?: string | undefined;
  readonly modelName?: string | undefined;
  readonly reasoningEffort?: string | undefined;
  /** True when the session's system prompt carries `buildSessionSystemPrompt` instead. */
  readonly sessionCarriesInstructions?: boolean;
  /** Adds the folder list of a multi-folder thread and the thread owner's instructions. */
  readonly runtimePolicy?:
    | Pick<ProviderAdapterRuntimePolicy, "cwd" | "workspace" | "ownerInstructions">
    | undefined;
}): string {
  const harness = toSingleLine(runtime.harness);
  const model = toSingleLine(runtime.model ?? "");
  const modelName = toSingleLine(runtime.modelName ?? "");
  const effort = toSingleLine(runtime.reasoningEffort ?? "");
  const modelLabel =
    modelName && modelName !== model ? `${modelName} (model slug: ${model})` : model;
  const modelInfo = model && model !== "auto" && model !== "default" ? `, as ${modelLabel}` : "";
  const effortInfo = effort ? ` with ${effort} reasoning effort` : "";
  const runtimeInfo = `<runtime_info>In case you're asked: you are running in Seszat through the ${harness} harness${modelInfo}${effortInfo}. No need to mention this otherwise. Cite source code by absolute path, e.g. [http.ts:42](/abs/path/http.ts:42). For a result the person should keep, publish each final file once in this conversation with seszat_attachment_publish (html_render for an inline page). A local link or Markdown embed is only a preview. Do not add one beside a publication. Before publishing, even after compaction, check seszat_document_list by extension when available. Match the purpose across turns and renames. Update with that row's publishTool and latest revisionId as revisionOf. Use 'new' for a separate variant. Follow the available tool schema. Only delivery.state confirmed means saved in Files. Report pending or failed as such. Without that status, report only the attachment or temporary local access you actually provided.</runtime_info>`;
  const workspace =
    runtime.runtimePolicy === undefined ? "" : buildWorkspaceInstructions(runtime.runtimePolicy);
  const linked =
    runtime.sessionCarriesInstructions === true
      ? runtimeInfo
      : `${runtimeInfo}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`;
  const owner =
    runtime.sessionCarriesInstructions === true
      ? undefined
      : runtime.runtimePolicy?.ownerInstructions;
  return [
    ...(owner === undefined ? [] : [owner]),
    linked,
    ...(workspace === "" ? [] : [workspace]),
  ].join("\n\n");
}

function toSingleLine(value: string): string {
  return value.replaceAll(/\s+/g, " ").trim();
}

// Codex truncates context entries over 4,000 bytes, and this block is sent as its own entry.
const WORKSPACE_INSTRUCTIONS_MAX_BYTES = 3_600;
const FOLDER_NAME_MAX_LENGTH = 64;
// Control characters and Unicode line separators would let a name or path add lines.
const LINE_BREAKING = /[\p{Cc}\p{Zl}\p{Zp}]/gu;
const textEncoder = new TextEncoder();

const byteLength = (value: string) => textEncoder.encode(value).length;

/** Names come from users and disk; keep each one a short label that cannot close the block. */
function folderLabel(name: string): string {
  const label = Array.from(
    name.replaceAll(LINE_BREAKING, " ").replaceAll(/[<>`]/g, " ").replaceAll(/\s+/g, " ").trim(),
  );
  if (label.length === 0) return "folder";
  return label.length > FOLDER_NAME_MAX_LENGTH
    ? `${label.slice(0, FOLDER_NAME_MAX_LENGTH - 1).join("")}…`
    : label.join("");
}

const folderPath = (value: string) =>
  value.replaceAll(LINE_BREAKING, "?").replaceAll("<", "‹").replaceAll(">", "›");

/** Lists a multi-folder thread's folders. Empty for single-folder threads, so their text is unchanged. */
export function buildWorkspaceInstructions(
  runtimePolicy: Pick<ProviderAdapterRuntimePolicy, "cwd" | "workspace">,
): string {
  const workspace = runtimePolicy.workspace;
  if (workspace === undefined || workspace.folders.length === 0) return "";
  const head = [
    "<workspace_folders>",
    "This project spans several folders. Each Git repository has its own history and branches: run Git commands inside the repository you change, and commit each one separately.",
    ...(runtimePolicy.cwd === null
      ? []
      : [`- Your working directory: ${folderPath(runtimePolicy.cwd)}`]),
  ];
  const tail = ["</workspace_folders>"];
  const entries = workspace.folders.map(
    (folder) =>
      `- ${folderLabel(folder.name)} (${folder.isGitRepository ? "Git repository" : "folder"}): ${folderPath(folder.path)}`,
  );
  // Reserve room for the line that counts folders left out.
  let budget = WORKSPACE_INSTRUCTIONS_MAX_BYTES - byteLength([...head, ...tail].join("\n")) - 32;
  const shown: Array<string> = [];
  for (const entry of entries) {
    budget -= byteLength(entry) + 1;
    if (budget < 0) break;
    shown.push(entry);
  }
  const hidden = entries.length - shown.length;
  return [...head, ...shown, ...(hidden > 0 ? [`- Not listed: ${hidden} more`] : []), ...tail].join(
    "\n",
  );
}
