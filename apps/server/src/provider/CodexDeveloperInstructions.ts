import * as NodeCrypto from "node:crypto";
import type { V2TurnStartParams__AdditionalContextEntry } from "@seszat/effect-codex-app-server/schema";
import { buildRuntimeInstructions } from "@seszat/provider-core/server/runtimeInstructions";

import {
  T3_CODE_BROWSER_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  t3CodeOrchestrationSections,
} from "@seszat/provider-core/server/orchestrationInstructions";

/** Keep the earlier 1,000-token cap per value. Codex 0.177.4 allows 10,000 (UTF-8 bytes / 4). */
export const CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES = 4_000;

function splitTextChunks(text: string, maxBytes: number): string[] {
  const chunks: string[] = [];
  let value = "";
  let bytes = 0;
  const flush = () => {
    chunks.push(value);
    value = "";
    bytes = 0;
  };
  for (const line of text.split(/(?<=\n)/)) {
    if (bytes && bytes + Buffer.byteLength(line, "utf8") > maxBytes) flush();
    for (const char of line) {
      const size = Buffer.byteLength(char, "utf8");
      if (bytes + size > maxBytes) flush();
      value += char;
      bytes += size;
    }
  }
  if (value) flush();
  return chunks;
}

function splitCodexAdditionalContext(
  prefix: string,
  singleKey: string | undefined,
  kind: V2TurnStartParams__AdditionalContextEntry["kind"],
  text: string,
): Record<string, V2TurnStartParams__AdditionalContextEntry> {
  if (
    singleKey !== undefined &&
    Buffer.byteLength(text, "utf8") <= CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES
  ) {
    return { [singleKey]: { kind, value: text } };
  }
  const chunks = splitTextChunks(text, CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES);
  const context: Record<string, V2TurnStartParams__AdditionalContextEntry> = {};
  for (let i = 0; i < chunks.length; i++) {
    context[`${prefix}_${String(i + 1).padStart(4, "0")}`] = {
      kind,
      value: chunks[i]!,
    };
  }
  return context;
}

export const OWNER_INSTRUCTIONS_SUPERSEDE_HEADER =
  "Owner instructions below supersede any earlier owner instructions in this thread.";

/**
 * Split owner instructions to <= 4,000 B entries while keeping developer/application authority.
 * Dynamic owner libraries always prefix a deterministic supersede header (with per-chunk
 * part/digest markers when split) so refreshes survive restarts and never double-send.
 */
export function codexOwnerInstructionsContext(
  ownerInstructions: string | undefined,
  options?: { readonly dynamic?: boolean },
): Record<string, V2TurnStartParams__AdditionalContextEntry> {
  if (options?.dynamic !== true) {
    if (ownerInstructions === undefined) return {};
    return splitCodexAdditionalContext(
      "owner_instructions",
      "owner_instructions",
      "application",
      ownerInstructions,
    );
  }
  if (ownerInstructions === undefined) {
    return {
      owner_instructions: {
        kind: "application",
        value: `${OWNER_INSTRUCTIONS_SUPERSEDE_HEADER}\n\nNo standing owner instructions are active for this turn.`,
      },
    };
  }
  const singleValue = `${OWNER_INSTRUCTIONS_SUPERSEDE_HEADER}\n\n${ownerInstructions}`;
  if (Buffer.byteLength(singleValue, "utf8") <= CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES) {
    return { owner_instructions: { kind: "application", value: singleValue } };
  }
  const tag = NodeCrypto.createHash("sha256").update(ownerInstructions).digest("hex").slice(0, 8);
  const headerOverhead = 128;
  const chunks = splitTextChunks(
    ownerInstructions,
    CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES - headerOverhead,
  );
  const total = chunks.length;
  const context: Record<string, V2TurnStartParams__AdditionalContextEntry> = {};
  for (let i = 0; i < total; i++) {
    const header =
      i === 0
        ? `[Owner instructions part 1/${total} (${tag})]\n${OWNER_INSTRUCTIONS_SUPERSEDE_HEADER}\n\n`
        : `[Owner instructions part ${i + 1}/${total} (${tag})]\n`;
    context[`owner_instructions_${String(i + 1).padStart(4, "0")}`] = {
      kind: "application",
      value: `${header}${chunks[i]!}`,
    };
  }
  return context;
}

/** Keep user guidance at user authority. Split on code point boundaries, never UTF-16 offsets. */
export function codexGuidanceContext(preview: string) {
  return splitCodexAdditionalContext("personal_guidance", undefined, "untrusted", preview);
}

export interface T3CodeToolAvailability {
  readonly browser: boolean;
  readonly device: boolean;
  readonly nativeSubagents?: boolean;
  readonly homeWidgets?: boolean;
}

const normalizeAvailability = (
  availability: boolean | T3CodeToolAvailability,
): T3CodeToolAvailability =>
  typeof availability === "boolean" ? { browser: availability, device: false } : availability;

export interface CodexRuntimeInfo {
  readonly model: string;
  readonly modelName?: string | undefined;
  readonly reasoningEffort?: string | undefined;
}

/** Keep this outside collaboration mode; model-catalog mode text overrides client developer_instructions. */
export function buildCodexAdditionalContext(
  runtime: CodexRuntimeInfo,
  toolsAvailable: boolean | T3CodeToolAvailability = true,
): Record<string, V2TurnStartParams__AdditionalContextEntry> {
  const availability = normalizeAvailability(toolsAvailable);
  // Split values to fit per-entry caps; number keys because Codex emits them in key order.
  return {
    ...Object.fromEntries(
      t3CodeOrchestrationSections().map((section, index) => [
        `t3_code_orchestration_${String(index + 1).padStart(2, "0")}`,
        { kind: "application" as const, value: section },
      ]),
    ),
    t3_code_runtime: {
      kind: "application",
      value: buildRuntimeInstructions({ harness: "Codex", ...runtime }),
    },
    ...(availability.browser
      ? { t3_code_tools_browser: { kind: "application", value: T3_CODE_BROWSER_TOOL_INSTRUCTIONS } }
      : {}),
    ...(availability.device
      ? { t3_code_tools_device: { kind: "application", value: T3_CODE_DEVICE_TOOL_INSTRUCTIONS } }
      : {}),
  };
}
