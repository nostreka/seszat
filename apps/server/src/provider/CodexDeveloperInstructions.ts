import type { V2TurnStartParams__AdditionalContextEntry } from "@seszat/effect-codex-app-server/schema";
import { buildRuntimeInstructions } from "@seszat/provider-core/server/runtimeInstructions";

import {
  T3_CODE_BROWSER_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  t3CodeOrchestrationSections,
} from "@seszat/provider-core/server/orchestrationInstructions";

/** Keep the earlier 1,000-token cap per value. Codex 0.177.4 allows 10,000 (UTF-8 bytes / 4). */
export const CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES = 4_000;

/** Keep user guidance at user authority. Split on code point boundaries, never UTF-16 offsets. */
export function codexGuidanceContext(preview: string) {
  const context: Record<string, V2TurnStartParams__AdditionalContextEntry> = {};
  let part = 1;
  let value = "";
  let bytes = 0;
  const flush = () => {
    context[`personal_guidance_${String(part++).padStart(4, "0")}`] = {
      kind: "untrusted",
      value,
    };
    value = "";
    bytes = 0;
  };
  // Keep the resource URI and its description together even next to a long instruction.
  for (const line of preview.split(/(?<=\n)/)) {
    if (bytes && bytes + Buffer.byteLength(line) > CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES)
      flush();
    for (const char of line) {
      const size = Buffer.byteLength(char);
      if (bytes + size > CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES) flush();
      value += char;
      bytes += size;
    }
  }
  if (value) flush();
  return context;
}

export interface T3CodeToolAvailability {
  readonly browser: boolean;
  readonly device: boolean;
  readonly nativeSubagents?: boolean;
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
