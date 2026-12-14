/** Public MCP identity; implementations keep upstream tool names. */
export const T3_MCP_SERVER_NAME = "seszat";
const PUBLIC_TOOL_PREFIX = "seszat_";

export function publicT3McpToolName(name: string): string {
  return name.startsWith("t3_") ? PUBLIC_TOOL_PREFIX + name.slice(3) : name;
}

/** Only apply to application-authored instructions, never user content. */
export function publicT3McpInstructions(text: string): string {
  return text.replace(/\bt3_[a-z0-9_]+/g, publicT3McpToolName);
}

export function qualifiedT3McpToolName(name: string): string {
  return `mcp__${T3_MCP_SERVER_NAME}__${publicT3McpToolName(name)}`;
}

// Display/identity recovery also reads persisted upstream provider activity.
export const T3_MCP_SERVER_ALIASES = new Set([
  T3_MCP_SERVER_NAME,
  "seszat-direct",
  "seszat_direct",
  "t3-code",
  "t3_code",
  "t3code",
  "t3-code-direct",
  "t3_code_direct",
]);
// ACP providers use server-first and tool-first labels with different separators.
// Callers gate these loose matches on the known tool inventory.
export const T3_MCP_SERVER_ALIAS_EXACT = /^(?:seszat|t3[-_ ]?code)$/i;
export const T3_MCP_TITLE_CALL =
  /^(?:@|mcp[-_]{1,2})?(?:seszat|t3[-_ ]?code)[-_.:/ ]{1,3}(?<tool>[A-Za-z0-9][A-Za-z0-9_.-]*)(?::.*)?$/i;
export const T3_MCP_TITLE_SUFFIX_CALL =
  /^(?<tool>[A-Za-z0-9][A-Za-z0-9_.-]*?)(?: \((?:seszat|t3[-_ ]?code) MCP Server\)(?::|$)|[-_.](?:seszat|t3[-_ ]?code)$)/i;
export const T3_MCP_NAMESPACED_TOOL =
  /^(?<server>seszat(?:[-_]direct)?|t3[-_]code[-_]direct|t3-code|t3_code|t3code)(?:[.:/]|\s*·\s*)(?<tool>.+)$/i;
