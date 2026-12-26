interface McpRequest {
  readonly method?: unknown;
  readonly params?: unknown;
}

/** 2026-07-28 requests name their protocol in `_meta` instead of negotiating it with `initialize`. */
export function protocolVersionClaimOf(envelope: McpRequest): string | null {
  const params = envelope.params;
  const meta =
    typeof params === "object" && params !== null
      ? (params as { readonly _meta?: unknown })._meta
      : undefined;
  const version =
    typeof meta === "object" && meta !== null
      ? (meta as Record<string, unknown>)["io.modelcontextprotocol/protocolVersion"]
      : undefined;
  return typeof version === "string" && version.length > 0 ? version : null;
}

const BASE64_HEADER_PREFIX = "=?base64?";
const BASE64_HEADER_SUFFIX = "?=";

// https://modelcontextprotocol.io/specification/2026-07-28/basic/transports#custom-headers-from-tool-parameters
const routingHeaderValue = (value: string) =>
  /^[\x20-\x7e]*$/.test(value) &&
  value.trim() === value &&
  !(value.startsWith(BASE64_HEADER_PREFIX) && value.endsWith(BASE64_HEADER_SUFFIX))
    ? value
    : `${BASE64_HEADER_PREFIX}${Buffer.from(value, "utf8").toString("base64")}${BASE64_HEADER_SUFFIX}`;

/** The 2026-07-28 transport requires `Mcp-Method`, and `Mcp-Name` for named targets. */
export function routingHeadersOf(envelope: McpRequest): Record<string, string> {
  const method = envelope.method;
  if (typeof method !== "string") return {};
  const params = envelope.params;
  const target =
    typeof params === "object" && params !== null
      ? (params as Record<string, unknown>)[method === "resources/read" ? "uri" : "name"]
      : undefined;
  const named = method === "tools/call" || method === "prompts/get" || method === "resources/read";
  return named && typeof target === "string"
    ? { "mcp-method": method, "mcp-name": routingHeaderValue(target) }
    : { "mcp-method": method };
}
