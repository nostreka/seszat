/** Shown for a message that matches nothing below. */
const MCP_STARTUP_REASON_WITHHELD =
  "The full message is not shown, because it may contain private data.";

const SYSTEM_ERRORS: Readonly<Record<string, string>> = {
  ENOENT: "No such file or directory",
  EACCES: "Permission denied",
  ECONNREFUSED: "Connection refused",
  ECONNRESET: "Connection reset",
  ENOTFOUND: "Address not found",
  EAI_AGAIN: "Address not found",
  ETIMEDOUT: "Connection timed out",
  EHOSTUNREACH: "Host unreachable",
};

/**
 * Why an agent couldn't start an MCP server, in words that are safe to show. Codex repeats the body
 * of a server's HTTP response, and Claude Code a local server's own error, so any part of the message
 * can be a secret that no pattern recognizes. Only facts recognized here leave it.
 */
export function mcpStartupReason(error: string | null | undefined): string | null {
  if (!error?.trim()) return null;
  const unset = /\bEnvironment variable ([A-Za-z_]\w{0,63}) for MCP server '[^']*' is not set/.exec(
    error,
  );
  if (unset) return `Environment variable ${unset[1]} is not set`;
  const timeout = /\btimed out after (\d{1,9}) ?(ms|seconds?)\b/.exec(error);
  if (timeout) return `Timed out after ${timeout[1]} ${timeout[2]}`;
  const code =
    /\b(?:ENOENT|EACCES|ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|ETIMEDOUT|EHOSTUNREACH)\b/.exec(
      error,
    )?.[0];
  if (code) return SYSTEM_ERRORS[code]!;
  const system =
    /\b(No such file or directory|Permission denied|Exec format error) \(os error \d+\)/.exec(
      error,
    );
  if (system) return system[1]!;
  const status = /\bHTTP ([1-5]\d{2})\b/.exec(error);
  if (status) return `HTTP ${status[1]}`;
  if (/\berror sending request\b|^\w+Error dialing /.test(error))
    return "Could not connect to the server";
  const rpc = /\bJSON-RPC error: (-?\d{1,6})\b/.exec(error);
  if (rpc) return `The server answered with an error (${rpc[1]})`;
  if (/\bconnection closed\b/i.test(error)) return "The server closed the connection";
  return MCP_STARTUP_REASON_WITHHELD;
}
