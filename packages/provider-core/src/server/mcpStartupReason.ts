import * as NodeUtil from "node:util";
import type { McpStartupReason, McpStartupReasonCode } from "@seszat/contracts";

const MAX_MESSAGE_LENGTH = 4_000;

const SYSTEM_ERRORS: Readonly<Record<string, McpStartupReasonCode>> = {
  ENOENT: "not-found",
  EACCES: "permission-denied",
  ECONNREFUSED: "connection-refused",
  ECONNRESET: "connection-closed",
  ENOTFOUND: "address-not-found",
  EAI_AGAIN: "address-not-found",
  ETIMEDOUT: "unreachable",
  EHOSTUNREACH: "unreachable",
  "No such file or directory": "not-found",
  "Permission denied": "permission-denied",
  "Exec format error": "not-executable",
};

/**
 * Why an agent couldn't start an MCP server, without anything private. Codex repeats the body of a
 * server's HTTP response, and Claude Code a local server's own error, so any part of the message can
 * be a secret that no pattern recognizes. Only facts recognized here are sent to clients.
 */
export function mcpStartupReason(message: string): McpStartupReason | undefined {
  const reason = (code: McpStartupReasonCode, value?: string): McpStartupReason => ({
    code,
    ...(value === undefined ? {} : { value }),
  });
  const unset = /\bEnvironment variable ([A-Za-z_]\w{0,63}) for MCP server '[^']*' is not set/.exec(
    message,
  );
  if (unset) return reason("variable-not-set", unset[1]);
  const timeout = /\btimed out after (\d{1,9}) ?(ms|seconds?)\b/.exec(message);
  if (timeout)
    return reason("timeout", String(Number(timeout[1]) / (timeout[2] === "ms" ? 1_000 : 1)));
  const system =
    /\b(ENOENT|EACCES|ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|ETIMEDOUT|EHOSTUNREACH)\b/.exec(
      message,
    ) ??
    /\b(No such file or directory|Permission denied|Exec format error) \(os error \d+\)/.exec(
      message,
    );
  if (system) return reason(SYSTEM_ERRORS[system[1]!]!);
  const status = /\bHTTP ([1-5]\d{2})\b/.exec(message);
  if (status) return reason("http-status", status[1]);
  if (/\berror sending request\b|^\w+Error dialing /.test(message)) return reason("unreachable");
  const rpc = /\bJSON-RPC error: (-?\d{1,6})\b/.exec(message);
  if (rpc) return reason("server-error", rpc[1]);
  if (/\bconnection closed\b/i.test(message)) return reason("connection-closed");
  return undefined;
}

/** The whole message as bounded plain text, for the owner who asks for it. */
export function mcpStartupMessage(error: string | null | undefined): string | undefined {
  if (error == null) return undefined;
  // Cut first, so a huge message costs little; escapes only make the text shorter.
  const text = NodeUtil.stripVTControlCharacters(error.slice(0, MAX_MESSAGE_LENGTH * 4))
    .replace(/\r\n?/g, "\n")
    // Invisible controls and direction overrides can make the text read differently than it is.
    .replace(/[^\P{C}\n\t]/gu, "")
    .trim();
  if (text === "") return undefined;
  const characters = Array.from(text);
  return characters.length > MAX_MESSAGE_LENGTH
    ? `${characters.slice(0, MAX_MESSAGE_LENGTH).join("")}…`
    : text;
}
