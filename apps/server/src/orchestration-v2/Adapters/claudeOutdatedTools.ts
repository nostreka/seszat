import * as Effect from "effect/Effect";
import { FetchHttpClient, HttpClient, HttpClientRequest } from "effect/http";

import { field } from "../unknownField.ts";

export interface ClaudeToolDefinition {
  readonly name: string;
  readonly description: string;
  readonly input_schema: unknown;
}

const NOTE_INTRO =
  "These tools changed since this conversation loaded them. Loading them again still shows the old definition, so follow the current one here:";

function toolDefinition(value: unknown): ClaudeToolDefinition | undefined {
  const name = field(value, "name");
  const input_schema = field(value, "input_schema");
  if (typeof name !== "string" || input_schema === undefined) return undefined;
  const description = field(value, "description");
  return { name, description: typeof description === "string" ? description : "", input_schema };
}

function parseJson(text: string): unknown {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

// Key order carries no meaning in a JSON schema.
const fingerprint = (tool: ClaudeToolDefinition) =>
  JSON.stringify([tool.description, tool.input_schema], (_key, value: unknown) =>
    typeof value === "object" && value !== null && !Array.isArray(value)
      ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => (a < b ? -1 : 1)))
      : value,
  );

/**
 * Claude Code saves each definition ToolSearch loads and replays it until the conversation
 * compacts, to keep the prompt cache. Reads a transcript for the definitions Claude holds now,
 * including those an earlier note gave it.
 */
export function createClaudeLoadedToolsCollector() {
  const loaded = new Map<string, ClaudeToolDefinition>();
  const add = (value: unknown) => {
    const tool = toolDefinition(value);
    if (tool !== undefined) loaded.set(tool.name, tool);
  };
  return {
    push(line: string): void {
      // Transcripts reach hundreds of megabytes; parse only the lines that can matter.
      if (
        !line.includes('"compact_boundary"') &&
        !line.includes('"deferred_tools_record"') &&
        !line.includes(NOTE_INTRO)
      ) {
        return;
      }
      const entry = parseJson(line);
      if (field(entry, "isSidechain") === true) return;
      if (field(entry, "type") === "system" && field(entry, "subtype") === "compact_boundary") {
        loaded.clear();
        return;
      }
      const attachment = field(entry, "attachment");
      const type = field(attachment, "type");
      if (type === "deferred_tools_record") {
        const entries = field(attachment, "entries");
        if (Array.isArray(entries)) entries.forEach(add);
      } else if (type === "hook_additional_context") {
        const content = field(attachment, "content");
        if (!Array.isArray(content)) return;
        for (const text of content) {
          if (typeof text !== "string" || !text.startsWith(NOTE_INTRO)) continue;
          text.split("\n").slice(1).map(parseJson).forEach(add);
        }
      }
    },
    /** The note naming the loaded tools that `current` defines differently, if there are any. */
    note(current: ReadonlyArray<ClaudeToolDefinition>): string | undefined {
      const changed = current.filter((tool) => {
        const held = loaded.get(tool.name);
        return held !== undefined && fingerprint(held) !== fingerprint(tool);
      });
      return changed.length === 0
        ? undefined
        : [NOTE_INTRO, ...changed.map((tool) => JSON.stringify(tool))].join("\n");
    },
  };
}

const MCP_PROTOCOL_VERSION = "2026-07-28";

/** The tools Seszat's MCP server lists to this session now, under the names Claude gives them. */
export const listCurrentClaudeTools = Effect.fn("listCurrentClaudeTools")(function* (input: {
  readonly endpoint: string;
  readonly authorizationHeader: string;
  readonly qualifiedName: (tool: string) => string;
}) {
  const response = yield* HttpClientRequest.post(input.endpoint).pipe(
    HttpClientRequest.setHeaders({
      Authorization: input.authorizationHeader,
      accept: "application/json, text/event-stream",
      "mcp-method": "tools/list",
      "mcp-protocol-version": MCP_PROTOCOL_VERSION,
    }),
    HttpClientRequest.bodyJsonUnsafe({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/list",
      params: {
        _meta: {
          "io.modelcontextprotocol/protocolVersion": MCP_PROTOCOL_VERSION,
          "io.modelcontextprotocol/clientCapabilities": {},
          "io.modelcontextprotocol/clientInfo": { name: "seszat", version: "1" },
        },
      },
    }),
    HttpClient.execute,
  );
  const tools = field(field(yield* response.json, "result"), "tools");
  return (Array.isArray(tools) ? tools : []).flatMap((tool): Array<ClaudeToolDefinition> => {
    const name = field(tool, "name");
    const definition = toolDefinition({
      name: typeof name === "string" ? input.qualifiedName(name) : undefined,
      description: field(tool, "description"),
      input_schema: field(tool, "inputSchema"),
    });
    return definition === undefined ? [] : [definition];
  });
}, Effect.provide(FetchHttpClient.layer));
