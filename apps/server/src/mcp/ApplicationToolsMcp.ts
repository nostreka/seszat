import { randomUuidV4 } from "@seszat/provider-core/server/randomUuid";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { type HttpServerRequest, HttpServerResponse } from "effect/http";

import * as ApplicationAgents from "../orchestration-v2/ApplicationAgents.ts";

const decodeMessage = Schema.decodeUnknownOption(
  Schema.Struct({
    jsonrpc: Schema.Literal("2.0"),
    id: Schema.optional(Schema.Union([Schema.String, Schema.Number])),
    method: Schema.String,
    params: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
  }),
);
const decodeCall = Schema.decodeUnknownOption(
  Schema.Struct({
    name: Schema.String,
    arguments: Schema.optional(Schema.Unknown),
    _meta: Schema.optional(
      Schema.Struct({ "claudecode/toolUseId": Schema.optional(Schema.String) }),
    ),
  }),
);
// Since 2026-07-28 a client asks `server/discover` instead of negotiating with `initialize`, and
// each of its requests names the protocol. Some agents speak nothing older.
const STATELESS_PROTOCOL = "2026-07-28";
const namesProtocol = Schema.is(
  Schema.Struct({
    _meta: Schema.Struct({
      "io.modelcontextprotocol/protocolVersion": Schema.Literal(STATELESS_PROTOCOL),
    }),
  }),
);
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

/**
 * What an application agent's own session sees at `/mcp`: the tools its application registered,
 * answered by the turn that is running, and none of Seszat's.
 */
export const respond = Effect.fn("ApplicationToolsMcp.respond")(function* (
  request: HttpServerRequest.HttpServerRequest,
  turn: ApplicationAgents.ApplicationTurnTools | undefined,
) {
  if (request.method !== "POST") return HttpServerResponse.empty({ status: 405 });
  const message = decodeMessage(yield* Effect.orElseSucceed(request.json, () => undefined));
  if (Option.isNone(message)) return HttpServerResponse.empty({ status: 400 });
  const { id, method, params } = message.value;
  if (id === undefined) return HttpServerResponse.empty({ status: 202 });
  const reply = (body: { readonly result: object } | { readonly error: unknown }) =>
    HttpServerResponse.jsonUnsafe({
      jsonrpc: "2.0",
      id,
      ...("result" in body && namesProtocol(params)
        ? {
            result: {
              ...body.result,
              resultType: "complete",
              // The tools are those of the running turn.
              ...(method === "server/discover" || method === "tools/list"
                ? { ttlMs: 0, cacheScope: "private" }
                : {}),
            },
          }
        : body),
    });
  switch (method) {
    case "initialize":
      return reply({
        result: {
          protocolVersion: params?.protocolVersion ?? "2025-06-18",
          capabilities: { tools: {} },
          serverInfo: { name: "Seszat application tools", version: "1" },
        },
      });
    case "server/discover":
      return reply({
        result: {
          supportedVersions: [STATELESS_PROTOCOL, "2025-06-18"],
          capabilities: { tools: {} },
        },
      });
    case "ping":
      return reply({ result: {} });
    case "tools/list":
      return reply({
        result: {
          tools: (turn?.tools ?? []).map(({ name, description, inputSchema }) => ({
            name,
            description,
            inputSchema,
          })),
        },
      });
    case "tools/call": {
      const call = decodeCall(params);
      if (Option.isNone(call))
        return reply({ error: { code: -32602, message: "Invalid tool call." } });
      const outcome = yield* (
        turn === undefined
          ? Effect.fail("The application has no running turn.")
          : turn.call({
              callId: call.value._meta?.["claudecode/toolUseId"] ?? (yield* randomUuidV4),
              name: call.value.name,
              arguments: call.value.arguments ?? {},
            })
      ).pipe(
        Effect.match({
          onFailure: (text) => ({ text, isError: true }),
          onSuccess: (value) => ({ text: encodeJson(value), isError: false }),
        }),
      );
      return reply({
        result: {
          content: [
            { type: "text", text: ApplicationAgents.capApplicationToolResult(outcome.text) },
          ],
          isError: outcome.isError,
        },
      });
    }
    default:
      return reply({ error: { code: -32601, message: `Unknown method ${method}.` } });
  }
});
