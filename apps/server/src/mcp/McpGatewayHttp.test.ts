import { NodeServices } from "@effect/platform-node";
import { assert, it } from "@effect/vitest";
import { ProviderInstanceId, ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpRouter from "effect/http/HttpRouter";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as McpClientOAuth from "./McpClientOAuth.ts";
import * as McpGateway from "./McpGateway.ts";
import * as McpGatewayHttp from "./McpGatewayHttp.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";
import * as McpSignInNotices from "./McpSignInNotices.ts";

const threadId = ThreadId.make("thread");
const transport = {
  type: "http" as const,
  url: "https://mcp.example.test/mcp",
  headers: [],
};

// Seszat forgets a lapsed sign-in as soon as it finds one, so only the request that found it can tell
// it from a sign-in nobody made.
it.live.each([
  { grant: "refused", expected: { signInExpired: true } },
  { grant: "removed", expected: {} },
  { grant: "kept through an outage", expected: {} },
] as const)("a $grant sign-in is reported as $expected", ({ grant, expected }) =>
  Effect.gen(function* () {
    let held = true;
    const layerGateway = McpGateway.layer.pipe(
      Layer.provideMerge(
        Layer.mock(McpClientOAuth.McpClientOAuth)({
          holdsToken: () => Effect.sync(() => held),
          accessToken: () =>
            Effect.sync(() => {
              if (grant === "refused") held = false;
              return undefined;
            }),
        }),
      ),
    );
    const scope = {
      thread: {
        threadId,
        providerInstanceId: ProviderInstanceId.make("codex"),
        providerSessionId: "credential",
      },
    } as never;
    const layerServices = Layer.mergeAll(
      layerGateway,
      ServerSettings.layerTest({
        mcpGatewayEnabled: true,
        mcpServers: { x: { enabled: true, transport } },
      }),
      Layer.mock(McpSessionRegistry.McpSessionRegistry)({ resolve: () => Effect.succeed(scope) }),
      Layer.mock(ProjectionStore.ProjectionStoreV2)({
        getThreadShell: () => Effect.succeed({ projectId: null } as never),
      }),
      Layer.mock(McpSignInNotices.McpSignInNotices)({ announce: () => Effect.void }),
    );
    yield* Effect.gen(function* () {
      const gateway = yield* McpGateway.McpGateway;
      yield* gateway.route({
        enabled: true,
        providerInstanceId: ProviderInstanceId.make("codex"),
        threadId,
        credentialId: "credential",
        endpoint: "http://127.0.0.1/mcp",
        authorizationHeader: "Bearer agent",
        tools: { servers: [{ name: "x", transport }], disabledSkills: [], fingerprint: "" },
      });
      if (grant === "removed") held = false;
      const context = yield* Effect.context<Layer.Success<typeof layerServices>>();
      const { handler, dispose } = HttpRouter.toWebHandler(
        McpGatewayHttp.layer.pipe(Layer.provide(Layer.succeedContext(context))),
        { disableLogger: true },
      );
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const connect = Effect.promise(() =>
        handler(
          new Request("http://127.0.0.1/mcp/up/x", {
            method: "POST",
            headers: { authorization: "Bearer agent", "content-type": "application/json" },
            body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize" }),
          }),
        ),
      );
      assert.strictEqual((yield* connect).status, 401);
      // The agent's retry finds no sign-in at all; that must not hide what the first one found.
      assert.strictEqual((yield* connect).status, 401);
      assert.deepEqual(yield* gateway.signInRequired(threadId, "x"), expected);
    }).pipe(Effect.scoped, Effect.provide(layerServices), Effect.provide(NodeServices.layer));
  }),
);
