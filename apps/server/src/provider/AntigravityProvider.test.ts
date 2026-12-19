import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AntigravitySettings,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProviderUsageLimits,
} from "@seszat/contracts";
import type * as EffectAcpSchema from "@seszat/effect-acp/compat";
import type * as AcpSessionRuntime from "@seszat/provider-acp/server/AcpSessionRuntime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import { makeAntigravityProvider } from "./AntigravityProvider.ts";
import * as ProviderHostLive from "./ProviderHostLive.ts";

const initializeResult = {
  protocolVersion: 1,
  agentCapabilities: { sessionCapabilities: { resume: {} } },
  authMethods: [{ id: "oauth-personal", name: "Log in with Google" }],
  agentInfo: { name: "antigravity-acp", title: "Google Antigravity", version: "1.5.28" },
} satisfies EffectAcpSchema.InitializeResponse;

const started = {
  sessionId: "session-1",
  initializeResult,
  sessionSetupResult: { sessionId: "session-1" },
  modelConfigId: undefined,
} satisfies AcpSessionRuntime.AcpSessionRuntimeStartResult;

const layerTest = ProviderHostLive.layer.pipe(
  Layer.provideMerge(
    Layer.mock(BackgroundPolicy.BackgroundPolicy)({
      shouldRunScopeWork: () => Effect.succeed(false),
    }),
  ),
  Layer.provideMerge(ServerSettings.layerTest()),
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provide(
    ServerConfig.layerTest(process.cwd(), { prefix: "seszat-antigravity-provider-test-" }).pipe(
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
  ),
);

it.layer(layerTest)("Antigravity usage limits", (it) => {
  // regression: every session start marks the provider checked, so while sessions started more
  // often than the interval no health check ran and the limits were never read again.
  it.effect("reads limits on the interval while sessions keep starting", () =>
    Effect.gen(function* () {
      const reads = yield* Ref.make(0);
      const probed = yield* Deferred.make<EffectAcpSchema.InitializeResponse>();
      const provider = yield* makeAntigravityProvider(
        Schema.decodeSync(AntigravitySettings)({ enabled: true }),
        {
          stampIdentity: (snapshot) =>
            Effect.succeed({
              ...snapshot,
              instanceId: ProviderInstanceId.make("antigravity-test"),
              driver: ProviderDriverKind.make("antigravity"),
            }),
          probe: Deferred.await(probed),
          supportsTextGeneration: Effect.succeed(true),
          usageAccess: Effect.succeed(true),
          probeUsage: Ref.update(reads, (count) => count + 1).pipe(
            Effect.as({
              checkedAt: "2026-12-19T12:00:00.000Z",
              windows: [
                { id: "gemini-weekly", kind: "weekly", label: "Gemini · Weekly", usedPercent: 40 },
              ],
            } satisfies ServerProviderUsageLimits),
          ),
        },
      );
      const published = yield* Stream.toPull(
        provider.snapshot.streamChanges.pipe(Stream.filter((snapshot) => !!snapshot.usageLimits)),
      );
      yield* Deferred.succeed(probed, initializeResult);
      yield* published;
      // A read is forked, so each check yields to let one start.
      const expectReads = (count: number) =>
        Effect.yieldNow.pipe(
          Effect.andThen(Ref.get(reads)),
          Effect.map((actual) => expect(actual).toBe(count)),
        );
      yield* expectReads(1);

      yield* provider.onSessionStarted(started, "/workspace");
      yield* expectReads(1);
      yield* TestClock.adjust("5 minutes");
      yield* provider.onSessionStarted(started, "/workspace");
      yield* expectReads(2);
    }),
  );
});
