import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { AuthSessionId, AuthStandardClientScopes, EnvironmentId } from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import { HttpClient } from "effect/http";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerConfig from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as PeerConnections from "./PeerConnections.ts";

it.effect("authorizes via SessionStore.getActiveById point lookup instead of scanning listActive", () =>
  // Catches: PeerConnections.authorize falling back to full-table sessions.listActive() or bypassing revoked session checks.
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "peer-conn-test-" });
      const paths = yield* ServerConfig.deriveServerPaths(root, undefined, {
        baseDirIsExplicit: true,
      });
      yield* fs.makeDirectory(paths.stateDir, { recursive: true });
      const envId = EnvironmentId.make("env-local");
      yield* fs.writeFileString(path.join(paths.stateDir, "peer.token"), "shared-secret\n");
      yield* fs.writeFileString(
        path.join(paths.stateDir, "peer-group.json"),
        JSON.stringify({
          groupId: "group-1",
          tokenFile: "peer.token",
          members: [{ environmentId: envId, name: "Local", url: "https://local.test" }],
        }),
      );

      let pointLookupCalls = 0;
      let listActiveCalls = 0;
      let sessionActive = true;
      const sessionId = AuthSessionId.make("sess-1");
      const now = DateTime.makeUnsafe("2026-11-15T12:00:00.000Z");
      const expiresAt = DateTime.makeUnsafe("2026-11-16T12:00:00.000Z");

      const service = yield* PeerConnections.make().pipe(
        Effect.provide(
          Layer.mergeAll(
            ServerConfig.ServerConfig.layerTest(root, root),
            Layer.succeed(ServerEnvironmentIdentity, { getEnvironmentId: Effect.succeed(envId) }),
            Layer.mock(EnvironmentAuth.EnvironmentAuth)({
              issueSession: () =>
                Effect.succeed({
                  sessionId: AuthSessionId.make("peer-sess-1"),
                  subject: "peer:test",
                  token: "peer-token",
                  method: "bearer-access-token" as const,
                  client: { deviceType: "unknown" as const },
                  expiresAt,
                  scopes: AuthStandardClientScopes,
                }),
            }),
            Layer.mock(SessionStore.SessionStore)({
              cookieName: "test-cookie",
              legacyCookieName: undefined,
              getActiveById: (id) => {
                pointLookupCalls += 1;
                if (!sessionActive || id !== sessionId) return Effect.succeedNone;
                return Effect.succeed(
                  Option.some({
                    sessionId,
                    subject: "owner",
                    scopes: AuthStandardClientScopes,
                    method: "browser-session-cookie" as const,
                    client: { deviceType: "desktop" as const },
                    issuedAt: now,
                    expiresAt,
                    lastConnectedAt: now,
                    connected: true,
                    current: false,
                  }),
                );
              },
              listActive: () => {
                listActiveCalls += 1;
                return Effect.die("listActive must not be called");
              },
            }),
            Layer.succeed(
              HttpClient.HttpClient,
              HttpClient.make(() => Effect.die("Unexpected HTTP call")),
            ),
          ),
        ),
      );

      const caller = {
        sessionId,
        subject: "owner",
        method: "browser-session-cookie" as const,
        scopes: AuthStandardClientScopes,
      };
      const authorized = yield* service.authorize(caller, { environmentId: envId });
      expect(authorized.bearerToken).toBe("peer-token");
      expect(pointLookupCalls).toBe(1);
      expect(listActiveCalls).toBe(0);

      sessionActive = false;
      const denied = yield* Effect.flip(service.authorize(caller, { environmentId: envId }));
      expect(denied.reason).toBe("forbidden");
      expect(pointLookupCalls).toBe(2);
      expect(listActiveCalls).toBe(0);
    }),
  ).pipe(Effect.provide(NodeServices.layer)),
);
