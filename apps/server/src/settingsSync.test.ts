import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS } from "@seszat/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as ServerConfig from "./config.ts";
import * as Keybindings from "./keybindings.ts";
import * as ServerSettings from "./serverSettings.ts";
import * as SettingsSync from "./settingsSync.ts";

it.effect(
  "returns cached snapshots immediately, keeps local writes unblocked during HTTP I/O, skips redundant GET/applyLocal, and caches tokenFile by stat",
  () =>
    // Catches: settingsSync holding lock across HTTP, running trailing GET after POST drain, re-applying unchanged revisions, or re-reading unchanged token files.
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "settings-sync-test-" });
        const config = yield* ServerConfig.deriveServerPaths(baseDir, undefined, {
          baseDirIsExplicit: true,
        });
        yield* fs.makeDirectory(config.stateDir, { recursive: true });
        const tokenFile = path.join(config.stateDir, "sync.token");
        yield* fs.writeFileString(tokenFile, "token-v1\n");
        yield* fs.writeFileString(
          path.join(config.stateDir, "settings-sync.json"),
          JSON.stringify({ url: "http://127.0.0.1:41234", tokenFile }),
        );

        let tokenReads = 0;
        const trackingFs: FileSystem.FileSystem = {
          ...fs,
          readFileString: (filePath, encoding) => {
            if (filePath === tokenFile) tokenReads += 1;
            return fs.readFileString(filePath, encoding);
          },
        };

        const requestStarted = yield* Deferred.make<void>();
        const releaseFirstGet = yield* Deferred.make<void>();
        const applyQueue = yield* Queue.unbounded<number>();
        const requestQueue = yield* Queue.unbounded<string>();
        const methods: Array<string> = [];
        const tokensSeen: Array<string | undefined> = [];
        let revision = 1;
        let values: Record<string, unknown> = { "appearance.theme": "dark" };
        let applyCalls = 0;

        const client = HttpClient.make((request) =>
          Effect.gen(function* () {
            methods.push(request.method);
            tokensSeen.push(request.headers.authorization);
            yield* Queue.offer(requestQueue, request.method);
            if (methods.length === 1) {
              yield* Deferred.succeed(requestStarted, undefined);
              yield* Deferred.await(releaseFirstGet);
            }
            if (request.method === "POST") {
              revision += 1;
              values = { ...values, "appearance.theme": "light" };
              return HttpClientResponse.fromWeb(
                request,
                Response.json({ revision, values, acknowledgedSequence: 1 }),
              );
            }
            return HttpClientResponse.fromWeb(request, Response.json({ revision, values }));
          }),
        );

        const settingsLayer = Layer.mock(ServerSettings.ServerSettingsService)({
          ready: Effect.void,
          getSettings: Effect.gen(function* () {
            applyCalls += 1;
            yield* Queue.offer(applyQueue, applyCalls);
            return DEFAULT_SERVER_SETTINGS;
          }),
          updateSettings: () => Effect.succeed(DEFAULT_SERVER_SETTINGS),
        });
        const keybindingsLayer = Layer.mock(Keybindings.Keybindings)({
          ready: Effect.void,
          getCustomRules: Effect.succeed([]),
          replaceCustomRules: () => Effect.succeed([]),
        });

        const layer = SettingsSync.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              ServerConfig.ServerConfig.layerTest(baseDir, baseDir),
              Layer.succeed(FileSystem.FileSystem, trackingFs),
              Layer.succeed(HttpClient.HttpClient, client),
              settingsLayer,
              keybindingsLayer,
              NodeCrypto.layer,
            ),
          ),
        );
        const context = yield* Layer.build(layer);
        const service = yield* Effect.service(SettingsSync.SettingsSync).pipe(
          Effect.provideContext(context),
        );

        // Wait for startup applyLocal and initial GET to be in flight.
        yield* Queue.take(applyQueue);
        yield* Deferred.await(requestStarted);
        expect(yield* Queue.take(requestQueue)).toBe("GET");

        // get() and update() must complete immediately even while the HTTP GET is blocked.
        const whileInFlight = yield* service.get;
        expect(whileInFlight.enabled).toBe(true);
        const queued = yield* service.update({
          writerId: "writer-1",
          sequence: 1,
          changes: { "appearance.theme": "light" },
        });
        expect(queued.pending).toBe(true);
        expect(queued.values["appearance.theme"]).toBe("light");

        // Release initial GET -> revision 1 applied; next tick drains POST without a trailing GET.
        yield* Deferred.succeed(releaseFirstGet, undefined);
        yield* Queue.take(applyQueue);
        yield* TestClock.adjust("16 seconds");
        expect(yield* Queue.take(requestQueue)).toBe("POST");
        yield* Queue.take(applyQueue);
        expect(methods).toEqual(["GET", "POST"]);
        expect(tokenReads).toBe(1);

        // get() returns cached post-drain snapshot immediately and triggers a coalesced background GET;
        // unchanged revision skips applyLocal and reuses the cached token.
        const applyBeforeIdle = applyCalls;
        const afterDrain = yield* service.get;
        expect(afterDrain.pending).toBe(false);
        expect(afterDrain.revision).toBe(2);
        expect(yield* Queue.take(requestQueue)).toBe("GET");
        yield* Effect.yieldNow;
        expect(methods).toEqual(["GET", "POST", "GET"]);
        expect(applyCalls).toBe(applyBeforeIdle);
        expect(tokenReads).toBe(1);

        // Rotating tokenFile with different size invalidates the token cache immediately.
        yield* fs.writeFileString(tokenFile, "token-v2-rotated\n");
        yield* TestClock.adjust("16 seconds");
        expect(yield* Queue.take(requestQueue)).toBe("GET");
        expect(tokenReads).toBe(2);
        expect(tokensSeen.at(-1)).toBe("Bearer token-v2-rotated");
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
);
