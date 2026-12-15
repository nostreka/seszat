import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  SecretProviderId,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../../config.ts";
import { makeNativeHistoryInventory } from "../../maintenance/ProviderHistoryRuntime.ts";
import {
  makeProviderHistoryMaintenance,
  type NativeHistoryInventory,
} from "./ProviderHistoryMaintenanceLive.ts";

it.effect(
  "uses combined sessionOwnership once in sweepInactive and filters target instances in purgeSessions",
  () =>
    // Catches: sweepInactive opening SQLite twice via retainedSessions+activeSessions, or purgeSessions resolving unrelated provider instances.
    Effect.gen(function* () {
      let ownershipCalls = 0;
      let separateCalls = 0;
      const seenInstanceFilters: Array<ReadonlySet<ProviderInstanceId> | undefined> = [];
      const targetInstanceId = ProviderInstanceId.make("codex-target");

      const inventory: NativeHistoryInventory = {
        instances: (_baseDir, instanceIds) => {
          seenInstanceFilters.push(instanceIds);
          return Effect.succeed([
            {
              provider: ProviderDriverKind.make("codex"),
              instanceId: targetInstanceId,
              homePath: "/tmp/codex-target",
            },
          ]);
        },
        sessionOwnership: () => {
          ownershipCalls += 1;
          return Effect.succeed({
            retainedSessions: new Map([["s-retained", "t-1"]]),
            activeSessions: new Set(["s-active"]),
          });
        },
        retainedSessions: () => {
          separateCalls += 1;
          return Effect.succeed(new Map());
        },
        activeSessions: () => {
          separateCalls += 1;
          return Effect.succeed(new Set());
        },
      };

      const adapter = {
        provider: ProviderDriverKind.make("codex"),
        ancestry: "independent" as const,
        listSessions: () => Effect.succeed([]),
        deleteSession: () => Effect.void,
      };
      const service = yield* makeProviderHistoryMaintenance([adapter], inventory, {
        inspect: () => Effect.succeed({ inUse: false, detail: "" }),
      });

      yield* service.sweepInactive({ apply: false, baseDir: "/tmp/state" });
      expect(ownershipCalls).toBe(1);
      expect(separateCalls).toBe(0);
      expect(seenInstanceFilters[0]).toBeUndefined();

      yield* service.purgeSessions({
        sessions: [
          {
            provider: ProviderDriverKind.make("codex"),
            instanceId: targetInstanceId,
            sessionId: "s-old",
          },
        ],
        retainedSessions: new Map(),
        activeSessions: new Set(),
      });
      expect(seenInstanceFilters[1]).toEqual(new Set([targetInstanceId]));
    }),
);

it.effect(
  "skips non-path secret environment variables and filters instances in makeNativeHistoryInventory",
  () =>
    // Catches: native history inventory failing on unresolvable API-key secret references or resolving unrelated instances during purge.
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "history-inventory-test-" });
        const paths = yield* ServerConfig.deriveServerPaths(baseDir, undefined, {
          baseDirIsExplicit: true,
        });
        yield* fs.makeDirectory(path.dirname(paths.settingsPath), { recursive: true });

        const codexId = ProviderInstanceId.make("codex-a");
        const otherId = ProviderInstanceId.make("claude-b");
        const settings = {
          providerInstances: {
            [codexId]: {
              driver: ProviderDriverKind.make("codex"),
              label: "Codex A",
              enabled: true,
              environment: [
                { name: "CUSTOM_LITERAL", value: "keep-me", sensitive: false },
                {
                  name: "SESZAT_TEST_UNRESOLVED_SECRET",
                  value: "",
                  secret: { provider: SecretProviderId.make("missing-op"), reference: "op://vault/key" },
                  sensitive: true,
                },
              ],
              config: { homePath: path.join(baseDir, "codex-home") },
            },
            [otherId]: {
              driver: ProviderDriverKind.make("claudeAgent"),
              label: "Claude B",
              enabled: true,
              config: { homePath: path.join(baseDir, "claude-home") },
            },
          },
        };
        yield* fs.writeFileString(paths.settingsPath, JSON.stringify(settings));

        const inventory = yield* makeNativeHistoryInventory.pipe(
          Effect.provide(
            Layer.mergeAll(
              ServerConfig.ServerConfig.layerTest(baseDir, baseDir),
              NodeCrypto.layer,
            ),
          ),
        );
        const filtered = yield* inventory.instances("", new Set([codexId]));
        expect(filtered.map((item) => item.instanceId)).toEqual([codexId]);
        expect(filtered[0]?.environment?.CUSTOM_LITERAL).toBe("keep-me");
        expect(filtered[0]?.environment?.SESZAT_TEST_UNRESOLVED_SECRET).toBeUndefined();
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
);
