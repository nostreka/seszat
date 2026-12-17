// @effect-diagnostics nodeBuiltinImport:off
import * as NodeOS from "node:os";
import {
  ClaudeSettings,
  CodexSettings,
  isSecretReference,
  ProviderInstanceId,
  ServerSettings,
} from "@seszat/contracts";
import * as SecretResolver from "@seszat/secret-provider-core/server/SecretResolver";
import type { SecretProviderDriverServices } from "@seszat/secret-provider-core/server/driver";
import { OpenCodeSettings } from "@seszat/provider-opencode/settings";
import { fromLenientJson } from "@seszat/shared/schemaJson";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { ServerConfig, deriveServerPaths } from "../config.ts";
import { expandHomePath } from "@seszat/provider-core/server/pathExpansion";
import { resolveCodexHomeLayout } from "../provider/Drivers/CodexHomeLayout.ts";
import { resolveManagedCodexHomeLayout } from "../provider/CodexManagedHome.ts";
import * as HostProcess from "@seszat/shared/HostProcess";
import { deriveProviderInstanceConfigMap } from "../provider/ProviderInstanceRegistryHydration.ts";
import { makeClaudeHistoryAdapter } from "../provider/NativeHistory/ClaudeHistoryAdapter.ts";
import { makeCodexHistoryAdapter } from "../provider/NativeHistory/CodexHistoryAdapter.ts";
import { makeOpenCodeHistoryAdapter } from "../provider/NativeHistory/OpenCodeHistoryAdapter.ts";
import type { NativeHistoryInstance } from "../provider/NativeHistory/NativeHistoryAdapter.ts";
import {
  ProviderHistoryMaintenance,
  NativeHistoryInventoryError,
} from "../provider/NativeHistory/ProviderHistoryMaintenance.ts";
import {
  makeProviderHistoryMaintenance,
  type NativeHistoryInventory,
} from "../provider/NativeHistory/ProviderHistoryMaintenanceLive.ts";
import * as OpenCodeServerLedger from "@seszat/provider-opencode/server/OpenCodeServerLedger";
import * as OpenCodeRuntime from "@seszat/provider-opencode/server/OpenCodeRuntime";
import { makeHomeActivityProbe } from "../provider/NativeHistory/nativeHomeActivity.ts";
import { providerEnvironmentSecretName } from "../serverSettings.ts";
import { requireSettingsSecret } from "../secrets/settingsSecretValue.ts";
import { BUILT_IN_SECRET_PROVIDER_DRIVER_LIST } from "../secrets/secretProviderDefinitions.ts";

const decodeSettings = Schema.decodeUnknownEffect(fromLenientJson(ServerSettings));
const decodeCodexSettings = Schema.decodeUnknownEffect(CodexSettings);
const decodeClaudeSettings = Schema.decodeUnknownEffect(ClaudeSettings);
const decodeOpenCodeSettings = Schema.decodeUnknownEffect(OpenCodeSettings);
const NativeOwnerRows = Schema.Array(
  Schema.Struct({
    native_id: Schema.String,
    thread_id: Schema.String,
    active: Schema.Number,
  }),
);

const decodeNativeOwnerRows = Schema.decodeUnknownEffect(NativeOwnerRows);

/** Non-credential path/home environment variables used by native history adapters. */
const HISTORY_ENVIRONMENT_NAMES = new Set([
  "HOME",
  "USERPROFILE",
  "PATH",
  "TMPDIR",
  "TMP",
  "TEMP",
  "CODEX_HOME",
  "CODEX_SQLITE_HOME",
  "CLAUDE_CONFIG_DIR",
  "XDG_DATA_HOME",
  "XDG_CONFIG_HOME",
  "XDG_STATE_HOME",
  "XDG_CACHE_HOME",
  "OPENCODE_CONFIG",
  "OPENCODE_CONFIG_DIR",
]);

/** Read ownership without migrations, settings repair, or a writable connection. */
export const makeNativeHistoryInventory = Effect.gen(function* () {
  const config = yield* ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const secretContext = yield* Effect.context<SecretProviderDriverServices>();
  const pathsFor = (baseDir: string) =>
    baseDir === "" || baseDir === config.baseDir
      ? Effect.succeed(config)
      : deriveServerPaths(baseDir, undefined, { baseDirIsExplicit: true }).pipe(
          Effect.provideService(Path.Path, path),
        );
  const failure = (reason: string) => (cause: unknown) =>
    new NativeHistoryInventoryError({ reason, cause });

  const instances = Effect.fn("NativeHistoryInventory.instances")(
    function* (
      baseDir: string,
      instanceIds?: ReadonlySet<ProviderInstanceId>,
      managedOnly = false,
    ) {
      const paths = yield* pathsFor(baseDir);
      // Missing or malformed configuration is not permission to use defaults.
      const settings = yield* fs
        .readFileString(paths.settingsPath)
        .pipe(Effect.flatMap(decodeSettings));
      let cachedSecrets: SecretResolver.SecretResolver["Service"] | undefined;
      const getSecrets = Effect.gen(function* () {
        if (cachedSecrets === undefined) {
          cachedSecrets = yield* SecretResolver.make({
            drivers: BUILT_IN_SECRET_PROVIDER_DRIVER_LIST,
            secretProviders: Effect.succeed(settings.secretProviders),
          }).pipe(Effect.provideContext(secretContext));
        }
        return cachedSecrets;
      });
      const resolved: Array<NativeHistoryInstance> = [];
      for (const [id, entry] of Object.entries(deriveProviderInstanceConfigMap(settings))) {
        const instanceId = ProviderInstanceId.make(id);
        if (entry.applicationOnly || (instanceIds !== undefined && !instanceIds.has(instanceId)))
          continue;
        const environment: NodeJS.ProcessEnv = { ...process.env };
        for (const variable of entry.environment ?? []) {
          if (!variable.sensitive && !isSecretReference(variable.value)) {
            environment[variable.name] = variable.value;
            continue;
          }
          if (!HISTORY_ENVIRONMENT_NAMES.has(variable.name)) {
            continue;
          }
          environment[variable.name] =
            variable.sensitive && variable.valueRedacted
              ? yield* fs.readFileString(
                  path.join(
                    paths.secretsDir,
                    `${providerEnvironmentSecretName({ instanceId: id, name: variable.name })}.bin`,
                  ),
                )
              : yield* requireSettingsSecret(yield* getSecrets, variable.value);
        }
        const absolute = (value: string) =>
          path.resolve(config.cwd, expandHomePath(value, NodeOS.homedir()));
        const userHome = environment.HOME || NodeOS.homedir();
        const common = {
          provider: entry.driver,
          instanceId,
          environment,
        };
        if (entry.driver === "codex") {
          const native = yield* decodeCodexSettings(entry.config ?? {});
          const sharedHomePath = absolute(
            native.homePath || environment.CODEX_HOME || path.join(userHome, ".codex"),
          );
          const nativeConfig = { ...native, homePath: sharedHomePath };
          const layout = yield* (
            native.setupMode === "managed"
              ? resolveManagedCodexHomeLayout(paths.stateDir, common.instanceId, nativeConfig)
              : resolveCodexHomeLayout(nativeConfig)
          ).pipe(
            Effect.provideService(Path.Path, path),
            Effect.provideService(HostProcess.HomeDirectory, userHome),
          );
          const homePath = layout.effectiveHomePath ?? layout.sharedHomePath;
          if (
            layout.mode === "authOverlay" &&
            !entry.environment?.some((variable) => variable.name === "CODEX_SQLITE_HOME")
          ) {
            environment.CODEX_SQLITE_HOME = layout.sharedHomePath;
          }
          resolved.push({
            ...common,
            homePath,
            activityPaths: [
              layout.sharedHomePath,
              absolute(environment.CODEX_SQLITE_HOME || layout.sharedHomePath),
            ],
            environment: { ...environment, CODEX_HOME: homePath },
            binaryPath: native.binaryPath,
          });
        } else if (entry.driver === "claudeAgent") {
          const native = yield* decodeClaudeSettings(entry.config ?? {});
          const homePath = absolute(
            native.homePath || environment.CLAUDE_CONFIG_DIR || path.join(userHome, ".claude"),
          );
          resolved.push({
            ...common,
            homePath,
            environment: { ...environment, CLAUDE_CONFIG_DIR: homePath },
            binaryPath: native.binaryPath,
          });
        } else if (entry.driver === "opencode") {
          const native = yield* decodeOpenCodeSettings(entry.config ?? {});
          if (native.serverUrl !== "")
            return yield* new NativeHistoryInventoryError({
              reason: `Native history for remote OpenCode instance ${id} requires its remote owner.`,
            });
          const dataHome = absolute(
            environment.XDG_DATA_HOME || path.join(userHome, ".local", "share"),
          );
          resolved.push({
            ...common,
            homePath: path.join(dataHome, "opencode"),
            environment: { ...environment, XDG_DATA_HOME: dataHome },
            binaryPath: native.binaryPath,
            projectDirectory: config.cwd,
          });
        } else {
          resolved.push({ ...common, homePath: "" });
        }
      }
      if (!managedOnly) return resolved;
      // A managed auth overlay may still point at an independent CLI history.
      const root = yield* fs.realPath(paths.stateDir);
      const managed: NativeHistoryInstance[] = [];
      for (const instance of resolved) {
        if (!instance.homePath) continue;
        const homes = new Set([instance.homePath, ...(instance.activityPaths ?? [])]);
        let local = true;
        for (const home of homes) {
          const physical = yield* fs.realPath(home).pipe(Effect.orElseSucceed(() => null));
          if (!physical?.startsWith(root + path.sep)) {
            local = false;
            break;
          }
        }
        if (local) managed.push(instance);
      }
      return managed;
    },
    Effect.mapError(failure("Unable to resolve configured native history homes.")),
  );

  const owners = Effect.fn("NativeHistoryInventory.owners")(
    function* (baseDir: string) {
      const paths = yield* pathsFor(baseDir);
      const rows = yield* Effect.tryPromise({
        try: async () => {
          const { DatabaseSync } = await import("node:sqlite");
          const db = new DatabaseSync(paths.dbPath, { readOnly: true });
          try {
            return db
              .prepare(`
            SELECT json_extract(provider.payload_json, '$.nativeThreadRef.nativeId') AS native_id,
              provider.thread_id,
              CASE WHEN EXISTS (
                SELECT 1 FROM orchestration_v2_projection_runs AS run
                WHERE run.thread_id = provider.thread_id
                  AND run.status IN ('preparing', 'queued', 'starting', 'running', 'waiting')
              ) OR COALESCE(json_array_length(provider.payload_json, '$.pendingBackgroundTasks'), 0) > 0
              THEN 1 ELSE 0 END AS active
            FROM orchestration_v2_projection_provider_threads AS provider
            INNER JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = provider.thread_id
            WHERE json_extract(provider.payload_json, '$.nativeThreadRef.nativeId') IS NOT NULL
          `)
              .all();
          } finally {
            db.close();
          }
        },
        catch: failure("Unable to read native session ownership; history is protected."),
      });
      return yield* decodeNativeOwnerRows(rows);
    },
    Effect.mapError(failure("Unable to read native session ownership; history is protected.")),
  );

  const sessionOwnership = (baseDir: string) =>
    owners(baseDir).pipe(
      Effect.map((rows) => {
        const retainedSessions = new Map<string, string>();
        const activeSessions = new Set<string>();
        for (const row of rows) {
          retainedSessions.set(row.native_id, row.thread_id);
          if (row.active === 1) activeSessions.add(row.native_id);
        }
        return { retainedSessions, activeSessions };
      }),
    );

  return {
    instances,
    sessionOwnership,
    retainedSessions: (baseDir) =>
      owners(baseDir).pipe(
        Effect.map((rows) => new Map(rows.map((row) => [row.native_id, row.thread_id]))),
      ),
    activeSessions: (baseDir) =>
      owners(baseDir).pipe(
        Effect.map(
          (rows) => new Set(rows.filter((row) => row.active === 1).map((row) => row.native_id)),
        ),
      ),
  } satisfies NativeHistoryInventory;
});

export const ProviderHistoryMaintenanceLive = Layer.effect(
  ProviderHistoryMaintenance,
  Effect.gen(function* () {
    const inventory = yield* makeNativeHistoryInventory;
    const adapters = yield* Effect.all([
      makeClaudeHistoryAdapter,
      makeCodexHistoryAdapter,
      makeOpenCodeHistoryAdapter,
    ]);
    const homeActivity = yield* makeHomeActivityProbe;
    return yield* makeProviderHistoryMaintenance(adapters, inventory, homeActivity);
  }),
).pipe(
  Layer.provide(
    OpenCodeRuntime.layer.pipe(
      Layer.provide(
        Layer.unwrap(
          Effect.map(ServerConfig, (config) =>
            OpenCodeServerLedger.layer({ stateDir: config.stateDir }),
          ),
        ),
      ),
    ),
  ),
);
