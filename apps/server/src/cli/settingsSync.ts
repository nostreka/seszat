// @effect-diagnostics nodeBuiltinImport:off - CLI reads a piped credential directly from stdin.
import * as NodeProcess from "node:process";
import {
  KeybindingsConfig,
  ServerSettings,
  SettingsSyncError,
  SharedPreferenceValues,
} from "@seszat/contracts";
import * as Config from "effect/Config";
import * as Console from "effect/Console";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { Command, Flag } from "effect/cli";
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { writeFileStringAtomically } from "@seszat/shared/atomicWrite";
import { deriveServerPaths } from "../config.ts";
import { resolveBaseDir } from "../os-jank.ts";
import { preferenceText, projectServerPreferences } from "../sharedPreferences.ts";
import { baseDirFlag } from "./config.ts";

const loadSettingsSync = Effect.promise(() => import("../settingsSync.ts"));
const decodeSettings = Schema.decodeUnknownEffect(Schema.fromJsonString(ServerSettings));
const decodeKeybindings = Schema.decodeUnknownEffect(Schema.fromJsonString(KeybindingsConfig));
const decodeValues = Schema.decodeUnknownEffect(SharedPreferenceValues);
const Snapshot = Schema.Struct({ revision: Schema.Int, values: SharedPreferenceValues });
const envHome = Config.String("SESZAT_HOME").pipe(Config.option);

const decodeConnection = (raw: string) =>
  loadSettingsSync.pipe(
    Effect.flatMap(({ SettingsSyncConnection }) =>
      Schema.decodeUnknownEffect(Schema.fromJsonString(SettingsSyncConnection))(raw),
    ),
  );
const encodeConnection = (value: {
  readonly url: string;
  readonly tokenFile: string;
  readonly modelRouting?: boolean;
}) =>
  loadSettingsSync.pipe(
    Effect.flatMap(({ SettingsSyncConnection }) =>
      Schema.encodeEffect(Schema.fromJsonString(SettingsSyncConnection))(value),
    ),
  );

const pathsFor = Effect.fn(function* (explicit: Option.Option<string>) {
  const fromEnv = yield* envHome;
  const base = Option.orElse(explicit, () => fromEnv);
  return yield* deriveServerPaths(yield* resolveBaseDir(Option.getOrUndefined(base)), undefined, {
    baseDirIsExplicit: Option.isSome(base),
  });
});

const request = Effect.fn(
  function* (url: string, token: string, body?: unknown) {
    const { isSafeSettingsSyncUrl } = yield* loadSettingsSync;
    if (!isSafeSettingsSyncUrl(url) || !token.trim()) {
      return yield* new SettingsSyncError({
        message: "Provide a private HTTPS URL and a nonempty token file.",
      });
    }
    const http = yield* HttpClient.HttpClient;
    const endpoint = `${url.replace(/\/$/, "")}/v1/preferences`;
    const base = (
      body === undefined ? HttpClientRequest.get(endpoint) : HttpClientRequest.post(endpoint)
    ).pipe(HttpClientRequest.bearerToken(token.trim()), HttpClientRequest.acceptJson);
    const response = yield* http.execute(
      body === undefined ? base : yield* HttpClientRequest.bodyJson(base, body),
    );
    if (response.status !== 200) {
      return yield* new SettingsSyncError({
        message: `Shared settings returned HTTP ${response.status}.`,
      });
    }
    return yield* HttpClientResponse.schemaBodyJson(Snapshot)(response);
  },
  Effect.timeout("10 seconds"),
  Effect.mapError(
    () =>
      new SettingsSyncError({
        message:
          "Unable to authenticate with the shared settings service. Check its URL, availability and token file.",
      }),
  ),
);

const readTokenFromStdin = Effect.tryPromise({
  try: async () => {
    let token = "";
    for await (const chunk of NodeProcess.stdin) {
      token += chunk.toString();
      if (token.length > 64 * 1024)
        throw new SettingsSyncError({ message: "Token input is too large." });
    }
    return token.trim();
  },
  catch: () => new SettingsSyncError({ message: "Could not read the token from stdin." }),
});

const readHost = Effect.fn(function* (stateDir: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { HOST_CONNECTION_FILE, HOST_STATE_FILE, HostSettingsConnection, LocalState } =
    yield* loadSettingsSync;
  const connectionPath = path.join(stateDir, HOST_CONNECTION_FILE);
  const statePath = path.join(stateDir, HOST_STATE_FILE);
  return {
    connection: (yield* fs.exists(connectionPath))
      ? yield* fs
          .readFileString(connectionPath)
          .pipe(
            Effect.flatMap(
              Schema.decodeUnknownEffect(Schema.fromJsonString(HostSettingsConnection)),
            ),
          )
      : null,
    state: (yield* fs.exists(statePath))
      ? yield* fs
          .readFileString(statePath)
          .pipe(Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(LocalState))))
      : null,
  };
});

const connectHost = Effect.fn(function* (
  paths: { readonly stateDir: string },
  use: Option.Option<"shared" | "local">,
) {
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const { HOST_CONNECTION_FILE, HostSettingsConnection } = yield* loadSettingsSync;
  const { connection, state } = yield* readHost(paths.stateDir);
  // A server that has not joined yet keeps its connection and picks up the choice while it runs.
  const waiting =
    connection !== null && state?.connectionId === connection.id && state.record === undefined;
  const id = waiting ? connection.id : yield* random.uuidV4();
  yield* writeFileStringAtomically({
    filePath: path.join(paths.stateDir, HOST_CONNECTION_FILE),
    contents: yield* Schema.encodeEffect(Schema.fromJsonString(HostSettingsConnection))({
      id,
      ...(Option.isSome(use) ? { use: use.value } : {}),
    }),
    mode: 0o600,
  });
  yield* Console.log(
    waiting
      ? "Choice saved. A running Seszat applies it within a minute."
      : "Shared settings connected. A running Seszat joins your other computers within a minute. If it still uses a service of its own, restart it first.",
  );
});

/** A list shows only the entries the other side lacks. */
function describeDifference(key: string, value: Schema.Json, other: Schema.Json): string {
  if (value === null) return key.startsWith("providers.") ? "removed" : "not set";
  if (!Array.isArray(value) || !Array.isArray(other)) return JSON.stringify(value);
  const known = new Set(other.map(preferenceText));
  const own = value.filter((entry) => !known.has(preferenceText(entry)));
  return own.length > 0
    ? `also ${own.map((entry) => JSON.stringify(entry)).join(", ")}`
    : "nothing more";
}

/** Where sharing through the host's record stands. The application that runs this server shows it too. */
const hostStatus = Effect.fn(function* (stateDir: string) {
  const { connection, state } = yield* readHost(stateDir);
  if (connection === null) return { state: "off" } as const;
  if (state?.connectionId !== connection.id) return { state: "joining" } as const;
  if (state.refused) return { state: "refused" } as const;
  if (state.record !== undefined) return { state: "sharing", pending: state.queue.length } as const;
  if (!state.differences?.length || connection.use !== undefined)
    return { state: "waiting" } as const;
  return { state: "differs", differences: state.differences } as const;
});

function describeStatus(status: Effect.Success<ReturnType<typeof hostStatus>>): string {
  switch (status.state) {
    case "off":
      return "Shared settings are not configured.";
    case "joining":
      return "A running Seszat joins your other computers within a minute. If it still uses a service of its own, restart it first.";
    case "refused":
      return "Not sharing. Your computers now keep these settings in a different place. Connect again to join it.";
    case "sharing":
      return `Sharing settings with your other computers; ${status.pending} changes waiting to be sent.`;
    case "waiting":
      return "Waiting to reach the shared settings.";
    case "differs":
      return [
        "Not sharing yet. These settings differ from your other computers:",
        ...status.differences.flatMap(({ key, shared, local }) => [
          `  ${key}`,
          `    shared: ${describeDifference(key, shared, local)}`,
          `    here:   ${describeDifference(key, local, shared)}`,
        ]),
        "Connect again with --use shared to take the shared values, or --use local to send these.",
      ].join("\n");
  }
}

const connect = Command.make("connect", {
  baseDir: baseDirFlag,
  host: Flag.Boolean("host").pipe(
    Flag.withDescription("Use the settings record of the application that runs this server."),
    Flag.withDefault(false),
  ),
  use: Flag.Literals("use", ["shared", "local"]).pipe(
    Flag.withDescription("With --host, settle values that differ from your other computers."),
    Flag.optional,
  ),
  url: Flag.String("url").pipe(Flag.optional),
  tokenFile: Flag.String("token-file").pipe(
    Flag.optional,
    Flag.withDescription(
      "Read the token from a private file, or - for stdin; its value is never printed.",
    ),
  ),
  preferencesOnly: Flag.Boolean("preferences-only").pipe(
    Flag.withDescription("Share preferences, but keep the model policy and allocations here."),
    Flag.withDefault(false),
  ),
}).pipe(
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const paths = yield* pathsFor(flags.baseDir);
      const { HOST_CONNECTION_FILE } = yield* loadSettingsSync;
      const other = flags.host ? "settings-sync.json" : HOST_CONNECTION_FILE;
      if (yield* fs.exists(path.join(paths.stateDir, other)))
        return yield* new SettingsSyncError({
          message:
            "This server already shares settings another way. Run `settings-sync disconnect` first. It keeps the current settings.",
        });
      if (flags.host) return yield* connectHost(paths, flags.use);
      if (Option.isNone(flags.url) || Option.isNone(flags.tokenFile) || Option.isSome(flags.use))
        return yield* new SettingsSyncError({
          message: "Provide --url and --token-file, or --host with an optional --use.",
        });
      const url = flags.url.value;
      const token =
        flags.tokenFile.value === "-"
          ? yield* readTokenFromStdin
          : (yield* fs.readFileString(flags.tokenFile.value)).trim();
      yield* request(url, token);
      const random = yield* SecureRandom.SecureRandom;
      // A running server retains its original URL and token path until restart.
      // Never replace that credential while enrolling a different service.
      const tokenFile = path.join(
        paths.secretsDir,
        `settings-sync-token-${yield* random.uuidV4()}`,
      );
      yield* fs.makeDirectory(paths.secretsDir, { recursive: true, mode: 0o700 });
      yield* writeFileStringAtomically({ filePath: tokenFile, contents: token, mode: 0o600 });
      yield* fs.chmod(tokenFile, 0o600);
      const contents = yield* encodeConnection({
        url: url.replace(/\/$/, ""),
        tokenFile,
        ...(flags.preferencesOnly ? { modelRouting: false } : {}),
      });
      yield* writeFileStringAtomically({
        filePath: path.join(paths.stateDir, "settings-sync.json"),
        contents,
      });
      yield* Console.log("Shared settings connected. Restart Seszat to load the connection.");
    }).pipe(Effect.provide(FetchHttpClient.layer)),
  ),
);

const status = Command.make("status", {
  baseDir: baseDirFlag,
  json: Flag.Boolean("json").pipe(
    Flag.withDescription("Print the state as JSON, without contacting a service."),
    Flag.withDefault(false),
  ),
}).pipe(
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const paths = yield* pathsFor(flags.baseDir);
      const file = path.join(paths.stateDir, "settings-sync.json");
      const service = yield* fs.exists(file);
      if (flags.json)
        return yield* Console.log(
          JSON.stringify(service ? { state: "service" } : yield* hostStatus(paths.stateDir)),
        );
      if (!service) return yield* Console.log(describeStatus(yield* hostStatus(paths.stateDir)));
      const connection = yield* fs.readFileString(file).pipe(Effect.flatMap(decodeConnection));
      const snapshot = yield* request(
        connection.url,
        yield* fs.readFileString(connection.tokenFile),
      );
      yield* Console.log(`Shared settings reachable; revision ${snapshot.revision}.`);
    }).pipe(Effect.provide(FetchHttpClient.layer)),
  ),
);

const seed = Command.make("seed", { baseDir: baseDirFlag }).pipe(
  Command.withDescription(
    "Initialize an empty shared record from this server's portable preferences and keybindings.",
  ),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const random = yield* SecureRandom.SecureRandom;
      const paths = yield* pathsFor(flags.baseDir);
      const connection = yield* fs
        .readFileString(path.join(paths.stateDir, "settings-sync.json"))
        .pipe(Effect.flatMap(decodeConnection));
      const token = yield* fs.readFileString(connection.tokenFile);
      const existing = yield* request(connection.url, token);
      if (existing.revision !== 0)
        return yield* new SettingsSyncError({
          message: "The shared record is already initialized; it was left unchanged.",
        });
      const settings = yield* fs
        .readFileString(paths.settingsPath)
        .pipe(Effect.flatMap(decodeSettings));
      const rules = (yield* fs.exists(paths.keybindingsConfigPath))
        ? yield* fs
            .readFileString(paths.keybindingsConfigPath)
            .pipe(Effect.flatMap(decodeKeybindings))
        : [];
      const changes = yield* decodeValues({
        ...projectServerPreferences(settings),
        "keybindings.rules": rules,
      });
      const saved = yield* request(connection.url, token, {
        writerId: yield* random.uuidV4(),
        sequence: 1,
        changes,
      });
      yield* Console.log(
        `Shared server preferences initialized; revision ${saved.revision}. Browser preferences are imported from the app.`,
      );
    }).pipe(Effect.provide(FetchHttpClient.layer)),
  ),
);

const disconnect = Command.make("disconnect", { baseDir: baseDirFlag }).pipe(
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const paths = yield* pathsFor(flags.baseDir);
      const { HOST_CONNECTION_FILE, HOST_STATE_FILE, LocalState } = yield* loadSettingsSync;
      const legacy = yield* fs.exists(path.join(paths.stateDir, "settings-sync.json"));
      const statePath = path.join(
        paths.stateDir,
        legacy ? "settings-sync-state.json" : HOST_STATE_FILE,
      );
      const unsent = (yield* fs.exists(statePath))
        ? yield* fs.readFileString(statePath).pipe(
            Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(LocalState))),
            Effect.map(({ queue }) => [
              ...new Set(queue.flatMap(({ changes }) => Object.keys(changes))),
            ]),
          )
        : [];
      yield* fs.remove(path.join(paths.stateDir, "settings-sync.json"), { force: true });
      yield* fs.remove(path.join(paths.stateDir, HOST_CONNECTION_FILE), { force: true });
      if (yield* fs.exists(paths.secretsDir)) {
        for (const name of yield* fs.readDirectory(paths.secretsDir)) {
          if (/^settings-sync-token-[a-f0-9-]{36}$/.test(name)) {
            yield* fs.remove(path.join(paths.secretsDir, name), { force: true });
          }
        }
      }
      yield* Console.log(
        legacy
          ? "Shared settings disconnected. Restart Seszat; existing preferences and pending changes are retained locally."
          : "Shared settings disconnected. A running Seszat stops sharing within a minute; existing preferences and pending changes are retained locally.",
      );
      if (unsent.length > 0)
        yield* Console.log(
          `Not sent to your other computers, still in effect here: ${unsent.join(", ")}.`,
        );
    }),
  ),
);

export const settingsSyncCommand = Command.make("settings-sync").pipe(
  Command.withDescription("Connect this installation to the shared preferences service."),
  Command.withSubcommands([connect, status, seed, disconnect]),
);
