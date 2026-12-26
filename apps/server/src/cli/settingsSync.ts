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
import { projectServerPreferences } from "../sharedPreferences.ts";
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

const connect = Command.make("connect", {
  baseDir: baseDirFlag,
  url: Flag.String("url"),
  tokenFile: Flag.String("token-file").pipe(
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
      const token =
        flags.tokenFile === "-"
          ? yield* readTokenFromStdin
          : (yield* fs.readFileString(flags.tokenFile)).trim();
      yield* request(flags.url, token);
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
        url: flags.url.replace(/\/$/, ""),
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

const status = Command.make("status", { baseDir: baseDirFlag }).pipe(
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const paths = yield* pathsFor(flags.baseDir);
      const file = path.join(paths.stateDir, "settings-sync.json");
      if (!(yield* fs.exists(file)))
        return yield* Console.log("Shared settings are not configured.");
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
      yield* fs.remove(path.join(paths.stateDir, "settings-sync.json"), { force: true });
      if (yield* fs.exists(paths.secretsDir)) {
        for (const name of yield* fs.readDirectory(paths.secretsDir)) {
          if (/^settings-sync-token-[a-f0-9-]{36}$/.test(name)) {
            yield* fs.remove(path.join(paths.secretsDir, name), { force: true });
          }
        }
      }
      yield* Console.log(
        "Shared settings disconnected. Restart Seszat; existing preferences and pending changes are retained locally.",
      );
    }),
  ),
);

export const settingsSyncCommand = Command.make("settings-sync").pipe(
  Command.withDescription("Connect this installation to the shared preferences service."),
  Command.withSubcommands([connect, status, seed, disconnect]),
);
