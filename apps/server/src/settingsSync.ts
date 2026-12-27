import {
  ProviderInstanceId,
  SettingsSyncError,
  SettingsSyncSnapshot,
  SharedPreferenceValues,
  SharedPreferenceWrite,
  type ServerSettingsPatch,
  type ProviderInstanceMutation,
  type ServerUpsertKeybindingInput,
  type ServerRemoveKeybindingInput,
} from "@seszat/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { applyServerSettingsPatch } from "@seszat/shared/serverSettings";
import { ServerConfig } from "./config.ts";
import { HostSettingsServiceReader } from "./HostExtension.ts";
import {
  Keybindings,
  upsertCustomKeybindingRules,
  removeCustomKeybindingRules,
} from "./keybindings.ts";
import { ServerSettingsService } from "./serverSettings.ts";
import {
  changedServerPreferences,
  joinPreferences,
  keybindingPreference,
  knownProviderIds,
  projectServerPreferences,
  readSharedKeybindings,
  samePreference,
  serverPatchFromPreferences,
  validateClientPreferenceWrite,
} from "./sharedPreferences.ts";

export const SettingsSyncConnection = Schema.Struct({
  url: Schema.String,
  tokenFile: Schema.String,
  /** False shares preferences only: this server keeps its own model policy and allocations. */
  modelRouting: Schema.optionalKey(Schema.Boolean),
});

/**
 * The embedding application keeps the record. A separate file, because a server too old to know it
 * must stay local and never fall back to the values of an earlier service.
 */
export const HOST_CONNECTION_FILE = "settings-sync-host.json";
export const HOST_STATE_FILE = "settings-sync-host-state.json";
export const HostSettingsConnection = Schema.Struct({
  /** Connecting again gives a new ID, and a running server joins the record again. */
  id: Schema.String,
  /** The owner's choice for values that differ when this server joins. */
  use: Schema.optionalKey(Schema.Literals(["shared", "local"])),
});

export function isSafeSettingsSyncUrl(value: string): boolean {
  try {
    const url = new URL(value);
    return (
      (url.protocol === "https:" ||
        (url.protocol === "http:" && ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname))) &&
      url.username === "" &&
      url.password === "" &&
      url.search === "" &&
      url.hash === ""
    );
  } catch {
    return false;
  }
}
const Document = Schema.Struct({
  revision: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  values: SharedPreferenceValues,
  acknowledgedSequence: Schema.optionalKey(Schema.Int),
  /** Identifies a record the embedding application keeps. */
  record: Schema.optionalKey(Schema.String),
});
export const LocalState = Schema.Struct({
  version: Schema.Literal(1),
  writerId: Schema.String,
  sequence: Schema.Int,
  revision: Schema.Int,
  values: SharedPreferenceValues,
  queue: Schema.Array(SharedPreferenceWrite),
  // Only for a record the embedding application keeps. `record` is set once this server has joined.
  connectionId: Schema.optionalKey(Schema.String),
  /** Until joining succeeds, distinguish removed providers from ones never seen here. */
  previousProviders: Schema.optionalKey(Schema.Array(ProviderInstanceId)),
  record: Schema.optionalKey(Schema.String),
  /** The host now keeps another record, so this server neither reads nor changes it. */
  refused: Schema.optionalKey(Schema.Boolean),
  differences: Schema.optionalKey(
    Schema.Array(Schema.Struct({ key: Schema.String, shared: Schema.Json, local: Schema.Json })),
  ),
});
type LocalState = typeof LocalState.Type;
const encodeLocalState = Schema.encodeEffect(Schema.fromJsonString(LocalState));

const syncError = (message: string) => new SettingsSyncError({ message });

/** One coordinator per server process, shared by every authenticated client session. */
const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const http = yield* HttpClient.HttpClient;
  const config = yield* ServerConfig;
  const settings = yield* ServerSettingsService;
  const keybindings = yield* Keybindings;
  const scope = yield* Effect.scope;
  const lock = yield* Semaphore.make(1);
  const syncLock = yield* Semaphore.make(1);
  const connectionPath = path.join(config.stateDir, "settings-sync.json");
  const hostConnectionPath = path.join(config.stateDir, HOST_CONNECTION_FILE);
  const connection = (yield* fs.exists(connectionPath))
    ? yield* fs
        .readFileString(connectionPath)
        .pipe(
          Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(SettingsSyncConnection))),
        )
    : null;
  if (connection !== null) {
    if (!isSafeSettingsSyncUrl(connection.url))
      return yield* syncError("Shared settings require HTTPS or a loopback endpoint.");
  }
  const readHostConnection = fs
    .readFileString(hostConnectionPath)
    .pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(HostSettingsConnection))),
    );
  // Never two sources: a configured service comes first.
  let host: typeof HostSettingsConnection.Type | null = null;
  const hostService = yield* HostSettingsServiceReader;
  const connected = () => connection !== null || host !== null;
  const legacyPath = path.join(config.stateDir, "settings-sync-state.json");
  const statePath = connection !== null ? legacyPath : path.join(config.stateDir, HOST_STATE_FILE);
  const readState = Effect.fn(function* (file: string) {
    if (!(yield* fs.exists(file))) return null;
    return yield* fs
      .readFileString(file)
      .pipe(Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(LocalState))));
  });
  const emptyState = Effect.gen(function* () {
    return {
      version: 1,
      writerId: yield* random.uuidV4(),
      sequence: 0,
      revision: 0,
      values: {},
      queue: [],
    } satisfies LocalState;
  });
  let state: LocalState = (yield* readState(legacyPath)) ?? (yield* emptyState);
  let error: string | null = null;

  // Persist both the immutable requests and their cached acknowledgement before replying to a UI.
  const persist = Effect.fn(function* (next: LocalState) {
    const contents = yield* encodeLocalState(next);
    yield* Effect.scoped(
      Effect.gen(function* () {
        yield* fs.makeDirectory(config.stateDir, { recursive: true });
        const temporary = yield* fs.makeTempDirectoryScoped({
          directory: config.stateDir,
          prefix: "settings-sync-",
        });
        const filePath = path.join(temporary, "state.json");
        const file = yield* fs.open(filePath, { flag: "wx", mode: 0o600 });
        yield* file.writeAll(new TextEncoder().encode(contents));
        yield* file.sync;
        yield* fs.rename(filePath, statePath);
        const directory = yield* fs.open(config.stateDir, { flag: "r" });
        yield* directory.sync;
      }),
    );
    state = next;
  }, Effect.uninterruptible);
  const effectiveValues = (source: LocalState = state): SharedPreferenceValues =>
    Object.assign({}, source.values, ...source.queue.map((write) => write.changes));
  /** Providers removed after the owner connected, before this server noticed. */
  const removedBeforeJoining = new Set<ProviderInstanceId>();
  /** Takes up what `settings-sync connect --host` and `disconnect` saved, also while running. */
  const followHost = Effect.gen(function* () {
    if (connection !== null) return;
    const next = (yield* fs.exists(hostConnectionPath)) ? yield* readHostConnection : null;
    if (next?.id === host?.id) return;
    if (next === null) {
      host = null;
      error = null;
      return;
    }
    const saved = yield* readState(statePath);
    if (saved?.connectionId === next.id) state = saved;
    else {
      // Keep only the provider IDs, never reapply values from a disconnected service.
      const previousProviders = new Set([
        ...(saved?.previousProviders ?? []),
        ...removedBeforeJoining,
      ]);
      for (const source of [saved, yield* readState(legacyPath)]) {
        if (source === null) continue;
        for (const id of yield* knownProviderIds(effectiveValues(source)))
          previousProviders.add(id);
      }
      // The CLI needs the running connection ID even if the first request cannot reach the host.
      yield* persist({
        ...(yield* emptyState),
        connectionId: next.id,
        previousProviders: [...previousProviders],
      });
    }
    removedBeforeJoining.clear();
    host = next;
  });
  yield* followHost;
  const snapshot = (): SettingsSyncSnapshot => ({
    enabled: connection !== null,
    revision: state.revision,
    values: effectiveValues(),
    pending: state.queue.length > 0,
    error,
  });
  let unapplied = false;
  const applyLocal = Effect.gen(function* () {
    unapplied = true;
    const values = effectiveValues();
    const patch = yield* serverPatchFromPreferences(yield* settings.getSettings, values);
    if (Object.keys(patch).length > 0) yield* settings.updateSettings(patch);
    const sharedRules = values["keybindings.rules"];
    if (Array.isArray(sharedRules)) {
      const rules = readSharedKeybindings(sharedRules);
      if (!samePreference(rules, yield* keybindings.getCustomRules)) {
        yield* keybindings.replaceCustomRules(rules);
      }
    }
    unapplied = false;
  });
  let cachedToken: {
    readonly mtimeMs: number;
    readonly size: FileSystem.File.Info["size"];
    readonly value: string;
  } | null = null;
  const readToken = Effect.fn(function* (tokenFile: string) {
    const info = yield* fs.stat(tokenFile);
    const mtimeMs = Option.isSome(info.mtime) ? info.mtime.value.getTime() : NaN;
    if (
      cachedToken !== null &&
      Number.isFinite(mtimeMs) &&
      cachedToken.mtimeMs === mtimeMs &&
      cachedToken.size === info.size
    ) {
      return cachedToken.value;
    }
    const value = (yield* fs.readFileString(tokenFile)).trim();
    cachedToken = Number.isFinite(mtimeMs) ? { mtimeMs, size: info.size, value } : null;
    return value;
  }, Effect.tapError(() => Effect.sync(() => { cachedToken = null; })));
  const service = Effect.gen(function* () {
    if (connection !== null)
      return { url: connection.url, token: yield* readToken(connection.tokenFile), query: "" };
    const current = host === null ? undefined : hostService();
    if (current === undefined) return yield* syncError("Shared settings are not available.");
    // The host refuses another record, so values never mix after this server is paired elsewhere.
    const query =
      state.record === undefined
        ? ""
        : `?${new URLSearchParams({ record: state.record, after: String(state.revision) })}`;
    return { ...current, query };
  });
  const guarded = <A, E>(action: Effect.Effect<A, E>) => lock.withPermits(1)(action);
  /** Null when the record has not changed since the revision this server has. */
  const request = Effect.fn(function* (write?: SharedPreferenceWrite) {
    const { url, token, query } = yield* service;
    if (!token) return yield* syncError("Shared settings credentials are unavailable.");
    const endpoint = `${url.replace(/\/$/, "")}/v1/preferences${query}`;
    const base = (write ? HttpClientRequest.post(endpoint) : HttpClientRequest.get(endpoint)).pipe(
      HttpClientRequest.bearerToken(token),
      HttpClientRequest.acceptJson,
    );
    const req = write ? yield* HttpClientRequest.bodyJson(base, write) : base;
    const response = yield* http.execute(req);
    const refused = host !== null && response.status === 409;
    if (refused !== (state.refused ?? false))
      yield* guarded(Effect.suspend(() => persist({ ...state, refused })));
    if (host !== null && !write && response.status === 204) return null;
    if (response.status !== 200)
      return yield* syncError(`Shared settings returned HTTP ${response.status}.`);
    const document = yield* HttpClientResponse.schemaBodyJson(Document)(response);
    if (write && (document.acknowledgedSequence ?? -1) < write.sequence) {
      return yield* syncError("Shared settings did not acknowledge the saved change.");
    }
    return document;
  });
  const withChanges = Effect.fn(function* (current: LocalState, changes: SharedPreferenceValues) {
    if (Object.keys(changes).length === 0) return current;
    const sequence = current.sequence + 1;
    const order =
      host === null ? {} : { at: yield* Clock.currentTimeMillis, seen: current.revision };
    return {
      ...current,
      sequence,
      queue: [...current.queue, { writerId: current.writerId, sequence, changes, ...order }],
    };
  });
  const queueServerChanges = Effect.fn(function* (changes: SharedPreferenceValues) {
    if (!connected()) {
      if (yield* fs.exists(hostConnectionPath)) {
        for (const id of yield* knownProviderIds(changes)) {
          if (changes[`providers.${id}`] === null) removedBeforeJoining.add(id);
        }
      }
      return;
    }
    if (host !== null && state.record === undefined) {
      // Joining compares the current settings. Only a removal leaves no local value to compare.
      const previousProviders = new Set(state.previousProviders);
      for (const id of yield* knownProviderIds(changes)) {
        if (changes[`providers.${id}`] === null) previousProviders.add(id);
      }
      if (previousProviders.size !== (state.previousProviders?.length ?? 0))
        yield* persist({ ...state, previousProviders: [...previousProviders] });
      return;
    }
    const next = yield* withChanges(state, changes);
    if (next !== state) yield* persist(next);
  });
  /** False while values differ and the owner has not chosen between them. */
  const join = Effect.fn(function* () {
    const document = yield* request();
    // Read the choice again, so that making it needs no restart.
    const current = yield* readHostConnection;
    return yield* guarded(
      Effect.gen(function* () {
        if (document?.record === undefined)
          return yield* syncError("The host does not keep shared settings.");
        const { differences, changes } = joinPreferences(
          document.values,
          {
            ...projectServerPreferences(yield* settings.getSettings, state.previousProviders),
            ...keybindingPreference(yield* keybindings.getCustomRules),
          },
          current.id === host?.id ? current.use : undefined,
        );
        if (differences.length > 0) {
          if (!samePreference(differences, state.differences))
            yield* persist({ ...state, differences });
          return false;
        }
        const { differences: _settled, previousProviders: _previous, ...rest } = state;
        // One write: joining without the values to send would let the shared ones replace them.
        const { record, revision, values } = document;
        yield* persist(yield* withChanges({ ...rest, record, revision, values }, changes));
        yield* applyLocal;
        return true;
      }),
    );
  });
  let syncInFlight = false;
  let refreshScheduled = false;
  const synchronize = syncLock.withPermits(1)(
    Effect.suspend(() => {
      syncInFlight = true;
      return Effect.gen(function* () {
        yield* guarded(followHost);
        if (!connected()) return;
        if (host !== null && state.record === undefined && !(yield* join())) return;
        // Freeze each request until acknowledged: a lost response never turns a retry into a new edit.
        let drained = false;
        while (true) {
          const nextWrite = yield* guarded(Effect.sync(() => state.queue[0]));
          if (nextWrite === undefined) break;
          const document = yield* request(nextWrite);
          if (document === null) break;
          drained = true;
          yield* guarded(
            Effect.gen(function* () {
              const nextQueue =
                state.queue[0] === nextWrite ? state.queue.slice(1) : state.queue;
              yield* persist({
                ...state,
                revision: document.revision,
                values: document.values,
                queue: nextQueue,
              });
              // Under the same lock, so an edit made here always builds on the values just received.
              yield* applyLocal;
            }),
          );
        }
        if (!drained) {
          const document = yield* request();
          yield* guarded(
            Effect.gen(function* () {
              if (
                document !== null &&
                (document.revision !== state.revision ||
                  !samePreference(document.values, state.values))
              ) {
                yield* persist({ ...state, revision: document.revision, values: document.values });
                yield* applyLocal;
              } else if (unapplied) {
                yield* applyLocal;
              }
            }),
          );
        }
        yield* guarded(
          Effect.sync(() => {
            error = null;
          }),
        );
      }).pipe(
        // The host may have to ask another computer.
        Effect.timeout(connection !== null ? "5 seconds" : "20 seconds"),
        Effect.catch(() =>
          guarded(
            Effect.sync(() => {
              error = "Settings sync is unavailable; saved changes will retry automatically.";
            }),
          ),
        ),
        Effect.ensuring(
          Effect.sync(() => {
            syncInFlight = false;
          }),
        ),
      );
    }),
  );
  const triggerBackgroundRefresh = Effect.suspend(() => {
    if (connection === null || refreshScheduled || syncInFlight) return Effect.void;
    refreshScheduled = true;
    return synchronize.pipe(
      Effect.ensuring(
        Effect.sync(() => {
          refreshScheduled = false;
        }),
      ),
      Effect.forkIn(scope),
      Effect.asVoid,
    );
  });
  const queueWrite = Effect.fn(function* (write: SharedPreferenceWrite) {
    const existing = state.queue.find(
      (item) => item.writerId === write.writerId && item.sequence === write.sequence,
    );
    if (existing) {
      if (!samePreference(existing.changes, write.changes))
        return yield* syncError(
          "A saved settings edit cannot be changed while awaiting acknowledgement.",
        );
      return;
    }
    yield* persist({ ...state, queue: [...state.queue, write] });
  });

  yield* Effect.gen(function* () {
    yield* settings.ready;
    yield* keybindings.ready;
    if (connected()) yield* guarded(applyLocal).pipe(Effect.ignore);
    yield* synchronize.pipe(Effect.repeat(Schedule.spaced("15 seconds")));
  }).pipe(Effect.forkScoped);
  return {
    get: guarded(Effect.sync(snapshot)).pipe(Effect.tap(() => triggerBackgroundRefresh)),
    update: (write: SharedPreferenceWrite) =>
      guarded(
        Effect.gen(function* () {
          if (connection === null) return yield* syncError("Shared settings are not configured.");
          yield* validateClientPreferenceWrite(write.changes);
          yield* queueWrite(write);
          // The queue is the acknowledgement boundary. Background polling delivers it to the configured endpoint.
          return snapshot();
        }),
      ).pipe(Effect.mapError(() => syncError("Unable to save the shared preference."))),
    updateServer: (
      patch: ServerSettingsPatch,
      providerInstanceMutation?: ProviderInstanceMutation,
    ) =>
      guarded(
        Effect.gen(function* () {
          const before = yield* settings.getSettings;
          if (providerInstanceMutation !== undefined) {
            const after = yield* settings.updateProviderInstance(providerInstanceMutation, patch);
            yield* queueServerChanges(changedServerPreferences(before, after));
            return after;
          }
          const intended = applyServerSettingsPatch(before, patch);
          yield* queueServerChanges(changedServerPreferences(before, intended));
          const after = yield* settings.updateSettings(patch);
          return after;
        }),
      ).pipe(Effect.mapError(() => syncError("Unable to save server settings."))),
    upsertKeybinding: (input: ServerUpsertKeybindingInput) =>
      guarded(
        Effect.gen(function* () {
          const rules = upsertCustomKeybindingRules(yield* keybindings.getCustomRules, input);
          yield* queueServerChanges(
            keybindingPreference(rules, effectiveValues()["keybindings.rules"]),
          );
          return yield* keybindings.replaceCustomRules(rules);
        }),
      ).pipe(Effect.mapError(() => syncError("Unable to save shared keybindings."))),
    removeKeybinding: (input: ServerRemoveKeybindingInput) =>
      guarded(
        Effect.gen(function* () {
          const rules = removeCustomKeybindingRules(yield* keybindings.getCustomRules, input);
          yield* queueServerChanges(
            keybindingPreference(rules, effectiveValues()["keybindings.rules"]),
          );
          return yield* keybindings.replaceCustomRules(rules);
        }),
      ).pipe(Effect.mapError(() => syncError("Unable to save shared keybindings."))),
  };
});

export class SettingsSync extends Context.Service<SettingsSync, Effect.Success<typeof make>>()(
  "@seszat/server/settingsSync",
) {}
export const layer = Layer.effect(SettingsSync, make);
