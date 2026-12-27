import {
  ClientSettingsSchema,
  CustomModelSetting,
  KeybindingRule,
  MAX_KEYBINDINGS_COUNT,
  ProviderDriverKind,
  ProviderInstanceId,
  ServerSettings,
  ServerSettingsPatch,
  SettingsSyncError,
  SharedPreferenceValues,
  resolveProviderInstanceEnabled,
  type ProviderInstanceConfig,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

// Execution policy, paths, endpoints, secrets and device identity are intentionally absent.
const PORTABLE_SERVER_KEYS = [
  "responseStreamingMode",
  "enableProviderUpdateChecks",
  "sidebarAutoSettleAfterDays",
  "sidebarAutoSettleOnMerge",
  "defaultThreadEnvMode",
  "newWorktreesStartFromOrigin",
  "worktreeSubmodules",
  "textGenerationModelSelection",
  "sourceControlWritingStyle",
  "sourceControlWriterModelSelection",
  "usagePriceOverrides",
] as const satisfies ReadonlyArray<keyof ServerSettings>;

const PortableProvider = Schema.Struct({
  driver: ProviderDriverKind,
  displayName: Schema.NullOr(Schema.String),
  accentColor: Schema.NullOr(Schema.String),
  enabled: Schema.Boolean,
  customModels: Schema.Array(CustomModelSetting),
  autoCompactWindow: Schema.optionalKey(Schema.String),
});

const projectPortableProvider = Schema.decodeUnknownSync(PortableProvider);
const decodeValues = Schema.decodeUnknownSync(SharedPreferenceValues);
const decodeProviderId = Schema.decodeUnknownEffect(ProviderInstanceId);
const decodePortableProvider = Schema.decodeUnknownEffect(PortableProvider, {
  onExcessProperty: "error",
});
const decodePatch = Schema.decodeUnknownEffect(ServerSettingsPatch);
const decodeClient = Schema.decodeUnknownEffect(ClientSettingsSchema);

const object = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};

/** The order of an object's fields says nothing, and a value comes back from the record in another one. */
export const preferenceText = (value: unknown): string =>
  JSON.stringify(value, (_key, part) =>
    part !== null && typeof part === "object" && !Array.isArray(part)
      ? Object.fromEntries(Object.entries(part).sort(([a], [b]) => (a < b ? -1 : 1)))
      : part,
  );

export const samePreference = (a: unknown, b: unknown): boolean =>
  preferenceText(a) === preferenceText(b);

function instances(settings: ServerSettings): Record<string, ProviderInstanceConfig> {
  return { ...settings.providerInstances };
}

/** An unreadable provider may never have been installed here. Its absence is not a removal. */
export const knownProviderIds = Effect.fn(function* (values: SharedPreferenceValues) {
  const ids: ProviderInstanceId[] = [];
  for (const [key, value] of Object.entries(values)) {
    if (!key.startsWith("providers.")) continue;
    const id = yield* decodeProviderId(key.slice(10)).pipe(Effect.option);
    if (Option.isNone(id)) continue;
    if (value === null || Option.isSome(yield* decodePortableProvider(value).pipe(Effect.option)))
      ids.push(id.value);
  }
  return ids;
});

export function projectServerPreferences(
  settings: ServerSettings,
  previousProviders: ReadonlyArray<ProviderInstanceId> = [],
): SharedPreferenceValues {
  const values: Record<string, unknown> = Object.fromEntries(
    PORTABLE_SERVER_KEYS.map((key) => [`server.${key}`, settings[key]]),
  );
  for (const id of previousProviders) {
    if (!Object.hasOwn(settings.providerInstances, id)) values[`providers.${id}`] = null;
  }
  for (const [id, instance] of Object.entries(instances(settings))) {
    // Syncing even the label would create a regular provider on other hosts.
    if (instance.applicationOnly) continue;
    const config = object(instance.config);
    values[`providers.${id}`] = projectPortableProvider({
      driver: instance.driver,
      displayName: instance.displayName ?? null,
      accentColor: instance.accentColor ?? null,
      enabled: resolveProviderInstanceEnabled(instance),
      customModels: config.customModels ?? [],
      ...(instance.driver === "claudeAgent"
        ? { autoCompactWindow: config.autoCompactWindow ?? "" }
        : {}),
    });
  }
  return decodeValues(values);
}

/** Only explicit differences become writes; a stale full settings map is never published. */
export function changedServerPreferences(
  before: ServerSettings,
  after: ServerSettings,
): SharedPreferenceValues {
  const previous = projectServerPreferences(before);
  const next = projectServerPreferences(after);
  return Object.fromEntries(
    [...new Set([...Object.keys(previous), ...Object.keys(next)])]
      .filter((key) => !samePreference(previous[key], next[key]))
      .map((key) => [key, next[key] ?? null]),
  );
}

/**
 * Merge portable intent into local execution config; unknown/local fields survive.
 * A value that only a newer server understands is left out, so it cannot hold back the others.
 */
export const serverPatchFromPreferences = Effect.fn(function* (
  current: ServerSettings,
  values: SharedPreferenceValues,
) {
  const patch: Record<string, unknown> = {};
  const currentProjection = projectServerPreferences(current);
  const nextInstances = { ...current.providerInstances };
  const hydrated = instances(current);
  let providersChanged = false;
  for (const key of PORTABLE_SERVER_KEYS) {
    const value = values[`server.${key}`];
    if (value !== undefined && !samePreference(value, currentProjection[`server.${key}`])) {
      const next =
        key === "usagePriceOverrides"
          ? {
              ...Object.fromEntries(
                Object.keys(current.usagePriceOverrides).map((id) => [id, null]),
              ),
              ...object(value),
            }
          : value;
      if (Option.isSome(yield* decodePatch({ [key]: next }).pipe(Effect.option))) patch[key] = next;
    }
  }
  for (const [key, value] of Object.entries(values)) {
    if (!key.startsWith("providers.") || samePreference(value, currentProjection[key])) continue;
    const decodedId = yield* decodeProviderId(key.slice(10)).pipe(Effect.option);
    if (Option.isNone(decodedId)) continue;
    const id = decodedId.value;
    if (hydrated[id]?.applicationOnly) continue;
    if (value === null) {
      providersChanged = true;
      delete nextInstances[id];
      continue;
    }
    const decoded = yield* decodePortableProvider(value).pipe(Effect.option);
    if (Option.isNone(decoded)) continue;
    providersChanged = true;
    const portable = decoded.value;
    const existing = hydrated[id];
    const { displayName: _name, accentColor: _color, ...local } = existing ?? {};
    const { enabled: _legacyEnabled, ...localConfig } = object(existing?.config);
    nextInstances[id] = {
      ...local,
      driver: portable.driver,
      enabled: portable.enabled,
      ...(portable.displayName ? { displayName: portable.displayName } : {}),
      ...(portable.accentColor ? { accentColor: portable.accentColor } : {}),
      config: {
        ...localConfig,
        customModels: portable.customModels,
        ...(portable.autoCompactWindow !== undefined
          ? { autoCompactWindow: portable.autoCompactWindow }
          : {}),
      },
    };
  }
  if (providersChanged && !samePreference(nextInstances, current.providerInstances))
    patch.providerInstances = nextInstances;
  return yield* decodePatch(patch);
});

// These client fields contain local browser identities, paths or network endpoints.
const LOCAL_CLIENT_KEYS = new Set([
  "browserProfiles",
  "browserDefaultProfileId",
  "browserRecordingFrameRate",
  "browserDefaultViewport",
  "browserDefaultZoomFactor",
  "browserDefaultAppearance",
  "browserAutoShowFloatingPreview",
  "dismissedProviderUpdateNotificationKeys",
]);

export const validateClientPreferenceWrite = Effect.fn(function* (changes: SharedPreferenceValues) {
  for (const [key, value] of Object.entries(changes)) {
    if (key.startsWith("client.")) {
      const field = key.slice(7);
      if (!Object.hasOwn(ClientSettingsSchema.fields, field) || LOCAL_CLIENT_KEYS.has(field)) {
        return yield* new SettingsSyncError({
          message: "This preference belongs to the local device.",
        });
      }
      yield* decodeClient({ [field]: value });
    } else if (key.startsWith("appearance.") || key.startsWith("mobile.")) {
      // Platform clients validate their own appearance formats. These namespaces never execute config.
      continue;
    } else {
      return yield* new SettingsSyncError({
        message: "Server preferences must be changed through their settings interface.",
      });
    }
  }
});

const decodeKeybindingRule = Schema.decodeUnknownOption(KeybindingRule);

/** Leaves out the rules of commands that only a newer server has. */
export const readSharedKeybindings = (
  rules: ReadonlyArray<Schema.Json>,
): ReadonlyArray<KeybindingRule> =>
  rules
    .flatMap((rule) => Option.toArray(decodeKeybindingRule(rule)))
    .slice(-MAX_KEYBINDINGS_COUNT);

/** Keeps the rules of `shared` that this server cannot read, so editing here does not remove them. */
export const keybindingPreference = (
  rules: ReadonlyArray<KeybindingRule>,
  shared: Schema.Json | undefined = [],
) =>
  decodeValues({
    "keybindings.rules": [
      ...(Array.isArray(shared) ? shared : []).filter((rule) =>
        Option.isNone(decodeKeybindingRule(rule)),
      ),
      ...rules.map(({ key, command, when }) => ({
        key,
        command,
        ...(when === undefined ? {} : { when }),
      })),
    ],
  });

export interface PreferenceDifference {
  readonly key: string;
  readonly shared: Schema.Json;
  readonly local: Schema.Json;
}

/**
 * What a server brings when it joins a shared record. Values the record lacks are added to it.
 * `differences` are the values both sides have but disagree on, including a provider removed
 * elsewhere that still exists here. Only the owner can settle those.
 */
export function joinPreferences(
  shared: SharedPreferenceValues,
  local: SharedPreferenceValues,
  use: "shared" | "local" | undefined,
): {
  readonly differences: ReadonlyArray<PreferenceDifference>;
  readonly changes: SharedPreferenceValues;
} {
  const differences = Object.entries(local).flatMap(([key, value]) => {
    const other = shared[key];
    return other === undefined || samePreference(other, value)
      ? []
      : [{ key, shared: other, local: value }];
  });
  return {
    differences: use === undefined ? differences : [],
    changes: Object.fromEntries(
      Object.entries(local).filter(
        ([key]) =>
          shared[key] === undefined ||
          (use === "local" && differences.some((difference) => difference.key === key)),
      ),
    ),
  };
}
