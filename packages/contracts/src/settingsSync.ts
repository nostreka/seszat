import * as Schema from "effect/Schema";

const forbiddenProperties = new Set(["__proto__", "prototype", "constructor"]);
function safeJsonProperties(value: Schema.Json): boolean {
  if (value === null || typeof value !== "object") return true;
  if (Array.isArray(value)) return value.every(safeJsonProperties);
  return Object.entries(value).every(
    ([key, child]) => !forbiddenProperties.has(key) && safeJsonProperties(child),
  );
}

export const SharedPreferenceKey = Schema.String.check(
  Schema.isPattern(
    /^(server|client|providers|appearance|mobile|keybindings)\.[A-Za-z][A-Za-z0-9_.-]{0,160}$/,
  ),
  Schema.makeFilter((key) => !key.split(".").some((part) => forbiddenProperties.has(part))),
);

export const SharedPreferenceValues = Schema.Record(SharedPreferenceKey, Schema.Json).check(
  Schema.makeFilter(safeJsonProperties),
);
export type SharedPreferenceValues = typeof SharedPreferenceValues.Type;

export const SharedPreferenceWrite = Schema.Struct({
  writerId: Schema.String.check(Schema.isPattern(/^[A-Za-z0-9_-]{1,128}$/)),
  sequence: Schema.Int.check(Schema.isGreaterThan(0)),
  changes: SharedPreferenceValues,
  /**
   * When the edit was made (epoch milliseconds) and the last revision its writer had seen. A service
   * can use them to keep a newer value when an older edit arrives late from an offline computer.
   */
  at: Schema.optionalKey(Schema.Int),
  seen: Schema.optionalKey(Schema.Int),
}).check(
  Schema.makeFilter((write) => Number.isSafeInteger(write.sequence)),
  Schema.makeFilter(
    (write) => new TextEncoder().encode(JSON.stringify(write)).length <= 256 * 1024,
    {
      description: "a settings edit no larger than 256 KiB",
    },
  ),
);
export type SharedPreferenceWrite = typeof SharedPreferenceWrite.Type;

export const SettingsSyncSnapshot = Schema.Struct({
  enabled: Schema.Boolean,
  revision: Schema.Int,
  values: SharedPreferenceValues,
  pending: Schema.Boolean,
  error: Schema.NullOr(Schema.String),
});
export type SettingsSyncSnapshot = typeof SettingsSyncSnapshot.Type;

export class SettingsSyncError extends Schema.TaggedError<SettingsSyncError>()(
  "SettingsSyncError",
  { message: Schema.String },
) {}
