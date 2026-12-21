import * as Schema from "effect/Schema";
import { ThreadId, NonBlankString, TrimmedNonEmptyString, TrimmedString } from "./baseSchemas.ts";
import { ProviderInstanceId } from "./providerInstance.ts";

const identity = {
  kind: Schema.Literals(["instruction", "skill"]),
  name: TrimmedNonEmptyString.check(Schema.isMaxLength(160)),
};
const purpose = TrimmedString.check(Schema.isMaxLength(320));
const instructions = NonBlankString.check(Schema.isMaxLength(4_000));

/** Which agents receive a Rules & Skills entry: Tet, work agents, or both, optionally with per-role delivery. */
export const GuidanceRoleMode = Schema.Literals(["always", "skill", false]);
export const GuidanceForRoles = Schema.Union([
  Schema.Literals(["tet", "work", "all"]),
  Schema.Struct({
    tet: Schema.optionalKey(GuidanceRoleMode),
    work: Schema.optionalKey(GuidanceRoleMode),
  }),
]);
export type GuidanceForRoles = typeof GuidanceForRoles.Type;

export const GuidanceEntry = Schema.Struct({ ...identity, purpose, instructions });
export type GuidanceEntry = typeof GuidanceEntry.Type;

export const GuidanceGet = Schema.Struct({
  instanceId: ProviderInstanceId,
  /** Required when the host verifies personal thread membership. */
  threadId: Schema.optionalKey(ThreadId),
});
export const GuidanceEdit = Schema.Struct({
  ...GuidanceGet.fields,
  action: Schema.Literals(["save", "remove"]),
  ...identity,
  purpose: Schema.optionalKey(purpose),
  instructions: Schema.optionalKey(instructions),
});
export type GuidanceEdit = typeof GuidanceEdit.Type;

export const GuidanceSnapshot = Schema.Struct({
  entries: Schema.Array(GuidanceEntry),
  preview: Schema.String,
});

export class GuidanceError extends Schema.TaggedError<GuidanceError>()("GuidanceError", {
  message: Schema.String,
}) {}
