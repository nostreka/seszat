import * as Schema from "effect/Schema";

import { ModelSelection } from "./modelSelection.ts";
import { TaskComplexity } from "./settings.ts";
import { UsageTokenTotals } from "./usage.ts";

/** One prompt, without a thread, workspace, attachments, or tools. */
export const EphemeralRunInput = Schema.Struct({
  prompt: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(128_000)),
  outputSchema: Schema.optionalKey(Schema.Record(Schema.String, Schema.Json)),
  complexity: Schema.optionalKey(TaskComplexity),
  /** Runs on exactly this model, whatever the routing policy offers. */
  modelSelection: Schema.optionalKey(ModelSelection),
});
export type EphemeralRunInput = typeof EphemeralRunInput.Type;

export const EphemeralRunResult = Schema.Struct({
  output: Schema.Json,
  modelSelection: ModelSelection,
  reason: Schema.String,
  /** Absent when the provider did not report it. */
  usage: Schema.optionalKey(UsageTokenTotals),
});
export type EphemeralRunResult = typeof EphemeralRunResult.Type;

// Never carry the provider response or a validation error containing input across the wire.
export class EphemeralRunError extends Schema.TaggedError<EphemeralRunError>()(
  "EphemeralRunError",
  {
    code: Schema.Literals([
      "invalid_request",
      "unavailable",
      "exhausted",
      "provider",
      "invalid_output",
    ]),
    message: Schema.String,
  },
) {}
