import {
  EphemeralRunError,
  type EphemeralRunInput,
  textGeneratorForSelection,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import { ModelRoutingService } from "../orchestration-v2/ModelRoutingService.ts";
import { checkOutput, outputSchemaProblem } from "../orchestration-v2/runOutput.ts";
import { ProviderInstallationGate } from "../provider/ProviderInstallationGate.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { TextGenerators } from "./TextGenerators.ts";

const encodeSchema = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Json)),
);

const unavailable = () =>
  new EphemeralRunError({
    code: "unavailable",
    message: "No eligible tool-free model is available for this request.",
  });
const providerFailure = () =>
  new EphemeralRunError({
    code: "provider",
    message: "The provider could not complete the request.",
  });

export const makeRunEphemeral = Effect.gen(function* () {
  const settingsService = yield* ServerSettingsService;
  const routing = yield* ModelRoutingService;
  const instances = yield* ProviderInstanceRegistry;
  const generators = yield* TextGenerators;
  const gate = yield* ProviderInstallationGate;
  const fs = yield* FileSystem.FileSystem;

  return Effect.fnUntraced(
    function* (input: EphemeralRunInput) {
      const schema = input.outputSchema;
      if (!input.prompt.trim() || (schema && outputSchemaProblem(schema))) {
        return yield* new EphemeralRunError({
          code: "invalid_request",
          message: "Invalid prompt or output schema.",
        });
      }
      const settings = yield* settingsService.getSettings.pipe(Effect.mapError(unavailable));
      const providers = yield* instances.listInstances;
      const { selection, reason } = yield* routing
        .independent({
          projectId: null,
          settings,
          ephemeral: new Set(providers.filter((p) => p.generateEphemeral).map((p) => p.instanceId)),
          complexity: input.complexity ?? "standard",
          ...(input.modelSelection ? { pin: input.modelSelection } : {}),
        })
        .pipe(
          Effect.mapError((error) =>
            error.exhausted
              ? new EphemeralRunError({
                  code: "exhausted",
                  message: "The eligible models are exhausted.",
                })
              : unavailable(),
          ),
        );

      // The usual text helpers can substitute a different provider. Here only the
      // admitted instance may receive the prompt, including on provider failure.
      const prompt = schema
        ? `${input.prompt}\n\nReturn only JSON matching this schema, without Markdown.\n${yield* encodeSchema(schema).pipe(Effect.mapError(unavailable))}`
        : input.prompt;
      const generator = textGeneratorForSelection(settings, selection.instanceId);
      const text = generator
        ? yield* generators
            .generateEphemeral(selection, prompt, generator)
            .pipe(Effect.mapError(providerFailure))
        : yield* gate.execute(
            selection.instanceId,
            Effect.gen(function* () {
              const instance = yield* instances.getInstance(selection.instanceId);
              if (!instance?.generateEphemeral || !providers.includes(instance))
                return yield* unavailable();
              const cwd = yield* fs
                .makeTempDirectoryScoped({ prefix: "seszat-ephemeral-" })
                .pipe(Effect.mapError(providerFailure));
              return yield* instance
                .generateEphemeral(selection, prompt, cwd)
                .pipe(Effect.mapError(providerFailure));
            }),
          );
      if (!text.trim() || text.length > 128_000) {
        return yield* new EphemeralRunError({
          code: "invalid_output",
          message: "Empty or oversized response.",
        });
      }
      if (!schema) return { output: text, modelSelection: selection, reason };
      const checked = yield* checkOutput(schema, text);
      if (Result.isFailure(checked)) {
        return yield* new EphemeralRunError({
          code: "invalid_output",
          message: "Response did not match the output schema.",
        });
      }
      return { output: checked.success, modelSelection: selection, reason };
    },
    Effect.scoped,
    Effect.catchDefect(() => Effect.fail(providerFailure())),
    Effect.timeoutOrElse({ duration: "2 minutes", orElse: () => Effect.fail(providerFailure()) }),
  );
});
