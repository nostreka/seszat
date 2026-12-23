import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { type ModelSelection, ProviderDriverKind, TextGenerationError } from "@seszat/contracts";
import { getModelSelectionStringOptionValue } from "@seszat/shared/model";
import {
  brokenVersionDetail,
  noCompatibilityPolicy,
  type ProviderCompatibilityLookup,
} from "@seszat/provider-core/server/compatibility";
import { parseGenericCliVersion } from "@seszat/provider-core/server/snapshotProbe";
import type { PiSettings } from "../settings.ts";

import {
  findReportedPiModel,
  makePiRpcConnection,
  piRecordField,
  piRecordString,
  resolvePiModelSlug,
} from "./rpc.ts";
import { buildPiRpcLaunch, resolvePiLaunchArgs } from "./mcpInjection.ts";
import * as TextGenerationOperations from "@seszat/provider-core/server/textGenerationOperations";
import { isPiThinkingLevel, PI_STANDARD_SERVICE_TIER } from "./modelCapabilities.ts";
import { runPiVersionCommand } from "./status.ts";

const PI_TIMEOUT_MS = 180_000;

const isTextGenerationError = Schema.is(TextGenerationError);

// Pi's `errorMessage` is the provider's raw response text and can echo
// credentials, so only a leading HTTP status reaches the error detail.
const piTurnErrorDetail = (errorMessage: string | undefined) => {
  const status = errorMessage?.match(/^([45]\d\d)\b/)?.[1];
  return status === undefined
    ? "Pi could not generate text: the model provider reported an error."
    : `Pi could not generate text: the model provider returned HTTP ${status}.`;
};

export const makePiTextGeneration = Effect.fn("makePiTextGeneration")(function* (
  piSettings: PiSettings,
  environment: NodeJS.ProcessEnv = process.env,
  compatibility: ProviderCompatibilityLookup = noCompatibilityPolicy,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const runPiText = Effect.fn("PiTextGeneration.runPiText")(
    function* (request: {
      operation: string;
      cwd: string;
      prompt: string;
      modelSelection: ModelSelection;
    }) {
      const { operation, cwd, prompt, modelSelection } = request;
      const ephemeral = operation === "generateEphemeral";
      const thinking = getModelSelectionStringOptionValue(modelSelection, "thinking");
      if (
        ephemeral &&
        modelSelection.options?.some(
          ({ id, value }) =>
            !(id === "thinking" && typeof value === "string" && isPiThinkingLevel(value)) &&
            !(id === "serviceTier" && value === PI_STANDARD_SERVICE_TIER),
        )
      ) {
        return yield* new TextGenerationError({
          operation,
          detail: "Unsupported tool-free Pi model option.",
        });
      }
      if (thinking !== undefined && isPiThinkingLevel(thinking)) {
        const output = yield* runPiVersionCommand(piSettings, environment, cwd).pipe(
          Effect.timeoutOption(4_000),
          Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        );
        const version =
          Option.isSome(output) && output.value.code === 0
            ? parseGenericCliVersion(`${output.value.stdout}\n${output.value.stderr}`)
            : null;
        const broken =
          version === null
            ? "Seszat could not determine the Pi version. Update Pi and try again."
            : brokenVersionDetail({
                name: "Pi",
                version,
                advisory: yield* compatibility(ProviderDriverKind.make("pi"), version),
              });
        if (broken !== undefined) {
          return yield* new TextGenerationError({ operation, detail: broken });
        }
      }

      const resolvedLaunchArgs = resolvePiLaunchArgs(piSettings.launchArgs);
      if (!resolvedLaunchArgs.ok) {
        return yield* new TextGenerationError({
          operation,
          detail: resolvedLaunchArgs.message,
        });
      }
      // Extra CLI flags can import context or change the selected account.
      if (ephemeral && (resolvedLaunchArgs.args.length > 0 || modelSelection.model === "default")) {
        return yield* new TextGenerationError({
          operation,
          detail: "An explicit Pi model with no extra launch arguments is required.",
        });
      }
      const launch = buildPiRpcLaunch({
        launchArgs: resolvedLaunchArgs.args,
        environment,
        mcpSession: undefined,
        extensionPath: undefined,
        ephemeral: true,
        shortLived: true,
        disableExtensions: true,
        // Background naming/content helpers must never mutate the workspace.
        disableTools: true,
      });
      const connection = yield* makePiRpcConnection({
        command: piSettings.binaryPath || "pi",
        args: ephemeral
          ? [
              ...launch.args,
              "--no-mcp",
              "--no-context-files",
              "--no-skills",
              "--no-prompt-templates",
            ]
          : launch.args,
        cwd,
        env: launch.env,
      }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));

      if (modelSelection.model !== "default") {
        // Reject unusable custom slugs; silently using Pi's default would misreport the requested model.
        const inventory = yield* connection
          .request({ type: "get_available_models" })
          .pipe(Effect.orElseSucceed(() => undefined));
        const models = piRecordField(inventory, "models");
        const parsed = ephemeral
          ? findReportedPiModel(modelSelection.model, models)
          : resolvePiModelSlug(modelSelection.model, models);
        if (!parsed) {
          return yield* new TextGenerationError({
            operation,
            detail: ephemeral
              ? "The selected Pi model is unavailable."
              : `Pi model '${modelSelection.model}' must use provider/model format.`,
          });
        }
        yield* connection
          .request({ type: "set_model", provider: parsed.provider, modelId: parsed.modelId })
          .pipe(
            // Model discovery loads extensions that this background helper disables.
            Effect.mapError((error) =>
              error._tag === "PiRpcError" && error.operation === "set_model"
                ? new TextGenerationError({
                    operation,
                    detail:
                      `Pi rejected model '${modelSelection.model}': ${error.detail ?? "unknown error"}. ` +
                      "If the model comes from a Pi extension or package, text generation cannot use it " +
                      "because it runs Pi with --no-extensions. Pick a built-in Pi model or one defined " +
                      "in Pi's models.json.",
                    cause: error,
                  })
                : error,
            ),
          );
      }

      if (thinking !== undefined && isPiThinkingLevel(thinking)) {
        // Pi rejects xhigh/max for models without a thinkingLevelMap entry; a stale saved
        // level falls back to Pi's default instead of failing the whole generation.
        yield* connection.request({ type: "set_thinking_level", level: thinking }).pipe(
          Effect.catchTags({
            PiRpcError: (error) => (ephemeral ? Effect.fail(error) : Effect.void),
          }),
        );
      }

      yield* connection.request({ type: "prompt", message: prompt });
      // Provider failures (bad key, rate limit, 5xx) arrive on the assistant
      // `message_end`. Keep only the latest, since Pi can retry and still answer.
      let turnError: string | undefined;
      while (true) {
        const event = yield* Queue.take(connection.events);
        if (event["type"] === "agent_settled") break;
        const message = event["message"];
        if (event["type"] === "message_end" && piRecordString(message, "role") === "assistant") {
          turnError =
            piRecordString(message, "stopReason") === "error"
              ? piTurnErrorDetail(piRecordString(message, "errorMessage"))
              : undefined;
        }
      }
      if (turnError !== undefined) {
        return yield* new TextGenerationError({ operation, detail: turnError });
      }
      const data = yield* connection.request({ type: "get_last_assistant_text" });
      const text =
        typeof data === "object" &&
        data !== null &&
        typeof (data as { text?: unknown }).text === "string"
          ? (data as { text: string }).text.trim()
          : "";
      if (!text) {
        return yield* new TextGenerationError({
          operation,
          detail: "Pi returned empty output.",
        });
      }
      return text;
    },
    (effect, request) => {
      const { operation } = request;
      return effect.pipe(
        Effect.timeoutOption(PI_TIMEOUT_MS),
        Effect.flatMap(
          Option.match({
            onNone: () =>
              Effect.fail(new TextGenerationError({ operation, detail: "Pi request timed out." })),
            onSome: (value) => Effect.succeed(value),
          }),
        ),
        Effect.mapError((cause) =>
          isTextGenerationError(cause)
            ? cause
            : new TextGenerationError({
                operation,
                detail: "Pi text generation failed.",
                cause,
              }),
        ),
        Effect.scoped,
      );
    },
  );

  const runPiJson: TextGenerationOperations.Runner = (request) =>
    runPiText(request).pipe(
      Effect.flatMap((text) => TextGenerationOperations.decodeJsonReply(request, "Pi", text)),
    );
  return {
    ...TextGenerationOperations.fromRunner(
      "PiTextGeneration",
      TextGenerationOperations.withoutInvestigation("Pi", runPiJson),
    ),
    generateEphemeral: (modelSelection: ModelSelection, prompt: string, cwd: string) =>
      runPiText({ operation: "generateEphemeral", modelSelection, prompt, cwd }).pipe(
        Effect.map((text) => ({ text })),
      ),
  };
});
