import {
  type ModelSelection,
  type ProviderSetupError,
  TextGenerationError,
  type UsageTokenTotals,
} from "@seszat/contracts";
import { type AcpError, AcpRequestError } from "@seszat/effect-acp/errors";
import type * as AcpSessionRuntime from "@seszat/provider-acp/server/AcpSessionRuntime";
import { collectSessionConfigOptionValues } from "@seszat/provider-acp/server/runtimeModel";
import type { EphemeralAnswer } from "@seszat/provider-core/server/driver";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import {
  antigravityThinkingConfig,
  applyAntigravityAcpModelSelection,
} from "../provider/acp/AntigravityAcpSupport.ts";
import { writeAntigravityApplicationAgent } from "../provider/acp/AntigravityApplicationAgent.ts";
import { removeAntigravitySessionFiles } from "../provider/acp/AntigravitySessionFiles.ts";
import { watchAntigravityPromptOutcome } from "../provider/acp/AntigravityTurnOutcome.ts";

const operation = "generateEphemeral";
const failed = (detail: string, cause?: unknown) =>
  new TextGenerationError({ operation, detail, ...(cause === undefined ? {} : { cause }) });

export interface AntigravityEphemeralOptions {
  readonly profileDirectory: string;
  readonly defaultModel: Effect.Effect<string | undefined>;
  /** Starts agy in `cwd` as the application agent written there. */
  readonly makeRuntime: (
    cwd: string,
  ) => Effect.Effect<
    AcpSessionRuntime.AcpSessionRuntime["Service"],
    AcpError | ProviderSetupError,
    Scope.Scope
  >;
  readonly withProcess: <A, E, R>(
    stop: Effect.Effect<void>,
    task: Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | ProviderSetupError, R | Scope.Scope>;
}

/** Gemini counts cached input apart from input, and thoughts within output. */
const tokenTotals = (usage: {
  readonly inputTokens: number;
  readonly outputTokens: number;
  readonly cachedReadTokens?: number | null | undefined;
  readonly thoughtTokens?: number | null | undefined;
}): UsageTokenTotals => ({
  uncachedInputTokens: usage.inputTokens,
  cachedInputTokens: usage.cachedReadTokens ?? 0,
  cacheCreationTokens: 0,
  outputTokens: usage.outputTokens,
  reasoningTokens: usage.thoughtTokens ?? 0,
});

/** Answers one prompt as an agent without tools, and removes the session agy saved. */
export const makeAntigravityEphemeral = Effect.fn("makeAntigravityEphemeral")(function* (
  options: AntigravityEphemeralOptions,
) {
  const services = yield* Effect.context<FileSystem.FileSystem | Path.Path>();
  return Effect.fn("AntigravityEphemeral.generate")(
    function* (modelSelection: ModelSelection, prompt: string, cwd: string) {
      const scope = yield* Scope.fork(yield* Effect.scope);
      let sessionId: string | undefined;
      yield* Effect.addFinalizer(() =>
        Scope.close(scope, Exit.void).pipe(
          Effect.andThen(
            Effect.suspend(() =>
              removeAntigravitySessionFiles({
                profileDirectory: options.profileDirectory,
                sessionId,
                cwd,
              }),
            ),
          ),
        ),
      );
      const answer = Effect.gen(function* () {
        yield* writeAntigravityApplicationAgent(cwd, {
          agentId: "ephemeral",
          instructions: "Answer the request with the result alone.",
          tools: [],
        });
        const runtime = yield* options.makeRuntime(cwd);
        const refused = yield* Deferred.make<never, TextGenerationError>();
        const refuse = Deferred.fail(refused, failed("Antigravity asked for a tool or an answer."));
        const reject = () =>
          refuse.pipe(
            Effect.andThen(
              Effect.fail(new AcpRequestError({ code: -32601, errorMessage: "Not available." })),
            ),
          );
        yield* runtime.handleRequestPermission(() =>
          refuse.pipe(Effect.as({ outcome: { outcome: "cancelled" as const } })),
        );
        yield* runtime.handleElicitation(() =>
          refuse.pipe(Effect.as({ action: "decline" as const })),
        );
        yield* runtime.handleUnknownExtRequest(reject);
        let text = "";
        yield* runtime.handleSessionUpdate(({ sessionId: source, update }) =>
          Effect.sync(() => {
            if (
              source === sessionId &&
              update.sessionUpdate === "agent_message_chunk" &&
              update.content.type === "text"
            )
              text += update.content.text;
          }),
        );
        yield* runtime.getEvents().pipe(
          Stream.runForEach((event) =>
            event._tag === "EventStreamBarrier"
              ? Deferred.succeed(event.acknowledge, undefined).pipe(Effect.asVoid)
              : Effect.void,
          ),
          Effect.forkScoped,
        );
        const run = Effect.gen(function* () {
          sessionId = (yield* runtime.start()).sessionId;
          yield* runtime.setMode("default");
          yield* applyAntigravityAcpModelSelection({
            runtime,
            model: modelSelection.model,
            defaultModel: yield* options.defaultModel,
            mapError: (cause) => failed("Could not select the Antigravity model.", cause),
          });
          const thinking = antigravityThinkingConfig(yield* runtime.getConfigOptions);
          const level = modelSelection.options?.find(({ id }) => id === thinking?.id)?.value;
          if (
            thinking !== undefined &&
            typeof level === "string" &&
            level !== thinking.currentValue &&
            collectSessionConfigOptionValues(thinking).includes(level)
          ) {
            // agy can list a level the model then refuses. It answers with its own instead.
            yield* runtime
              .setConfigOption(thinking.id, level)
              .pipe(
                Effect.catchTags({
                  AcpRequestError: (error) =>
                    error.code === -32602 ? Effect.void : Effect.fail(error),
                }),
              );
          }
          const checkOutcome = yield* watchAntigravityPromptOutcome(
            options.profileDirectory,
            sessionId,
          );
          const result = yield* runtime.prompt({ prompt: [{ type: "text", text: prompt }] });
          yield* runtime.drainEvents;
          if (yield* Deferred.isDone(refused)) return yield* Deferred.await(refused);
          // agy streams an upstream failure as its reply and still ends the turn normally.
          const outcome = yield* checkOutcome(result);
          if (outcome !== undefined && outcome !== "completed") {
            return yield* failed(outcome.failure.message);
          }
          if (result.stopReason !== "end_turn") {
            return yield* failed(`Antigravity stopped early: ${result.stopReason}.`);
          }
          return {
            text: text.trim(),
            ...(result.usage == null ? {} : { usage: tokenTotals(result.usage) }),
          } satisfies EphemeralAnswer;
        });
        return yield* Effect.raceFirst(run, Deferred.await(refused));
      }).pipe(Effect.provideService(Scope.Scope, scope));
      return yield* options.withProcess(Scope.close(scope, Exit.void), answer);
    },
    Effect.scoped,
    Effect.provide(services),
    Effect.mapError((cause) =>
      cause instanceof TextGenerationError
        ? cause
        : failed("Antigravity could not answer the request.", cause),
    ),
  );
});
