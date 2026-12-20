import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as Schema from "effect/Schema";
import type { ProviderTurnId, ThreadTokenUsageSnapshot } from "@seszat/contracts";
import { ContextHandoffBudgetError } from "@seszat/provider-core/server/failure";
import {
  ProviderAdapterEventStreamError,
  type ProviderAdapterError,
  type ProviderAdapterEvent,
  type ProviderAdapterSessionRuntime,
} from "@seszat/provider-core/server/ProviderAdapter";

type TurnInput = Parameters<ProviderAdapterSessionRuntime["startTurn"]>[0];
type Terminal = Extract<ProviderAdapterEvent, { type: "turn.terminal" }>;
const isContextHandoffBudgetError = Schema.is(ContextHandoffBudgetError);

/**
 * Compact once before retrying input that has not yet reached the provider.
 * A native thread without accepted turns has nothing to compact, so its budget
 * failure stands.
 */
export function withContextHandoffCompaction(
  session: ProviderAdapterSessionRuntime,
  start: (input: TurnInput, compacted: boolean) => ReturnType<typeof session.startTurn>,
): ProviderAdapterSessionRuntime {
  let active:
    | {
        input: TurnInput;
        turnId?: ProviderTurnId;
        usage: ThreadTokenUsageSnapshot | null;
        settled: boolean;
        done: Deferred.Deferred<Terminal, ProviderAdapterError>;
      }
    | undefined;
  const observe = (events: typeof session.events) =>
    events.pipe(
      Stream.mapEffect((event) =>
        Effect.gen(function* () {
          const compact = active;
          if (compact === undefined) return event;
          if (
            event.type === "provider_turn.updated" &&
            event.providerTurn.providerThreadId === compact.input.providerThread.id &&
            event.providerTurn.runAttemptId === compact.input.attemptId &&
            event.providerTurn.nodeId === compact.input.rootNodeId &&
            event.providerTurn.ordinal === compact.input.providerTurnOrdinal
          ) {
            compact.turnId = event.providerTurn.id;
            const usage = event.providerTurn.tokenUsage;
            if (usage !== undefined) {
              compact.usage = {
                usedTokens: usage.usedTokens,
                ...(usage.maxTokens == null ? {} : { maxTokens: usage.maxTokens }),
              };
            }
            return { ...event, providerTurn: { ...event.providerTurn, inputAccepted: false } };
          }
          if (
            event.type === "turn.terminal" &&
            !compact.settled &&
            event.providerThreadId === compact.input.providerThread.id &&
            event.runOrdinal === compact.input.runOrdinal &&
            event.providerTurnId === compact.turnId
          ) {
            // Failed/interrupted compaction follows the ordinary terminal path.
            // Only its successful internal turn must not finalize the user run.
            compact.settled = true;
            yield* Deferred.succeed(compact.done, event);
            return event.status === "completed" ? null : event;
          }
          return event;
        }),
      ),
      Stream.filter((event): event is ProviderAdapterEvent => event !== null),
      Stream.ensuring(
        Effect.suspend(() =>
          active === undefined
            ? Effect.void
            : Deferred.fail(
                active.done,
                new ProviderAdapterEventStreamError({
                  driver: session.driver,
                  providerSessionId: session.providerSessionId,
                  cause: "Provider event stream ended during context compaction.",
                }),
              ),
        ),
      ),
    );
  return {
    ...session,
    events: observe(session.events),
    ...(session.subscribeEvents === undefined
      ? {}
      : {
          subscribeEvents: (accept) =>
            session.subscribeEvents!(accept).pipe(
              Effect.map((subscription) => ({
                ...subscription,
                events: observe(subscription.events),
              })),
            ),
        }),
    startTurn: (input) =>
      start(input, false).pipe(
        Effect.catchIf(
          (error) =>
            session.compactThread !== undefined &&
            input.nativeThreadHasTurns !== false &&
            error._tag === "ProviderAdapterTurnStartError" &&
            isContextHandoffBudgetError(error.cause),
          () =>
            Effect.gen(function* () {
              const compact = {
                input,
                usage: null as ThreadTokenUsageSnapshot | null,
                settled: false,
                done: yield* Deferred.make<Terminal, ProviderAdapterError>(),
              };
              active = compact;
              yield* session.compactThread!({
                ...input,
                message: { ...input.message, text: "/compact", attachments: [] },
              });
              const terminal = yield* Deferred.await(compact.done);
              if (terminal.status !== "completed") return;
              // Missing post-compaction telemetry is unknown, never the old
              // transcript's occupancy or an estimate from its uncompacted items.
              yield* start(
                {
                  ...input,
                  providerTurnOrdinal: input.providerTurnOrdinal + 1,
                  providerThread: { ...input.providerThread, contextUsage: compact.usage },
                },
                true,
              );
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  active = undefined;
                }),
              ),
            ),
        ),
      ),
  };
}
