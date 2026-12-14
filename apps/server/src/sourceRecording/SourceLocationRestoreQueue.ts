import {
  SourceLocationRestoreError,
  SourceLocationRestoreInput,
  type SourceLocationRestoreResult,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { EffectOutboxV2 } from "../orchestration-v2/EffectOutbox.ts";

const encodeInput = Schema.encodeSync(Schema.fromJsonString(SourceLocationRestoreInput));
const isRestoreError = Schema.is(SourceLocationRestoreError);

/** The existing outbox owns ordering, recovery and the durable completion receipt. */
export class SourceLocationRestoreQueue extends Context.Service<
  SourceLocationRestoreQueue,
  {
    readonly request: (
      input: SourceLocationRestoreInput,
    ) => Effect.Effect<SourceLocationRestoreResult, SourceLocationRestoreError>;
  }
>()("@seszat/server/sourceRecording/SourceLocationRestoreQueue") {}

export const layer = Layer.effect(
  SourceLocationRestoreQueue,
  Effect.gen(function* () {
    const outbox = yield* EffectOutboxV2;
    const sql = yield* SqlClient.SqlClient;
    const request = Effect.fn("SourceLocationRestoreQueue.request")(
      function* (input: SourceLocationRestoreInput) {
        const id = `source-restore:${input.commandId}`;
        const existed = yield* sql.withTransaction(
          Effect.gen(function* () {
            const existing = yield* outbox.get(id);
            if (Option.isSome(existing)) {
              const effect = existing.value;
              if (
                effect.threadId !== input.threadId ||
                effect.request.type !== "source.location.restore" ||
                encodeInput(effect.request.input) !== encodeInput(input)
              ) {
                return yield* new SourceLocationRestoreError({
                  message:
                    "This restore command belongs to a different request. Refresh the preview before restoring.",
                });
              }
              return true;
            }
            yield* outbox.enqueue([
              {
                id,
                threadId: input.threadId,
                commandId: input.commandId,
                request: { type: "source.location.restore", input },
              },
            ]);
            return false;
          }),
        );
        yield* outbox.notifyAvailable();
        const completed = yield* outbox.awaitSettled(id);
        if (completed.status !== "succeeded")
          return yield* new SourceLocationRestoreError({
            message:
              completed.lastError ??
              "The restore was cancelled. Refresh the preview before trying again.",
          });
        return {
          threadId: input.threadId,
          locationId: input.locationId,
          targetId: input.targetId,
          status: existed ? ("already-restored" as const) : ("restored" as const),
        };
      },
      Effect.mapError((error) =>
        isRestoreError(error) ? error : new SourceLocationRestoreError({ message: String(error) }),
      ),
    );
    return SourceLocationRestoreQueue.of({ request });
  }),
);
