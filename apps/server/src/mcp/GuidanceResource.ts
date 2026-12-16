import type { ProviderAdapterV2TurnInput } from "@seszat/provider-core/server/ProviderAdapter";
import type { McpProviderSessionConfig } from "@seszat/provider-core/server/mcpSession";
import { McpProviderSessions } from "@seszat/provider-core/server/McpProviderSessions";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { McpServer } from "effect/ai";
import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import {
  availableDriver,
  privateConversation,
  privateThread,
} from "../orchestration-v2/LocalGuidance.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { McpInvocationContext } from "./McpInvocationContext.ts";

// A provider credential can outlive a turn. Never look up a procedure by the current
// library contents or retain the snapshot after its provider session is gone.
const turns = new WeakMap<
  McpProviderSessionConfig,
  {
    runId: ProviderAdapterV2TurnInput["runId"];
    attemptId: ProviderAdapterV2TurnInput["attemptId"];
    driver: string;
    owner: string | null;
    remote: boolean;
    readSkill: NonNullable<
      ProviderAdapterV2TurnInput["runtimePolicy"]["localGuidance"]
    >["readSkill"];
  }
>();

export function bindGuidanceTurn(
  session: McpProviderSessionConfig | undefined,
  input: ProviderAdapterV2TurnInput,
) {
  if (!session) return;
  const guidance = input.runtimePolicy.localGuidance;
  if (guidance && input.modelSelection.instanceId === session.providerInstanceId) {
    turns.set(session, {
      runId: input.runId,
      attemptId: input.attemptId,
      driver: input.providerThread.driver,
      owner: input.appThread.ownerSubject ?? null,
      remote: guidance.remote === true,
      readSkill: guidance.readSkill,
    });
  } else {
    turns.delete(session);
  }
}

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const environmentId = yield* (yield* ServerEnvironment).getEnvironmentId;
    const sessions = yield* McpProviderSessions;
    const projections = yield* ProjectionStoreV2;
    const providers = yield* ProviderInstanceRegistry;
    yield* McpServer.registerResource`seszat://guidance/${Schema.String}`({
      name: "Personal skill for this turn",
      mimeType: "text/markdown",
      content: (_uri, id) =>
        Effect.gen(function* () {
          const denied = Effect.fail("Skill unavailable.");
          const scope = Option.getOrUndefined(yield* Effect.serviceOption(McpInvocationContext));
          const caller = scope?.thread;
          if (
            !caller ||
            caller.subagent ||
            scope?.client ||
            !scope?.capabilities.has("orchestration")
          )
            return yield* denied;
          const session = yield* sessions.read(caller.threadId);
          if (
            !session ||
            session.providerSessionId !== caller.providerSessionId ||
            session.providerInstanceId !== caller.providerInstanceId
          )
            return yield* denied;
          const turn = turns.get(session);
          if (
            !turn ||
            (yield* availableDriver(providers, caller.providerInstanceId)) !== turn.driver
          )
            return yield* denied;
          const { thread, runs } = yield* projections
            .getThreadRecords(caller.threadId, ["runs"], { runIds: [turn.runId] })
            .pipe(Effect.mapError(() => "Skill unavailable."));
          const run = runs[0];
          if (
            !(turn.remote ? privateConversation(thread) : privateThread(thread, environmentId)) ||
            (thread.ownerSubject ?? null) !== turn.owner ||
            run?.id !== turn.runId ||
            run.status !== "running" ||
            run.activeAttemptId !== turn.attemptId ||
            run.providerInstanceId !== caller.providerInstanceId
          )
            return yield* denied;
          const result = turn.readSkill(id);
          if (result === undefined) return yield* denied;
          return typeof result === "string"
            ? result
            : yield* result.pipe(Effect.mapError(() => "Skill unavailable."));
        }),
    });
  }),
);
