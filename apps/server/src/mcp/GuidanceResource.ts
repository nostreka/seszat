import { type GuidanceForRoles, isDelegatedAppThread, OrchestratorMcpFailure } from "@seszat/contracts";
import type { ProviderAdapterTurnInput } from "@seszat/provider-core/server/ProviderAdapter";
import type { McpProviderSessionConfig } from "@seszat/provider-core/server/mcpSession";
import { McpProviderSessions } from "@seszat/provider-core/server/McpProviderSessions";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import {
  eligibleOwnerThread,
  localSubagent,
  OWNER_SKILL_READ_MAX_BYTES,
  OWNER_SKILL_TURN_MAX_BYTES,
  privateConversation,
  privateThread,
} from "../orchestration-v2/LocalGuidance.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { McpInvocationContext } from "./McpInvocationContext.ts";

interface BoundGuidanceTurn {
  readonly source: "owner" | "local" | "remote";
  readonly runId: ProviderAdapterTurnInput["runId"];
  readonly attemptId: ProviderAdapterTurnInput["attemptId"];
  readonly driver: string;
  readonly owner: string | null;
  readonly skills: ReadonlySet<string>;
  readonly readSkill: (
    skill: string,
    path?: string,
  ) => string | undefined | Effect.Effect<string, string>;
  readonly editGuidance?: NonNullable<
    NonNullable<ProviderAdapterTurnInput["runtimePolicy"]["ownerLibrary"]>["editGuidance"]
  >;
  totalReadBytes: number;
}

// A provider credential can outlive a turn. Never look up a procedure by the current
// library contents or retain the snapshot after its provider session is gone.
const turns = new WeakMap<McpProviderSessionConfig, BoundGuidanceTurn>();

export function bindGuidanceTurn(
  session: McpProviderSessionConfig | undefined,
  input: ProviderAdapterTurnInput,
) {
  if (!session) return;
  if (input.modelSelection.instanceId !== session.providerInstanceId) {
    turns.delete(session);
    return;
  }
  const ownerLibrary = input.runtimePolicy.ownerLibrary;
  if (ownerLibrary) {
    turns.set(session, {
      source: "owner",
      runId: input.runId,
      attemptId: input.attemptId,
      driver: input.providerThread.driver,
      owner: input.appThread.ownerSubject ?? null,
      skills: new Set(ownerLibrary.skills),
      readSkill: ownerLibrary.readSkill,
      ...(ownerLibrary.editGuidance === undefined
        ? {}
        : { editGuidance: ownerLibrary.editGuidance }),
      totalReadBytes: 0,
    });
    return;
  }
  const guidance = input.runtimePolicy.localGuidance;
  if (guidance) {
    turns.set(session, {
      source: guidance.remote === true ? "remote" : "local",
      runId: input.runId,
      attemptId: input.attemptId,
      driver: input.providerThread.driver,
      owner: input.appThread.ownerSubject ?? null,
      skills: new Set(guidance.skills ?? []),
      readSkill: guidance.readSkill,
      totalReadBytes: 0,
    });
    return;
  }
  turns.delete(session);
}

function isValidRelativeSkillPath(path: string): boolean {
  if (path.length === 0 || path.length > 512) return false;
  if (path.includes("\0") || path.includes("\\") || path.startsWith("/")) return false;
  const segments = path.split("/");
  return segments.every(
    (segment) => segment.length > 0 && segment !== "." && segment !== "..",
  );
}

const deniedSkill = (
  message = "Skill unavailable.",
  code: "capability_denied" | "invalid_request" = "capability_denied",
) => Effect.fail(new OrchestratorMcpFailure({ code, message }));

const deniedEdit = (message = "Guidance editing is unavailable for this turn.") =>
  Effect.fail(new OrchestratorMcpFailure({ code: "capability_denied", message }));

const verifyActiveTurn = Effect.fn("GuidanceResource.verifyActiveTurn")(function* (options: {
  readonly allowSubagent: boolean;
  readonly denied: () => Effect.Effect<never, OrchestratorMcpFailure>;
}) {
  const scope = Option.getOrUndefined(yield* Effect.serviceOption(McpInvocationContext));
  const caller = scope?.thread;
  if (
    !caller ||
    scope?.client ||
    !scope?.capabilities.has("orchestration") ||
    (!options.allowSubagent && caller.subagent)
  ) {
    return yield* options.denied();
  }
  const sessions = yield* McpProviderSessions;
  const session = yield* sessions.read(caller.threadId);
  if (
    !session ||
    session.environmentId !== scope.environmentId ||
    session.providerSessionId !== caller.providerSessionId ||
    session.providerInstanceId !== caller.providerInstanceId
  ) {
    return yield* options.denied();
  }
  const turn = turns.get(session);
  if (!turn) return yield* options.denied();
  const providers = yield* ProviderInstanceRegistry;
  const instance = yield* providers.getInstance(caller.providerInstanceId);
  const provider = instance === undefined ? undefined : yield* instance.snapshot.getSnapshot;
  if (
    !provider ||
    provider.driver !== turn.driver ||
    provider.applicationOnly ||
    !provider.enabled ||
    !provider.installed ||
    provider.availability === "unavailable"
  ) {
    return yield* options.denied();
  }
  const projections = yield* ProjectionStoreV2;
  const { thread, runs } = yield* projections
    .getThreadRecords(caller.threadId, ["runs"], { runIds: [turn.runId] })
    .pipe(Effect.catchCause(() => options.denied()));
  const run = runs[0];
  if (
    (thread.ownerSubject ?? null) !== turn.owner ||
    run?.id !== turn.runId ||
    run.status !== "running" ||
    run.activeAttemptId !== turn.attemptId ||
    run.providerInstanceId !== caller.providerInstanceId
  ) {
    return yield* options.denied();
  }
  if (turn.source === "remote") {
    if (caller.subagent || !privateConversation(thread)) {
      return yield* options.denied();
    }
  } else if (turn.source === "local") {
    if (caller.subagent || !privateThread(thread, scope.environmentId)) {
      return yield* options.denied();
    }
  } else {
    let parent: typeof thread | undefined;
    if (caller.subagent || localSubagent(thread)) {
      if (!options.allowSubagent) return yield* options.denied();
      const parentId = thread.lineage.parentThreadId;
      if (parentId === null) return yield* options.denied();
      parent = yield* projections
        .getThread(parentId)
        .pipe(Effect.catchCause(() => Effect.succeed(undefined)));
    }
    if (!eligibleOwnerThread(thread, scope.environmentId, parent)) {
      return yield* options.denied();
    }
  }
  return { turn, thread, caller };
});

export const readSkillForCaller = Effect.fn("GuidanceResource.readSkillForCaller")(function* (input: {
  readonly skill: string;
  readonly path?: string | undefined;
}) {
  if (input.path !== undefined && !isValidRelativeSkillPath(input.path)) {
    return yield* deniedSkill("Invalid skill file path.", "invalid_request");
  }
  const { turn } = yield* verifyActiveTurn({
    allowSubagent: true,
    denied: () => deniedSkill(),
  });
  if (turn.source !== "owner" && input.path !== undefined && input.path !== "SKILL.md") {
    return yield* deniedSkill("Skill sub-paths are not supported for this turn.", "invalid_request");
  }
  if (!turn.skills.has(input.skill)) {
    return yield* deniedSkill();
  }
  const raw = turn.readSkill(input.skill, input.path);
  if (raw === undefined) return yield* deniedSkill();
  const content =
    typeof raw === "string"
      ? raw
      : yield* raw.pipe(
          Effect.mapError(
            (message) => new OrchestratorMcpFailure({ code: "capability_denied", message }),
          ),
        );
  const bytes = Buffer.byteLength(content, "utf8");
  if (bytes > OWNER_SKILL_READ_MAX_BYTES) {
    return yield* deniedSkill("Skill file exceeds the per-read size limit.");
  }
  if (turn.totalReadBytes + bytes > OWNER_SKILL_TURN_MAX_BYTES) {
    return yield* deniedSkill("Skill read budget exceeded for this turn.");
  }
  turn.totalReadBytes += bytes;
  return {
    skill: input.skill,
    path: input.path ?? "SKILL.md",
    content,
  };
});

export const editGuidanceForCaller = Effect.fn("GuidanceResource.editGuidanceForCaller")(function* (
  input: {
    readonly action: "save" | "remove" | "list";
    readonly kind?: "instruction" | "skill" | undefined;
    readonly name?: string | undefined;
    readonly purpose?: string | undefined;
    readonly instructions?: string | undefined;
    readonly forRoles?: GuidanceForRoles | undefined;
    readonly reason?: string | undefined;
  },
) {
  const { turn, thread } = yield* verifyActiveTurn({
    allowSubagent: false,
    denied: () => deniedEdit(),
  });
  if (turn.source !== "owner" || !turn.editGuidance || isDelegatedAppThread(thread)) {
    return yield* deniedEdit();
  }
  return yield* turn
    .editGuidance({
      action: input.action,
      ...(input.kind === undefined ? {} : { kind: input.kind }),
      ...(input.name === undefined ? {} : { name: input.name }),
      ...(input.purpose === undefined ? {} : { purpose: input.purpose }),
      ...(input.instructions === undefined ? {} : { instructions: input.instructions }),
      ...(input.forRoles === undefined ? {} : { forRoles: input.forRoles }),
      ...(input.reason === undefined ? {} : { reason: input.reason }),
    })
    .pipe(
      Effect.mapError(
        (message) => new OrchestratorMcpFailure({ code: "orchestration_error", message }),
      ),
    );
});
