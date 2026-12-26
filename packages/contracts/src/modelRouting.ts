import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  EnvironmentId,
  IsoDateTime,
  NonNegativeInt,
  PositiveInt,
  ProjectId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ModelFamily, ProviderOptionSelections } from "./model.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";
import { RuntimeMode } from "./providerPolicy.ts";
import { ServerProviderUsageWindow } from "./providerUsageLimits.ts";
import { TaskComplexity } from "./settings.ts";

/**
 * The local or explicitly configured coordinator owns the policy and rotation.
 * Environments resolve eligibility and keep local provider identities behind `localTargetRef`.
 * @see docs/operations/shared-settings.md
 */
const portableIdPattern = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$/;
const portableId = TrimmedNonEmptyString.check(Schema.isPattern(portableIdPattern));
/** Roomy enough for real Seszat thread/run identifiers, so callers never need to hash theirs. */
const localId = TrimmedNonEmptyString.check(Schema.isMaxLength(512));

/**
 * Identifiers below are portable — the same string means the same thing on
 * every machine. The policy revision is a content hash, so republishing an
 * unchanged document neither bumps it nor invalidates in-flight offers.
 */
export const ModelRoutingPolicyRevision = TrimmedNonEmptyString.check(Schema.isMaxLength(64)).pipe(
  Schema.brand("ModelRoutingPolicyRevision"),
);
export type ModelRoutingPolicyRevision = typeof ModelRoutingPolicyRevision.Type;

/** Derived from a policy target by `modelRoutingCandidateId`, never typed by hand. */
export const ModelRoutingCandidateId = localId.pipe(Schema.brand("ModelRoutingCandidateId"));
export type ModelRoutingCandidateId = typeof ModelRoutingCandidateId.Type;

/** One subscription budget, which several candidates may share. */
export const ModelRoutingPoolId = portableId.pipe(Schema.brand("ModelRoutingPoolId"));
export type ModelRoutingPoolId = typeof ModelRoutingPoolId.Type;

/**
 * Window identifiers come from the proxy: a kind for account-wide windows, or
 * the observed model name for a model-scoped one, which may contain spaces.
 */
const windowIdPattern = /^[A-Za-z0-9][A-Za-z0-9._: -]{0,63}$/;
export const ModelRoutingWindowId = TrimmedNonEmptyString.check(
  Schema.isPattern(windowIdPattern),
).pipe(Schema.brand("ModelRoutingWindowId"));
export type ModelRoutingWindowId = typeof ModelRoutingWindowId.Type;

/**
 * Durable local identity of the work being started — an assignment execution
 * or a delegated child. Together with the environment and the attempt it is
 * the allocation's idempotency key, so a lost reply replays safely.
 */
export const ModelRoutingExecutionId = localId.pipe(Schema.brand("ModelRoutingExecutionId"));
export type ModelRoutingExecutionId = typeof ModelRoutingExecutionId.Type;

export const ModelRoutingRunId = localId.pipe(Schema.brand("ModelRoutingRunId"));
export type ModelRoutingRunId = typeof ModelRoutingRunId.Type;

export const ModelRoutingAllocationId = localId.pipe(Schema.brand("ModelRoutingAllocationId"));
export type ModelRoutingAllocationId = typeof ModelRoutingAllocationId.Type;

/**
 * Headroom divides unused allowance by time remaining, both as fractions of the window.
 * The proxy reports the capacity-weighted value. Unknown headroom is neutral (on pace at 1).
 */
export const MODEL_ROUTING_UNKNOWN_HEADROOM = 1;
/**
 * A session window with at most this much left turns its pool into a reserve:
 * chosen only when nothing else is available. Session windows never rank
 * pools otherwise; the long windows carry the budget that matters.
 */
export const MODEL_ROUTING_SESSION_RESERVE_REMAINING_PERCENT = 10;
/**
 * A window carried by accounts holding less than this share of the pool's
 * capacity is a sliver. The proxy routes around those accounts, so the
 * window's cooldown or exhaustion says nothing about the pool: a sliver
 * neither blocks its pool nor makes it a reserve.
 */
export const MODEL_ROUTING_SLIVER_CAPACITY_SHARE = 0.5;
/** An observation older than this is stale, and stale means unknown. */
export const MODEL_ROUTING_OBSERVATION_STALE_MS = 60 * 60 * 1000;
/** How long an admitted-but-unstarted allocation may hold capacity before it needs confirming. */
export const MODEL_ROUTING_START_LEASE_MS = 5 * 60 * 1000;
/** How long a queued caller should wait before retrying a `waiting` allocation. */
export const MODEL_ROUTING_DEFAULT_RETRY_AFTER_MS = 30 * 1000;

export const MODEL_ROUTING_API_PREFIX = "/v1/model-routing";
export const MODEL_ROUTING_PATHS = {
  policy: `${MODEL_ROUTING_API_PREFIX}/policy`,
  allocations: `${MODEL_ROUTING_API_PREFIX}/allocations`,
  confirmations: `${MODEL_ROUTING_API_PREFIX}/confirmations`,
  activity: `${MODEL_ROUTING_API_PREFIX}/activity`,
  settlements: `${MODEL_ROUTING_API_PREFIX}/settlements`,
  reconciliations: `${MODEL_ROUTING_API_PREFIX}/reconciliations`,
  state: `${MODEL_ROUTING_API_PREFIX}/state`,
} as const;

export const ModelRoutingRole = Schema.Literals(["implementer", "reviewer"]);
export type ModelRoutingRole = typeof ModelRoutingRole.Type;

export const ModelRoutingWindowKind = Schema.Literals(["session", "weekly", "monthly", "other"]);
export type ModelRoutingWindowKind = typeof ModelRoutingWindowKind.Type;

/** Whether a window binds every candidate on the pool or one model family only. */
export const ModelRoutingWindowScope = Schema.Literals(["account", "model"]);
export type ModelRoutingWindowScope = typeof ModelRoutingWindowScope.Type;

export const ModelRoutingWindowStateKind = Schema.Literals(["known", "unknown", "exhausted"]);
export type ModelRoutingWindowStateKind = typeof ModelRoutingWindowStateKind.Type;

/**
 * One entry of a class's ordered list: a harness kind, a model slug and its
 * options — never a provider instance, so the policy stays portable. Which
 * budgets a target spends is not declared here: the proxy publishes the models
 * each pool serves, and the coordinator derives the bindings from that.
 */
export const ModelRoutingTarget = Schema.Struct({
  harness: ProviderDriverKind,
  model: TrimmedNonEmptyString.check(Schema.isMaxLength(200)),
  options: ProviderOptionSelections.pipe(Schema.withDecodingDefault(Effect.succeed([]))),
});
export type ModelRoutingTarget = typeof ModelRoutingTarget.Type;

/** The stable identity of a target: harness, model and options sorted by id. */
export function modelRoutingCandidateId(target: ModelRoutingTarget): ModelRoutingCandidateId {
  // Hermes has no Array#toSorted and contracts ship to mobile.
  const options = [...target.options]
    .sort((left, right) => (left.id < right.id ? -1 : left.id > right.id ? 1 : 0))
    .map((option) => `;${option.id}=${String(option.value)}`)
    .join("");
  return `${target.harness}/${target.model}${options}` as ModelRoutingCandidateId;
}

export function modelRoutingUsesProxyPool(harness: ProviderDriverKind): boolean {
  return harness !== "antigravity";
}

/**
 * The pool model a target runs as: its exact name, else its name without the
 * leading provider segment (`xai/grok-4` runs as `grok-4`).
 */
export function modelRoutingPoolModel(
  poolModels: ReadonlyArray<string>,
  model: string,
): string | null {
  if (poolModels.includes(model)) return model;
  const slash = model.indexOf("/");
  const bare = slash === -1 ? null : model.slice(slash + 1);
  return bare !== null && poolModels.includes(bare) ? bare : null;
}

export const ModelRoutingClassPolicy = Schema.Struct({
  enabled: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(false))),
  targets: Schema.Array(ModelRoutingTarget)
    .check(Schema.isMaxLength(32))
    .pipe(Schema.withDecodingDefault(Effect.succeed([]))),
}).pipe(Schema.withDecodingDefault(Effect.succeed({})));
export type ModelRoutingClassPolicy = typeof ModelRoutingClassPolicy.Type;

/** One policy revision governs every environment at once. */
export const ModelRoutingPolicy = Schema.Struct({
  schemaVersion: Schema.Literal(2),
  boostedFamilies: Schema.optional(Schema.Array(ModelFamily)),
  classes: Schema.Struct({
    routine: ModelRoutingClassPolicy,
    standard: ModelRoutingClassPolicy,
    complex: ModelRoutingClassPolicy,
    all_in: ModelRoutingClassPolicy,
  }),
});
export type ModelRoutingPolicy = typeof ModelRoutingPolicy.Type;

export const ModelRoutingPolicyDocument = Schema.Struct({
  revision: ModelRoutingPolicyRevision,
  updatedAt: IsoDateTime,
  updatedBy: EnvironmentId,
  policy: ModelRoutingPolicy,
});
export type ModelRoutingPolicyDocument = typeof ModelRoutingPolicyDocument.Type;

export const ModelRoutingPolicyResult = Schema.Struct({
  document: Schema.NullOr(ModelRoutingPolicyDocument),
});
export type ModelRoutingPolicyResult = typeof ModelRoutingPolicyResult.Type;

/** `expectedRevision: null` publishes the first policy; a mismatch is a 409. */
export const ModelRoutingPolicyPutRequest = Schema.Struct({
  environmentId: EnvironmentId,
  expectedRevision: Schema.NullOr(ModelRoutingPolicyRevision),
  policy: ModelRoutingPolicy,
});
export type ModelRoutingPolicyPutRequest = typeof ModelRoutingPolicyPutRequest.Type;

/**
 * One window of one pool as the proxy publishes it: the capacity-weighted
 * budget of the accounts behind the pool, aggregated where those accounts
 * live. The coordinator stores these verbatim and ranks on them; it never
 * derives a budget of its own.
 */
export const ModelRoutingPoolWindow = Schema.Struct({
  poolId: ModelRoutingPoolId,
  windowId: ModelRoutingWindowId,
  kind: ModelRoutingWindowKind,
  scope: ModelRoutingWindowScope,
  /** The observed model name a model-scoped window applies to. */
  model: Schema.optional(TrimmedNonEmptyString),
  observedAt: IsoDateTime,
  state: ModelRoutingWindowStateKind,
  /** Present when the state is known. */
  headroom: Schema.optional(Schema.Number),
  /** Capacity-weighted share of the window still unspent, 0..100; absent when unknown. */
  remainingPercent: Schema.optional(Schema.Number),
  /** Share of the pool's capacity held by the accounts that report this window, 0..1. */
  capacityShare: Schema.Number,
  resetsAt: Schema.optional(IsoDateTime),
  members: NonNegativeInt,
});
export type ModelRoutingPoolWindow = typeof ModelRoutingPoolWindow.Type;

/** The proxy's budget contract, `GET /v0/usage/pools`, exactly as the coordinator reads it. */
export const ModelRoutingPoolBudgetsPayload = Schema.Struct({
  pools: Schema.Array(
    Schema.Struct({
      name: Schema.String,
      declared_members: NonNegativeInt,
      /** Model names the pool's accounts serve; targets bind to pools by these. */
      models: Schema.Array(Schema.String).pipe(Schema.withDecodingDefault(Effect.succeed([]))),
      windows: Schema.Array(
        Schema.Struct({
          id: Schema.String,
          kind: Schema.String,
          scope: ModelRoutingWindowScope,
          model: Schema.optional(Schema.NullOr(Schema.String)),
          /** For a model-scoped window, the pool models it binds. */
          models: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
          state: ModelRoutingWindowStateKind,
          headroom: Schema.optional(Schema.Number),
          remaining_percent: Schema.optional(Schema.Number),
          capacity_share: Schema.Number,
          resets_at: Schema.optional(Schema.String),
          observed_at: Schema.optional(Schema.String),
          members: NonNegativeInt,
        }),
      ),
    }),
  ),
});
export type ModelRoutingPoolBudgetsPayload = typeof ModelRoutingPoolBudgetsPayload.Type;

export const ModelRoutingWindowState = Schema.Struct({
  windowId: ModelRoutingWindowId,
  kind: ModelRoutingWindowKind,
  scope: ModelRoutingWindowScope,
  model: Schema.NullOr(TrimmedNonEmptyString),
  /** Pool models a model-scoped window binds; empty for account windows. */
  models: Schema.Array(Schema.String),
  observedAt: IsoDateTime,
  state: ModelRoutingWindowStateKind,
  headroom: Schema.NullOr(Schema.Number),
  remainingPercent: Schema.NullOr(Schema.Number),
  capacityShare: Schema.Number,
  resetsAt: Schema.NullOr(IsoDateTime),
  stale: Schema.Boolean,
  /** The window currently blocks the pool: exhausted and not yet past its reset. */
  exhausted: Schema.Boolean,
});
export type ModelRoutingWindowState = typeof ModelRoutingWindowState.Type;

/**
 * What the coordinator currently believes about one budget. `known: false`
 * means neutral headroom from missing, stale or failed observations, which is
 * reported rather than hidden behind an invented number.
 */
export const ModelRoutingPoolState = Schema.Struct({
  poolId: ModelRoutingPoolId,
  /** Model names the proxy says this pool serves. */
  models: Schema.Array(Schema.String),
  /**
   * False when the proxy's last successful read did not include this pool: its
   * candidates cannot be allocated until the pool is declared there. Distinct
   * from an unreadable proxy, which leaves every pool unknown but allocatable.
   */
  published: Schema.Boolean,
  known: Schema.Boolean,
  headroom: Schema.Number,
  /** A session window is nearly spent: the pool is picked only when nothing else is available. */
  reserve: Schema.Boolean,
  outstanding: NonNegativeInt,
  /** When an exhausted window frees the pool again; null when nothing binds it. */
  availableAt: Schema.NullOr(IsoDateTime),
  windows: Schema.Array(ModelRoutingWindowState),
});
export type ModelRoutingPoolState = typeof ModelRoutingPoolState.Type;

const ModelRoutingLocalBudget = Schema.Struct({
  checkedAt: IsoDateTime,
  windows: Schema.Array(
    Schema.Struct({
      kind: ModelRoutingWindowKind,
      usedPercent: ServerProviderUsageWindow.fields.usedPercent,
      exhausted: ServerProviderUsageWindow.fields.exhausted,
      resetsAt: ServerProviderUsageWindow.fields.resetsAt,
      windowDurationMins: ServerProviderUsageWindow.fields.windowDurationMins,
      /** Published by a proxy that pools several accounts; otherwise derived from the window. */
      headroom: Schema.optional(Schema.Number),
      /** Share of the proxy pool's capacity that reports this window; one account holds all of it. */
      capacityShare: Schema.optional(Schema.Number),
    }),
  ).check(Schema.isMaxLength(2)),
});
export type ModelRoutingLocalBudget = typeof ModelRoutingLocalBudget.Type;

/**
 * One candidate this environment can actually execute right now.
 * `localTargetRef` is opaque to the coordinator: it stores it with the
 * allocation and hands it back, so the caller resolves its own provider
 * instance without the portable policy ever holding a machine-local id.
 */
export const ModelRoutingOfferCandidate = Schema.Struct({
  candidateId: ModelRoutingCandidateId,
  /** Resolved from the environment's own model catalog; drives family exclusion. */
  modelFamily: ModelFamily,
  localTargetRef: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(512))),
  /** Quota read on the executing host, used only for this direct provider's offer. */
  localBudget: Schema.optional(ModelRoutingLocalBudget),
});
export type ModelRoutingOfferCandidate = typeof ModelRoutingOfferCandidate.Type;

/**
 * `attempt` separates a replay from a retarget: the same attempt always
 * returns the same decision without advancing rotation or reserving again,
 * while a new attempt after a genuine start failure is a new, recorded
 * allocation that supersedes the previous one.
 */
export const ModelRoutingAllocationRequest = Schema.Struct({
  environmentId: EnvironmentId,
  executionId: ModelRoutingExecutionId,
  attempt: PositiveInt.pipe(Schema.withDecodingDefault(Effect.succeed(1))),
  /** The revision the offer was built from; a stale one comes back as `policyStale`. */
  policyRevision: Schema.optional(ModelRoutingPolicyRevision),
  complexity: TaskComplexity,
  role: ModelRoutingRole,
  /** Exclusions, already resolved to families by the caller. */
  excludedFamilies: Schema.Array(ModelFamily)
    .check(Schema.isMaxLength(16))
    .pipe(Schema.withDecodingDefault(Effect.succeed([]))),
  candidates: Schema.Array(ModelRoutingOfferCandidate).check(Schema.isMaxLength(128)),
  /** When set, commit this exact offered candidate while advancing rotation across all eligible families. */
  pinCandidateId: Schema.optional(ModelRoutingCandidateId),
  reason: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(500))),
});
export type ModelRoutingAllocationRequest = typeof ModelRoutingAllocationRequest.Type;

export const ModelRoutingAllocationState = Schema.Literals([
  /** Selected, not started yet; holds capacity until its start lease expires. */
  "admitted",
  /** At least one open run. */
  "active",
  /** Open child with no running turn: keeps its model, stops counting as load. */
  "idle",
  "settled",
]);
export type ModelRoutingAllocationState = typeof ModelRoutingAllocationState.Type;

export const ModelRoutingSettlement = Schema.Literals([
  "completed",
  "failed",
  "cancelled",
  "startFailed",
  "superseded",
  /** The owning environment reconciled and no longer knows this execution. */
  "reconciledAbsent",
]);
export type ModelRoutingSettlement = typeof ModelRoutingSettlement.Type;

/** The durable decision. Persist it locally before starting a provider. */
export const ModelRoutingAllocation = Schema.Struct({
  allocationId: ModelRoutingAllocationId,
  environmentId: EnvironmentId,
  executionId: ModelRoutingExecutionId,
  attempt: PositiveInt,
  policyRevision: ModelRoutingPolicyRevision,
  complexity: TaskComplexity,
  role: ModelRoutingRole,
  excludedFamilies: Schema.Array(ModelFamily),
  candidateId: ModelRoutingCandidateId,
  localTargetRef: Schema.NullOr(TrimmedNonEmptyString),
  harness: ProviderDriverKind,
  model: TrimmedNonEmptyString,
  modelFamily: ModelFamily,
  options: ProviderOptionSelections,
  poolIds: Schema.Array(ModelRoutingPoolId),
  state: ModelRoutingAllocationState,
  createdAt: IsoDateTime,
  leaseExpiresAt: IsoDateTime,
  startedAt: Schema.NullOr(IsoDateTime),
  settledAt: Schema.NullOr(IsoDateTime),
  settlement: Schema.NullOr(ModelRoutingSettlement),
  replacesAllocationId: Schema.NullOr(ModelRoutingAllocationId),
  humanReason: TrimmedNonEmptyString,
});
export type ModelRoutingAllocation = typeof ModelRoutingAllocation.Type;

export const ModelRoutingCandidateReasonCode = Schema.Literals([
  "eligible",
  "selected",
  /** Offered, but not a target of this complexity class. */
  "not-in-class",
  "family-excluded",
  /** Configured for the class, but this environment cannot execute it. */
  "not-offered",
  /** An applicable window is exhausted until `availableAt`. */
  "exhausted",
  /** No pool in the proxy's last successful read serves this model. */
  "pool-missing",
]);
export type ModelRoutingCandidateReasonCode = typeof ModelRoutingCandidateReasonCode.Type;

export const ModelRoutingCandidateEvaluation = Schema.Struct({
  candidateId: ModelRoutingCandidateId,
  reasonCode: ModelRoutingCandidateReasonCode,
  poolIds: Schema.Array(ModelRoutingPoolId),
  availableAt: Schema.NullOr(IsoDateTime),
  /** Quota headroom the candidate was ranked by; higher wins. Null when not eligible. */
  headroom: Schema.NullOr(Schema.Number),
});
export type ModelRoutingCandidateEvaluation = typeof ModelRoutingCandidateEvaluation.Type;

export const ModelRoutingUnsatisfiableReasonCode = Schema.Literals([
  "policy-missing",
  "class-disabled",
  /** The class has no targets at all. */
  "class-empty",
  /** This environment offered none of the class's candidates. */
  "no-executable-candidate",
  /** Every remaining candidate belongs to an excluded family. */
  "family-excluded",
  /** No pool the proxy publishes serves any executable candidate's model. */
  "pool-missing",
]);
export type ModelRoutingUnsatisfiableReasonCode = typeof ModelRoutingUnsatisfiableReasonCode.Type;

/**
 * `waiting` is retryable capacity pressure and `unsatisfiable` is a
 * configuration answer: the caller queues the first and surfaces the second
 * instead of weakening the requirement. `policyStale` carries the current
 * document so the caller can rebuild its offer and retry immediately.
 */
export const ModelRoutingAllocationResponse = Schema.Union([
  Schema.Struct({
    status: Schema.Literal("allocated"),
    allocation: ModelRoutingAllocation,
    pools: Schema.Array(ModelRoutingPoolState),
    candidates: Schema.Array(ModelRoutingCandidateEvaluation),
  }),
  Schema.Struct({
    status: Schema.Literal("waiting"),
    retryAfterMs: PositiveInt,
    availableAt: Schema.NullOr(IsoDateTime),
    reason: TrimmedNonEmptyString,
    candidates: Schema.Array(ModelRoutingCandidateEvaluation),
  }),
  Schema.Struct({
    status: Schema.Literal("unsatisfiable"),
    reasonCode: ModelRoutingUnsatisfiableReasonCode,
    reason: TrimmedNonEmptyString,
    candidates: Schema.Array(ModelRoutingCandidateEvaluation),
  }),
  Schema.Struct({
    status: Schema.Literal("policyStale"),
    document: ModelRoutingPolicyDocument,
  }),
]);
export type ModelRoutingAllocationResponse = typeof ModelRoutingAllocationResponse.Type;

/** Omit `attempt` to address the execution's latest attempt. */
export const ModelRoutingConfirmRequest = Schema.Struct({
  environmentId: EnvironmentId,
  executionId: ModelRoutingExecutionId,
  attempt: Schema.optional(PositiveInt),
});
export type ModelRoutingConfirmRequest = typeof ModelRoutingConfirmRequest.Type;

export const ModelRoutingConfirmReasonCode = Schema.Literals([
  "unknown-allocation",
  "settled",
  "superseded",
]);
export type ModelRoutingConfirmReasonCode = typeof ModelRoutingConfirmReasonCode.Type;

/**
 * Answers "may I still launch this?" for an admission whose start lease
 * expired. Confirmation renews the lease and never changes the selection: an
 * expired lease is not proof that anything stopped, and it can never authorize
 * a second execution of the same work.
 */
export const ModelRoutingConfirmResult = Schema.Union([
  Schema.Struct({
    confirmed: Schema.Literal(true),
    allocation: ModelRoutingAllocation,
  }),
  Schema.Struct({
    confirmed: Schema.Literal(false),
    reasonCode: ModelRoutingConfirmReasonCode,
    reason: TrimmedNonEmptyString,
    allocation: Schema.NullOr(ModelRoutingAllocation),
  }),
]);
export type ModelRoutingConfirmResult = typeof ModelRoutingConfirmResult.Type;

export const ModelRoutingActivityPhase = Schema.Literals(["started", "heartbeat", "ended"]);
export type ModelRoutingActivityPhase = typeof ModelRoutingActivityPhase.Type;

/**
 * A follow-up turn reports activity under a new `runId` against the existing
 * allocation; it never asks for another model. Steering an open run is another
 * heartbeat on the same run, not a second reservation.
 */
export const ModelRoutingActivityRequest = Schema.Struct({
  environmentId: EnvironmentId,
  executionId: ModelRoutingExecutionId,
  attempt: Schema.optional(PositiveInt),
  runId: ModelRoutingRunId,
  phase: ModelRoutingActivityPhase,
});
export type ModelRoutingActivityRequest = typeof ModelRoutingActivityRequest.Type;

export const ModelRoutingActivityResult = Schema.Struct({
  allocation: Schema.NullOr(ModelRoutingAllocation),
  openRunIds: Schema.Array(ModelRoutingRunId),
});
export type ModelRoutingActivityResult = typeof ModelRoutingActivityResult.Type;

export const ModelRoutingSettleRequest = Schema.Struct({
  environmentId: EnvironmentId,
  executionId: ModelRoutingExecutionId,
  attempt: Schema.optional(PositiveInt),
  outcome: ModelRoutingSettlement,
  detail: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(500))),
});
export type ModelRoutingSettleRequest = typeof ModelRoutingSettleRequest.Type;

/** Idempotent: the first settlement stands, and an unknown execution is not an error. */
export const ModelRoutingSettleResult = Schema.Struct({
  allocation: Schema.NullOr(ModelRoutingAllocation),
});
export type ModelRoutingSettleResult = typeof ModelRoutingSettleResult.Type;

export const ModelRoutingReconcileExecution = Schema.Struct({
  executionId: ModelRoutingExecutionId,
  attempt: Schema.optional(PositiveInt),
  openRunIds: Schema.Array(ModelRoutingRunId)
    .check(Schema.isMaxLength(64))
    .pipe(Schema.withDecodingDefault(Effect.succeed([]))),
});
export type ModelRoutingReconcileExecution = typeof ModelRoutingReconcileExecution.Type;

/**
 * The owning environment is authoritative about its own work. Runs it no
 * longer reports are closed; with `settleAbsent`, allocations it no longer
 * knows are settled as absent. Until that report arrives, disconnected
 * activity stays outstanding rather than being guessed away.
 */
export const ModelRoutingReconcileRequest = Schema.Struct({
  environmentId: EnvironmentId,
  executions: Schema.Array(ModelRoutingReconcileExecution).check(Schema.isMaxLength(512)),
  settleAbsent: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(true))),
});
export type ModelRoutingReconcileRequest = typeof ModelRoutingReconcileRequest.Type;

export const ModelRoutingReconcileResult = Schema.Struct({
  /** This environment's still-open allocations after reconciliation. */
  allocations: Schema.Array(ModelRoutingAllocation),
  settledAllocationIds: Schema.Array(ModelRoutingAllocationId),
  closedRuns: NonNegativeInt,
});
export type ModelRoutingReconcileResult = typeof ModelRoutingReconcileResult.Type;

export const ModelRoutingStateResult = Schema.Struct({
  serverTime: IsoDateTime,
  policyRevision: Schema.NullOr(ModelRoutingPolicyRevision),
  poolBudgetFresh: Schema.optional(Schema.Boolean),
  pools: Schema.Array(ModelRoutingPoolState),
  /** Open allocations, filtered to one environment when the request names it. */
  allocations: Schema.Array(ModelRoutingAllocation),
});
export type ModelRoutingStateResult = typeof ModelRoutingStateResult.Type;

export const ModelRoutingPreviewCandidate = Schema.Struct({
  candidateId: ModelRoutingCandidateId,
  instanceId: ProviderInstanceId,
  harness: ProviderDriverKind,
  model: TrimmedNonEmptyString,
  modelFamily: ModelFamily,
  options: ProviderOptionSelections,
  available: Schema.Boolean,
  reserve: Schema.Boolean,
  headroom: Schema.NullOr(Schema.Number),
  availableAt: Schema.NullOr(IsoDateTime),
  reasonCode: ModelRoutingCandidateReasonCode,
});
export type ModelRoutingPreviewCandidate = typeof ModelRoutingPreviewCandidate.Type;

export const ModelRoutingTierPreview = Schema.Struct({
  complexity: TaskComplexity,
  enabled: Schema.Boolean,
  status: Schema.Literals(["ready", "waiting", "unsatisfiable"]),
  reason: Schema.NullOr(TrimmedNonEmptyString),
  winner: Schema.NullOr(ModelRoutingPreviewCandidate),
  /** Winner first (when ready), followed by one best candidate per remaining model family in this tier. */
  alternatives: Schema.Array(ModelRoutingPreviewCandidate),
});
export type ModelRoutingTierPreview = typeof ModelRoutingTierPreview.Type;

export const ModelRoutingPreviewRequest = Schema.Struct({
  projectId: Schema.optional(Schema.NullOr(ProjectId)),
  runtimeMode: Schema.optional(RuntimeMode),
  locationContext: Schema.optional(Schema.Boolean),
  tiers: Schema.optional(Schema.Array(TaskComplexity)),
});
export type ModelRoutingPreviewRequest = typeof ModelRoutingPreviewRequest.Type;

export const ModelRoutingPreviewResult = Schema.Struct({
  source: Schema.Literals(["policy", "default"]),
  policyRevision: Schema.NullOr(ModelRoutingPolicyRevision),
  tiers: Schema.Array(ModelRoutingTierPreview),
});
export type ModelRoutingPreviewResult = typeof ModelRoutingPreviewResult.Type;

export const ModelRoutingErrorCode = Schema.Literals([
  "invalid-request",
  "unauthorized",
  /** The idempotency key was reused for different requirements. */
  "requirements-mismatch",
  "policy-revision-conflict",
  "policy-missing",
  "internal-error",
]);
export type ModelRoutingErrorCode = typeof ModelRoutingErrorCode.Type;

export const ModelRoutingErrorResponse = Schema.Struct({
  error: TrimmedNonEmptyString,
  code: ModelRoutingErrorCode,
});
export type ModelRoutingErrorResponse = typeof ModelRoutingErrorResponse.Type;
