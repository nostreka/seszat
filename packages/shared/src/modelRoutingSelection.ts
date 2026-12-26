import type { ModelFamily } from "@seszat/contracts";
import {
  MODEL_ROUTING_OBSERVATION_STALE_MS,
  MODEL_ROUTING_SLIVER_CAPACITY_SHARE,
  MODEL_ROUTING_SESSION_RESERVE_REMAINING_PERCENT,
  MODEL_ROUTING_UNKNOWN_HEADROOM,
  type ModelRoutingLocalBudget,
  type ModelRoutingWindowKind,
  type ModelRoutingWindowScope,
  type ModelRoutingWindowStateKind,
} from "@seszat/contracts/modelRouting";

/**
 * The proxy's long-window headroom weights rotation. Short session windows
 * put nearly spent pools in reserve. Models of the same family sharing a
 * budget rotate within one slot, so adding aliases does not change the split.
 */
const MIN_HEADROOM_WEIGHT = 0.01;
const FAMILY_BOOST = 2;
const TIE_EPSILON = 1e-9;

interface QuotaWindow {
  readonly kind: ModelRoutingWindowKind;
  readonly observedAtMs: number;
  readonly state: ModelRoutingWindowStateKind;
  readonly headroom: number | null;
  readonly remainingPercent: number | null;
  /** Share of the pool's capacity held by the accounts reporting this window, 0..1. */
  readonly capacityShare: number;
  readonly resetsAtMs: number | null;
}

/** One window of one pool, as the proxy last published it. */
export interface PoolWindow extends QuotaWindow {
  readonly poolId: string;
  readonly windowId: string;
  /** Account-wide windows bind every candidate on the pool; model-scoped ones bind those that name them. */
  readonly scope: ModelRoutingWindowScope;
}

export interface CandidateBinding {
  readonly poolId: string;
  /** Model-scoped windows of that pool this candidate also consumes. */
  readonly windowIds: ReadonlyArray<string>;
}

export interface SelectableCandidate {
  readonly candidateId: string;
  readonly modelFamily: ModelFamily;
  readonly bindings: ReadonlyArray<CandidateBinding>;
  readonly localBudget?: ModelRoutingLocalBudget | undefined;
}

export interface RotationState {
  /** Smooth round-robin accumulator per budget group. */
  readonly weights: ReadonlyMap<string, number>;
  /** Position inside a budget group, so equivalent aliases rotate. */
  readonly cursors: ReadonlyMap<string, number>;
}

export interface PoolHeadroom {
  readonly headroom: number;
  readonly reserve: boolean;
  readonly known: boolean;
}

export type CandidateUnavailableReason = "exhausted" | "pool-missing";

export interface CandidateAvailability {
  readonly available: boolean;
  readonly reason: CandidateUnavailableReason | null;
  /** When an exhausted window frees the candidate; null when nothing binds it or the block is open-ended. */
  readonly availableAtMs: number | null;
}

export interface SelectionInput {
  readonly candidates: ReadonlyArray<SelectableCandidate>;
  readonly windows: ReadonlyArray<PoolWindow>;
  /**
   * Pools the proxy's last successful read published, or null when there has
   * been no usable read: then nothing is known and nothing is missing, and
   * every pool participates at neutral headroom. A monitoring gap must never
   * turn into a routing outage.
   */
  readonly publishedPools: ReadonlySet<string> | null;
  readonly rotation: RotationState;
  readonly boostedFamilies: ReadonlyArray<ModelFamily>;
  readonly pinCandidateId?: string | undefined;
  readonly nowMs: number;
}

export interface SelectionResult {
  readonly candidateId: string;
  readonly groupKey: string;
  readonly headroom: number;
  readonly reserve: boolean;
  /** Groups whose rotation accumulator moved, and the chosen group's new cursor. */
  readonly rotationWeightUpdates: ReadonlyMap<string, number>;
  readonly cursorUpdate: { readonly groupKey: string; readonly cursor: number };
}

export interface SelectionOutcome {
  readonly selected: SelectionResult | null;
  readonly shares: ReadonlyArray<{ readonly family: ModelFamily; readonly share: number }>;
  /** Per candidate, whether it could be allocated right now and why not. */
  readonly availability: ReadonlyMap<string, CandidateAvailability>;
  /** Earliest moment any candidate frees up; null when none is known. */
  readonly availableAtMs: number | null;
  /** Per eligible candidate, the headroom it was ranked by. */
  readonly headrooms: ReadonlyMap<string, number>;
  /** Per eligible candidate, whether a session window placed it in reserve. */
  readonly reserves: ReadonlyMap<string, boolean>;
}

function isStale(window: QuotaWindow, nowMs: number): boolean {
  return nowMs - window.observedAtMs > MODEL_ROUTING_OBSERVATION_STALE_MS;
}

/**
 * An exhausted window binds until its reset even when the reading is old — the
 * reset time is the authority. Without a reset time we only trust a fresh
 * reading, so a forgotten refusal cannot strand a pool forever.
 */
export function windowBlock(
  window: QuotaWindow,
  nowMs: number,
): { readonly blocked: boolean; readonly untilMs: number | null } {
  if (window.state !== "exhausted" || window.capacityShare < MODEL_ROUTING_SLIVER_CAPACITY_SHARE) {
    return { blocked: false, untilMs: null };
  }
  if (window.resetsAtMs !== null) {
    return window.resetsAtMs > nowMs
      ? { blocked: true, untilMs: window.resetsAtMs }
      : { blocked: false, untilMs: null };
  }
  return isStale(window, nowMs)
    ? { blocked: false, untilMs: null }
    : { blocked: true, untilMs: null };
}

/**
 * Windows binding one candidate on one pool: every account-wide window, plus
 * the model-scoped ones this candidate opted into. A sublimit on a family the
 * candidate does not run is not its concern.
 */
function applicableWindows(
  windows: ReadonlyArray<PoolWindow>,
  binding: CandidateBinding,
): ReadonlyArray<PoolWindow> {
  const named = new Set(binding.windowIds);
  return windows.filter(
    (window) =>
      window.poolId === binding.poolId &&
      (window.scope === "account" || named.has(window.windowId)),
  );
}

/**
 * The tightest long window ranks the pool. A pool with no fresh, known long
 * window stays unknown and neutral: never a zero-usage reading.
 */
export function poolHeadroom(windows: ReadonlyArray<QuotaWindow>, nowMs: number): PoolHeadroom {
  const usable = windows.filter((window) => !isStale(window, nowMs));
  const reserve = usable.some(
    (window) =>
      window.kind === "session" &&
      window.capacityShare >= MODEL_ROUTING_SLIVER_CAPACITY_SHARE &&
      (window.state === "exhausted" ||
        (window.remainingPercent !== null &&
          window.remainingPercent <= MODEL_ROUTING_SESSION_RESERVE_REMAINING_PERCENT)),
  );
  const ranking = usable.filter(
    (window) => window.kind !== "session" && window.state === "known" && window.headroom !== null,
  );
  if (ranking.length === 0) {
    return { headroom: MODEL_ROUTING_UNKNOWN_HEADROOM, reserve, known: false };
  }
  const headroom = ranking.reduce(
    (tightest, window) => Math.min(tightest, window.headroom ?? tightest),
    Number.POSITIVE_INFINITY,
  );
  return { headroom, reserve, known: true };
}

function localBudgetWindows(budget: ModelRoutingLocalBudget, nowMs: number): QuotaWindow[] {
  const observedAtMs = Date.parse(budget.checkedAt);
  return budget.windows.flatMap((window): QuotaWindow[] => {
    const resetsAtMs = window.resetsAt === undefined ? null : Date.parse(window.resetsAt);
    if (resetsAtMs !== null && resetsAtMs <= nowMs) return [];
    const remainingPercent = 100 - window.usedPercent;
    const durationMs = (window.windowDurationMins ?? 0) * 60_000;
    const timeShare =
      resetsAtMs === null || durationMs === 0
        ? 1
        : Math.min(1, Math.max(0.01, (resetsAtMs - observedAtMs) / durationMs));
    return [
      {
        kind: window.kind,
        observedAtMs,
        state: (window.exhausted ?? remainingPercent === 0) ? "exhausted" : "known",
        headroom: window.headroom ?? remainingPercent / 100 / timeShare,
        remainingPercent,
        capacityShare: window.capacityShare ?? 1,
        resetsAtMs,
      },
    ];
  });
}

function normalizedBindings(
  candidate: SelectableCandidate,
): ReadonlyArray<{ readonly poolId: string; readonly windowIds: ReadonlyArray<string> }> {
  return candidate.bindings
    .map((binding) => ({
      poolId: binding.poolId,
      windowIds: [...new Set(binding.windowIds)].sort(),
    }))
    .sort((left, right) => (left.poolId < right.poolId ? -1 : left.poolId > right.poolId ? 1 : 0));
}

/** Non-reserve beats reserve; then more headroom wins. Zero means a tie. */
function compareRank(
  left: { readonly headroom: number; readonly reserve: boolean },
  right: { readonly headroom: number; readonly reserve: boolean },
): number {
  if (left.reserve !== right.reserve) return left.reserve ? -1 : 1;
  const difference = left.headroom - right.headroom;
  return Math.abs(difference) <= TIE_EPSILON ? 0 : difference;
}

export function selectCandidate(input: SelectionInput): SelectionOutcome {
  const availability = new Map<string, CandidateAvailability>();
  const headrooms = new Map<string, number>();
  const reserves = new Map<string, boolean>();
  const groups = new Map<
    string,
    {
      readonly poolKey: string;
      readonly modelFamily: ModelFamily;
      readonly headroom: number;
      readonly reserve: boolean;
      readonly candidateIds: Array<string>;
    }
  >();
  let earliestAvailableAtMs: number | null = null;

  for (const candidate of input.candidates) {
    const bindings = normalizedBindings(candidate);
    let blocked = false;
    let missing = false;
    let candidateAvailableAtMs: number | null = null;
    let candidateOpenEnded = false;
    let headroom = Number.POSITIVE_INFINITY;
    let reserve = false;

    const budgets: Array<ReadonlyArray<QuotaWindow>> = [];
    if (candidate.localBudget) budgets.push(localBudgetWindows(candidate.localBudget, input.nowMs));
    for (const binding of bindings) {
      if (input.publishedPools !== null && !input.publishedPools.has(binding.poolId))
        missing = true;
      else budgets.push(applicableWindows(input.windows, binding));
    }
    for (const applicable of budgets) {
      for (const window of applicable) {
        const block = windowBlock(window, input.nowMs);
        if (!block.blocked) continue;
        blocked = true;
        if (block.untilMs === null) {
          candidateOpenEnded = true;
        } else {
          candidateAvailableAtMs =
            candidateAvailableAtMs === null
              ? block.untilMs
              : Math.max(candidateAvailableAtMs, block.untilMs);
        }
      }
      const pressure = poolHeadroom(applicable, input.nowMs);
      headroom = Math.min(headroom, pressure.headroom);
      reserve ||= pressure.reserve;
    }
    if (!Number.isFinite(headroom)) headroom = MODEL_ROUTING_UNKNOWN_HEADROOM;

    if (missing) {
      // A pool the proxy does not publish is a configuration answer, not a
      // capacity one: no reset will free it, so it carries no availableAt.
      availability.set(candidate.candidateId, {
        available: false,
        reason: "pool-missing",
        availableAtMs: null,
      });
      continue;
    }

    const knownAvailableAtMs = candidateOpenEnded ? null : candidateAvailableAtMs;
    availability.set(candidate.candidateId, {
      available: !blocked,
      reason: blocked ? "exhausted" : null,
      availableAtMs: knownAvailableAtMs,
    });
    if (blocked) {
      if (knownAvailableAtMs !== null) {
        earliestAvailableAtMs =
          earliestAvailableAtMs === null
            ? knownAvailableAtMs
            : Math.min(earliestAvailableAtMs, knownAvailableAtMs);
      }
      continue;
    }

    headrooms.set(candidate.candidateId, headroom);
    reserves.set(candidate.candidateId, reserve);
    const poolKey = bindings.map((binding) => binding.poolId).join("|");
    const groupKey = `${poolKey}/${candidate.modelFamily}`;
    const existing = groups.get(groupKey);
    const rank = { headroom, reserve };
    if (existing === undefined || compareRank(rank, existing) > 0) {
      groups.set(groupKey, {
        ...rank,
        poolKey,
        modelFamily: candidate.modelFamily,
        candidateIds: [candidate.candidateId],
      });
    } else if (compareRank(rank, existing) === 0) {
      existing.candidateIds.push(candidate.candidateId);
    }
  }

  if (groups.size === 0) {
    return {
      selected: null,
      shares: [],
      availability,
      availableAtMs: earliestAvailableAtMs,
      headrooms,
      reserves,
    };
  }

  let pinnedGroupKey: string | undefined;
  if (input.pinCandidateId !== undefined) {
    for (const [groupKey, group] of groups) {
      if (group.candidateIds.includes(input.pinCandidateId)) {
        pinnedGroupKey = groupKey;
        break;
      }
    }
    if (pinnedGroupKey === undefined) {
      return {
        selected: null,
        shares: [],
        availability,
        availableAtMs: earliestAvailableAtMs,
        headrooms,
        reserves,
      };
    }
  }

  const hasNonReserve = [...groups.values()].some((group) => !group.reserve);
  const eligible = [...groups.entries()]
    .filter(([groupKey, group]) => !hasNonReserve || !group.reserve || groupKey === pinnedGroupKey)
    .sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0));
  const familiesPerPool = new Map<string, number>();
  for (const [, group] of eligible) {
    familiesPerPool.set(group.poolKey, (familiesPerPool.get(group.poolKey) ?? 0) + 1);
  }
  const boosted = new Set(input.boostedFamilies);
  const weighted = eligible.map(([groupKey, group]) => ({
    groupKey,
    family: group.modelFamily,
    weight:
      (Math.max(MIN_HEADROOM_WEIGHT, group.headroom) *
        (boosted.has(group.modelFamily) ? FAMILY_BOOST : 1)) /
      familiesPerPool.get(group.poolKey)!,
  }));
  const total = weighted.reduce((sum, group) => sum + group.weight, 0);

  // Each group's share adds to its credit. The winner pays one allocation,
  // so even changing quota weights use the same units across requests.
  const familyShares = new Map<ModelFamily, number>();
  const rotationWeightUpdates = new Map<string, number>();
  let chosenKey = pinnedGroupKey ?? eligible[0]![0];
  let chosenWeight = Number.NEGATIVE_INFINITY;
  for (const { groupKey, family, weight } of weighted) {
    const share = weight / total;
    familyShares.set(family, (familyShares.get(family) ?? 0) + share);
    const next = (input.rotation.weights.get(groupKey) ?? 0) + share;
    rotationWeightUpdates.set(groupKey, next);
    if (pinnedGroupKey === undefined ? next > chosenWeight : groupKey === pinnedGroupKey) {
      chosenWeight = next;
      chosenKey = groupKey;
    }
  }
  rotationWeightUpdates.set(chosenKey, chosenWeight - 1);

  const chosen = groups.get(chosenKey)!;
  const rotated = [...chosen.candidateIds].sort();
  const cursor = input.rotation.cursors.get(chosenKey) ?? 0;
  const candidateId = input.pinCandidateId ?? rotated[cursor % rotated.length]!;

  return {
    selected: {
      candidateId,
      groupKey: chosenKey,
      headroom: chosen.headroom,
      reserve: chosen.reserve,
      rotationWeightUpdates,
      cursorUpdate: {
        groupKey: chosenKey,
        cursor: input.pinCandidateId === undefined ? (cursor + 1) % 1_000_000_007 : cursor,
      },
    },
    shares: Array.from(familyShares, ([family, share]) => ({ family, share })),
    availability,
    availableAtMs: earliestAvailableAtMs,
    headrooms,
    reserves,
  };
}
