import {
  exhaustedUsageWindow,
  isProviderAvailable,
  ModelFamily,
  type ModelRoutingCandidateId,
  type ModelRoutingLocalBudget,
  type ModelRoutingOfferCandidate,
  type ModelRoutingPolicy,
  type ModelRoutingTarget,
  type ModelSelection,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type ServerProvider,
  type TaskComplexity,
  modelRoutingCandidateId,
} from "@seszat/contracts";

import { validateModelSelectionOptions } from "./model.ts";

/** Resolve portable candidates locally; unavailable providers stay unavailable rather than being substituted. */

export type ModelRoutingOfferSkipReason =
  | "provider-missing"
  | "provider-unavailable"
  | "repository-free-unsupported"
  | "location-context-unsupported"
  | "model-exhausted"
  | "model-missing"
  | "model-family-missing"
  | "invalid-options";

/**
 * What the conversation this offer is for will actually hand its adapter once
 * it starts. An adapter that cannot accept it is not offered at all, because
 * the alternative is a child that exists, holds an allocation and can never
 * run.
 */
export interface ModelRoutingContextRequirements {
  /** The conversation has no project, so its adapter must run without a repository. */
  readonly repositoryFree: boolean;
  /** The conversation carries attached location context its adapter must accept. */
  readonly locationContext: boolean;
  /** Independent jobs must also respect the host account's current limits. */
  readonly budgetCheckAt?: number;
}

export const NO_CONTEXT_REQUIREMENTS: ModelRoutingContextRequirements = {
  repositoryFree: false,
  locationContext: false,
};

export interface ModelRoutingSkippedOffer {
  readonly candidateId: ModelRoutingCandidateId;
  readonly reasonCode: ModelRoutingOfferSkipReason;
  readonly reason: string;
}

export interface ModelRoutingOfferEntry extends ModelRoutingOfferCandidate {
  readonly harness: ProviderDriverKind;
  readonly localTargetRef: ProviderInstanceId;
  /** What this environment will actually run once the coordinator picks this candidate. */
  readonly selection: ModelSelection;
}

export interface ModelRoutingOfferResult {
  readonly offer: ReadonlyArray<ModelRoutingOfferEntry>;
  readonly skipped: ReadonlyArray<ModelRoutingSkippedOffer>;
}

export interface ModelRoutingOfferInput {
  readonly policy: ModelRoutingPolicy;
  readonly complexity: TaskComplexity;
  readonly providers: ReadonlyArray<ServerProvider>;
  /**
   * The context shape of the conversation the winner will run. Stated by the
   * caller because only it knows that conversation's project and attached
   * locations. Omitted when the offer is not for one — asking which candidates
   * this environment can execute at all imposes neither requirement.
   */
  readonly context?: ModelRoutingContextRequirements;
}

function candidateSkip(
  candidateId: ModelRoutingCandidateId,
  reasonCode: ModelRoutingOfferSkipReason,
  reason: string,
): ModelRoutingSkippedOffer {
  return { candidateId, reasonCode, reason };
}

function antigravityBudget(
  provider: ServerProvider,
  model: string,
): ModelRoutingLocalBudget | undefined {
  const limits = provider.usageLimits;
  if (provider.driver !== "antigravity" || !model.startsWith("gemini-") || !limits) return;
  const windows = [
    { id: "gemini-5h", kind: "session" },
    { id: "gemini-weekly", kind: "weekly" },
  ] as const;
  const reported = windows.flatMap(({ id, kind }) => {
    const window = limits.windows.find((entry) => entry.id === id);
    if (!window) return [];
    const { usedPercent, exhausted, resetsAt, windowDurationMins } = window;
    return [{ kind, usedPercent, exhausted, resetsAt, windowDurationMins }];
  });
  return reported.length > 0 ? { checkedAt: limits.checkedAt, windows: reported } : undefined;
}

function resolveTarget(
  target: ModelRoutingTarget,
  providers: ReadonlyArray<ServerProvider>,
  context: ModelRoutingContextRequirements,
  allowUnknownFamily = false,
): ModelRoutingOfferEntry | ModelRoutingSkippedOffer {
  const candidateId = modelRoutingCandidateId(target);
  const label = `${target.harness}/${target.model}`;
  // Hermes has no Array#toSorted, and this module ships to mobile; filter already returns a fresh array.
  const matching = providers
    .filter((provider) => provider.driver === target.harness)
    .sort((left, right) => (left.instanceId < right.instanceId ? -1 : 1));
  if (matching.length === 0) {
    return candidateSkip(
      candidateId,
      "provider-missing",
      `${label} has no configured provider instance here.`,
    );
  }

  let exhausted: ModelRoutingSkippedOffer | undefined;
  let lastSkip: ModelRoutingSkippedOffer | undefined;
  for (const provider of matching) {
    const name = provider.displayName ?? provider.instanceId;
    if (
      !provider.enabled ||
      !provider.installed ||
      provider.auth.status === "unauthenticated" ||
      !isProviderAvailable(provider) ||
      provider.status === "disabled" ||
      provider.status === "error"
    ) {
      lastSkip = candidateSkip(
        candidateId,
        "provider-unavailable",
        `${name} is currently unavailable.`,
      );
      continue;
    }
    if (context.repositoryFree && provider.supportsRepositoryFree !== true) {
      lastSkip = candidateSkip(
        candidateId,
        "repository-free-unsupported",
        `${name} does not support repository-free conversations.`,
      );
      continue;
    }
    if (context.locationContext && provider.supportsMultipleLocations !== true) {
      lastSkip = candidateSkip(
        candidateId,
        "location-context-unsupported",
        `${name} does not support attached location context.`,
      );
      continue;
    }
    const model =
      provider.models.find((entry) => entry.slug === target.model) ??
      provider.models.find((entry) => entry.aliases?.includes(target.model));
    if (model === undefined) {
      lastSkip = candidateSkip(
        candidateId,
        "model-missing",
        `${label} is not in ${name}'s current model catalog.`,
      );
      continue;
    }
    const capabilities = model.capabilities;
    if (!allowUnknownFamily && capabilities?.modelFamily === undefined) {
      lastSkip = candidateSkip(
        candidateId,
        "model-family-missing",
        `${label} does not expose a normalized model family here.`,
      );
      continue;
    }
    const options = validateModelSelectionOptions(capabilities ?? {}, target.options);
    if (!options.valid) {
      lastSkip = candidateSkip(candidateId, "invalid-options", `${label}: ${options.reason}`);
      continue;
    }
    if (
      context.budgetCheckAt !== undefined &&
      (exhaustedUsageWindow(provider, context.budgetCheckAt, model.slug) ||
        (target.model !== model.slug &&
          exhaustedUsageWindow(provider, context.budgetCheckAt, target.model)))
    ) {
      exhausted ??= candidateSkip(
        candidateId,
        "model-exhausted",
        `${label} is exhausted on ${name}.`,
      );
      continue;
    }
    return {
      candidateId,
      harness: target.harness,
      modelFamily: capabilities?.modelFamily ?? ModelFamily.make("unknown"),
      localTargetRef: provider.instanceId,
      localBudget: antigravityBudget(provider, target.model),
      selection: {
        instanceId: provider.instanceId,
        model: target.model,
        options: target.options,
      },
    };
  }

  return (
    exhausted ??
    lastSkip ??
    candidateSkip(
      candidateId,
      "provider-unavailable",
      `${label} has no usable provider instance here.`,
    )
  );
}

export function buildModelRoutingOffer(input: ModelRoutingOfferInput): ModelRoutingOfferResult {
  const offer: Array<ModelRoutingOfferEntry> = [];
  const skipped: Array<ModelRoutingSkippedOffer> = [];
  for (const target of input.policy.classes[input.complexity].targets) {
    const resolved = resolveTarget(
      target,
      input.providers,
      input.context ?? NO_CONTEXT_REQUIREMENTS,
    );
    if ("selection" in resolved) offer.push(resolved);
    else skipped.push(resolved);
  }
  return { offer, skipped };
}

/** Pin the parent account. Without a parent, stop as soon as the choice is ambiguous. */
export function buildDefaultModelRoutingOffer(
  input: Omit<ModelRoutingOfferInput, "policy" | "complexity"> & {
    readonly parentSelection?: ModelSelection | undefined;
  },
): ModelRoutingOfferResult {
  const offer: ModelRoutingOfferEntry[] = [];
  const skipped: ModelRoutingSkippedOffer[] = [];
  const parent = input.parentSelection;
  for (const provider of input.providers) {
    if (parent && provider.instanceId !== parent.instanceId) continue;
    const models = parent ? [parent.model] : provider.models.map((model) => model.slug);
    for (const model of models) {
      const resolved = resolveTarget(
        { harness: provider.driver, model, options: parent?.options ?? [] },
        [provider],
        input.context ?? NO_CONTEXT_REQUIREMENTS,
        true,
      );
      if ("selection" in resolved) {
        offer.push(resolved);
        if (offer.length > 1) return { offer, skipped };
      } else skipped.push(resolved);
    }
  }
  return { offer, skipped };
}
