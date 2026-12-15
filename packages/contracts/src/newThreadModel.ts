import type { ProjectId } from "./baseSchemas.ts";
import type { ModelSelection } from "./modelSelection.ts";
import { isProviderAvailable, type ServerProvider } from "./server.ts";
import {
  providerMatchesRole,
  resolveProjectProviderInstanceEnabled,
  type ServerSettings,
} from "./settings.ts";

export function exhaustedUsageWindow(
  provider: ServerProvider | undefined,
  now: number,
  model?: string,
) {
  const windows = provider?.usageLimits?.windows ?? [];
  const exhausted = windows.filter(
    (window) =>
      (window.usedPercent ?? 0) >= 100 &&
      (model === undefined || window.modelIds === undefined || window.modelIds.includes(model)) &&
      (model === undefined ||
        window.providerIds === undefined ||
        window.providerIds.includes(model.split("/")[0] ?? "")) &&
      (!window.resetsAt ||
        !Number.isFinite(Date.parse(window.resetsAt)) ||
        Date.parse(window.resetsAt) > now),
  );
  if (model === undefined) return exhausted[0];
  switch (provider?.driver) {
    case "cursor": {
      const api = exhausted.find((window) => window.id === "apiPercentUsed");
      const auto = exhausted.find((window) => window.id === "autoPercentUsed");
      return /^(auto|default|grok|composer)/.test(model) ? auto && api : api;
    }
    case "antigravity": {
      // `agy usage` meters Gemini and Claude/GPT ("3p-") models in separate buckets.
      // A saved default is an alias of the model the instance advertises as its default.
      const slug = provider.models.find((entry) => entry.aliases?.includes(model))?.slug ?? model;
      const family = slug.match(/^(gemini|claude|gpt)-/)?.[1];
      return exhausted.find((window) => {
        const pool = window.id.match(/^(gemini|3p)-/)?.[1];
        return (
          pool === undefined ||
          family === undefined ||
          (pool === "gemini") === (family === "gemini")
        );
      });
    }
    case "codex": {
      // Seat-based plans spend credits only past their plan windows, so the credit cap blocks only plans without them.
      const hasPlanWindows = windows.some(
        (window) => window.id === "primary" || window.id === "secondary",
      );
      return exhausted.find((window) => window.id !== "individual" || !hasPlanWindows);
    }
    case "opencode":
      return exhausted.find(
        (window) => !window.id.startsWith("go_") || model.startsWith("opencode-go/"),
      );
    default:
      return exhausted[0];
  }
}

export function resolveNewThreadModelSelection(input: {
  readonly defaultSelection: ModelSelection | null;
  readonly explicitSelection?: ModelSelection | null;
  readonly fallbackSelection: ModelSelection | null;
  readonly providers: readonly ServerProvider[];
  readonly now: number;
  readonly settings?: ServerSettings;
  readonly projectId?: ProjectId | null;
  readonly applicationAgent?: boolean;
}) {
  const selection = input.explicitSelection ?? input.defaultSelection;
  const unchanged = { selection, fallback: null };
  if (input.explicitSelection || !selection || !input.fallbackSelection) return unchanged;
  const provider = input.providers.find((entry) => entry.instanceId === selection.instanceId);
  const window = exhaustedUsageWindow(provider, input.now, selection.model);
  const fallback = input.providers.find(
    (entry) => entry.instanceId === input.fallbackSelection?.instanceId,
  );
  if (
    !provider ||
    !window ||
    !fallback?.enabled ||
    !fallback.installed ||
    fallback.auth.status === "unauthenticated" ||
    !isProviderAvailable(fallback) ||
    exhaustedUsageWindow(fallback, input.now, input.fallbackSelection.model) ||
    (input.settings &&
      !resolveProjectProviderInstanceEnabled(
        input.settings,
        input.projectId ?? null,
        fallback.instanceId,
        input.applicationAgent,
      ))
  )
    return unchanged;
  return {
    selection: input.fallbackSelection,
    fallback: { provider, resetsAt: window.resetsAt ?? null },
  };
}

function defaultThreadModel(
  settings: ServerSettings,
  providers: readonly ServerProvider[],
  projectId: ProjectId | null,
  now: number,
  applicationAgent: boolean,
): ModelSelection | null {
  if (
    settings.defaultModelSelection &&
    providerMatchesRole(settings, settings.defaultModelSelection.instanceId, applicationAgent)
  ) {
    return resolveNewThreadModelSelection({
      defaultSelection: settings.defaultModelSelection,
      fallbackSelection: settings.fallbackModelSelection,
      settings,
      providers,
      projectId,
      applicationAgent,
      now,
    }).selection;
  }
  for (const provider of providers) {
    if (
      !provider.enabled ||
      !provider.installed ||
      provider.status !== "ready" ||
      provider.auth.status === "unauthenticated" ||
      !isProviderAvailable(provider) ||
      (projectId === null && provider.supportsRepositoryFree === false) ||
      !resolveProjectProviderInstanceEnabled(
        settings,
        projectId,
        provider.instanceId,
        applicationAgent,
      )
    )
      continue;
    const available = provider.models.filter(
      (model) => !exhaustedUsageWindow(provider, now, model.slug),
    );
    const model =
      available.find((entry) => entry.isDefault && !entry.isCustom) ??
      available.find((entry) => !entry.isCustom) ??
      available[0];
    if (model) return { instanceId: provider.instanceId, model: model.slug };
  }
  return null;
}

export function resolveInitialThreadModel(
  settings: ServerSettings,
  providers: readonly ServerProvider[],
  projectId: ProjectId | null,
  now: number,
  applicationAgent = false,
) {
  const modelSelection = defaultThreadModel(settings, providers, projectId, now, applicationAgent);
  const pending =
    modelSelection === null &&
    providers.some(
      (provider) =>
        providerMatchesRole(settings, provider.instanceId, applicationAgent) &&
        provider.enabled &&
        !provider.installed &&
        provider.status === "warning" &&
        provider.auth.status === "unknown",
    );
  return { modelSelection, pending };
}
