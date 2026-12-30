// oxlint-disable-next-line effecttsgo/node-builtin-import -- Effect's Crypto has no incremental digest.
import * as NodeCrypto from "node:crypto";
import {
  ModelFamily,
  MODEL_ROUTING_OBSERVATION_STALE_MS,
  ProviderDriverKind,
  hasApplicationProviders,
  resolveEphemeralModelSelection,
  resolveInitialThreadModel,
  resolveProjectProviderInstanceEnabled,
  textGeneratorForSelection,
  type ProjectId,
  type RuntimeMode,
  type ServerSettings,
  ModelRoutingAllocation,
  modelRoutingCandidateId,
  modelRoutingPoolModel,
  modelRoutingUsesProxyPool,
  type ModelRoutingPreviewCandidate,
  type ModelRoutingPreviewResult,
  type ModelRoutingTierPreview,
  type ServerProvider,
  type ModelRoutingLocalBudget,
  ModelRoutingAllocationResponse,
  ModelRoutingErrorResponse,
  ModelRoutingPolicyResult,
  ModelRoutingPoolBudgetsPayload,
  ModelRoutingConfirmResult,
  ModelRoutingActivityResult,
  type ModelRoutingSettlement,
  ModelRoutingSettleResult,
  ModelRoutingReconcileResult,
  ModelRoutingStateResult,
  MODEL_ROUTING_PATHS,
  ModelRoutingExecutionId,
  ModelRoutingRunId,
  ModelRoutingPolicyRevision,
  ProviderInstanceId,
  type ModelRoutingPolicyPutRequest,
  type ModelSelection,
  TaskComplexity,
  ModelRoutingRole,
  type ModelRoutingPolicy,
  type ModelRoutingPolicyDocument,
  type ModelRoutingAllocationRequest,
  type ThreadId,
  type RunId,
  type NodeId,
} from "@seszat/contracts";
import {
  buildDefaultModelRoutingOffer,
  buildDefaultModelRoutingPolicy,
  buildModelRoutingOffer,
  NO_CONTEXT_REQUIREMENTS,
  type ModelRoutingContextRequirements,
  type ModelRoutingOfferEntry,
} from "@seszat/shared/modelRouting";
import {
  selectCandidate,
  type CandidateBinding,
  type PoolWindow,
  type SelectableCandidate,
} from "@seszat/shared/modelRoutingSelection";
import {
  ModelRoutingConflictError,
  ModelRoutingRequestError,
  openModelRoutingStore,
  policyRevision,
  windowKind,
  type ModelRoutingStore,
  type ModelRoutingStorePreviewCandidate,
  type ModelRoutingStorePreviewResult,
} from "@seszat/shared/modelRoutingStore";
import { codexModelFamily, modelSelectionsEqual } from "@seszat/shared/model";
import { fallbackTextGenerationModelSelection } from "@seszat/shared/serverSettings";
import { exhaustedUsageWindow } from "@seszat/shared/usageLimits";
import * as Cache from "effect/Cache";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Cause from "effect/Cause";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { ServerConfig } from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { SettingsSyncConnection, isSafeSettingsSyncUrl } from "../settingsSync.ts";
import { modelForNewThread, ProviderRegistry } from "../provider/ProviderRegistry.ts";
import * as ApplicationAgents from "./ApplicationAgents.ts";

export class ModelRoutingError extends Schema.TaggedError<ModelRoutingError>()(
  "ModelRoutingError",
  {
    message: Schema.String,
    retryable: Schema.Boolean,
    exhausted: Schema.optionalKey(Schema.Boolean),
    retryAfterMs: Schema.optional(Schema.Number),
    /** When the coordinator expects an eligible target to free up; null when it cannot tell. */
    availableAt: Schema.optionalKey(Schema.NullOr(Schema.String)),
    cause: Schema.optional(Schema.Defect()),
  },
) {}

// Wrappers preserve the routing error as a cause. Waiting is not a failed
// provider start and must never spend the provider's automatic retry budget.
export function modelRoutingWait(error: unknown) {
  const seen = new Set<unknown>();
  const visit = (value: unknown): { retryAfterMs?: number } | undefined => {
    if (value === null || typeof value !== "object" || seen.has(value)) return undefined;
    seen.add(value);
    const entry = value as {
      _tag?: string;
      retryable?: boolean;
      retryAfterMs?: number;
      cause?: unknown;
      error?: unknown;
      reasons?: readonly unknown[];
    };
    if (entry._tag === "ModelRoutingError" && entry.retryable === true) return entry;
    const nested = visit(entry.cause) ?? visit(entry.error);
    if (nested) return nested;
    for (const reason of entry.reasons ?? []) {
      const wait = visit(reason);
      if (wait) return wait;
    }
    return undefined;
  };
  return visit(error);
}

export function isModelRoutingWaiting(error: unknown): boolean {
  return modelRoutingWait(error) !== undefined;
}

const applicationUnavailable =
  "No provider reserved for application agents is available. Enable one that is signed in and has an eligible model.";

interface IndependentJob {
  readonly settings: ServerSettings;
  readonly projectId: ProjectId | null;
  readonly applicationAgent?: boolean | undefined;
  readonly runtimeMode?: RuntimeMode | undefined;
  readonly pin?: ModelSelection | undefined;
  readonly ephemeral?: ReadonlySet<ProviderInstanceId> | undefined;
}

export interface ModelRoutingRequirement {
  readonly job?: IndependentJob;
  readonly complexity: TaskComplexity;
  readonly role: ModelRoutingRole;
  readonly parentSelection?: ModelSelection;
  readonly excludeFamilies?: readonly string[];
  readonly policyRevision?: ModelRoutingPolicyRevision;
  /** Models a usage limit just refused. Their reported budget can lag behind the refusal. */
  readonly limited?: readonly ModelSelection[];
  /** The selected adapter must be able to run the delegated conversation in its actual context. */
  readonly context?: ModelRoutingContextRequirements;
}

interface AllocationRow {
  readonly execution_id: string;
  readonly wire_execution_id: string;
  readonly request_json: string;
  readonly allocation_json: string | null;
  readonly release_requested: number;
  readonly ever_started: number;
  readonly settlement: ModelRoutingSettlement;
}

const wireId = (id: string) => NodeCrypto.createHash("sha256").update(id).digest("hex");
export const REMOTE_DELEGATE_PREFIX = "thread:remote-delegate:";
/** Followed by the child's thread id; its receipt is this host's record that the parent closed it. */
export const REMOTE_CLOSE_COMMAND_PREFIX = "command:remote-close:";
export const isModelRoutingError = Schema.is(ModelRoutingError);
const decodeFamilies = Schema.decodeUnknownEffect(Schema.Array(ModelFamily));
const encodeAllocation = Schema.encodeEffect(Schema.fromJsonString(ModelRoutingAllocation));
const routingError = (message: string, retryable = false) =>
  new ModelRoutingError({ message, retryable });
const exhaustedError = (message: string, retryAfterMs?: number) =>
  new ModelRoutingError({ message, retryable: true, exhausted: true, retryAfterMs });
const requestFingerprint = Schema.Struct({
  complexity: Schema.String,
  role: Schema.String,
  excludeFamilies: Schema.Array(Schema.String),
});
const encodeFingerprint = Schema.encodeEffect(Schema.fromJsonString(requestFingerprint));
const decodeFingerprint = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      complexity: TaskComplexity,
      role: ModelRoutingRole,
      excludeFamilies: Schema.Array(ModelFamily),
    }),
  ),
);
const decodeConnection = Schema.decodeUnknownEffect(Schema.fromJsonString(SettingsSyncConnection));
const allocationFromRow = Schema.decodeUnknownEffect(Schema.fromJsonString(ModelRoutingAllocation));

/** Names the child's context in an unsatisfiable result, so "none available" is not the whole story. */
const describeContext = (context: ModelRoutingContextRequirements | undefined) => {
  const needs = [
    context?.repositoryFree === true ? "repository-free conversations" : undefined,
    context?.locationContext === true ? "attached location context" : undefined,
  ].filter((need) => need !== undefined);
  return needs.length === 0 ? "" : ` supporting ${needs.join(" and ")}`;
};

/** The concrete per-candidate rejections, deduplicated, so the failure names its boundary. */
const describeSkips = (skipped: ReadonlyArray<{ readonly reason: string }>) => {
  const reasons = [...new Set(skipped.map((skip) => skip.reason))].slice(0, 3);
  return reasons.length === 0 ? "" : ` ${reasons.join(" ")}`;
};

function localBudgetForModel(
  provider: ServerProvider | undefined,
  model: string,
  now: number,
): ModelRoutingLocalBudget | undefined {
  const limits = provider?.usageLimits;
  if (!provider || !limits) return;
  // A refusal can arrive before the utilization counter reaches 100%. Use
  // the same model and account scoping as normal thread selection.
  const windows = limits.windows.map((window) =>
    window.exhausted ? { ...window, usedPercent: 100 } : window,
  );
  const exhausted = exhaustedUsageWindow(
    { ...provider, usageLimits: { ...limits, windows } },
    now,
    model,
  );
  if (exhausted) return { checkedAt: limits.checkedAt, windows: [exhausted] };
  const applicable = windows.filter(
    (window) =>
      (window.exhausted === false || window.usedPercent < 100) &&
      (!window.modelIds || window.modelIds.includes(model)) &&
      (!window.providerIds || window.providerIds.includes(model.split("/")[0]!)),
  );
  return applicable.length ? { checkedAt: limits.checkedAt, windows: applicable } : undefined;
}

/** What the proxy's pools serving this model still have left, read as one account's budget. */
function poolBudgetForModel(
  { pools }: ModelRoutingPoolBudgetsPayload,
  model: string,
  now: number,
): ModelRoutingLocalBudget | undefined {
  const readings = pools.flatMap((pool) => {
    const served = modelRoutingPoolModel(pool.models, model);
    if (served === null) return [];
    return pool.windows.filter(
      (window) =>
        window.state !== "unknown" &&
        (window.scope === "account" || window.models?.includes(served) === true),
    );
  });
  if (readings.length === 0) return;
  return {
    // One stale reading makes the whole budget unknown rather than overstated.
    checkedAt: DateTime.formatIso(
      DateTime.makeUnsafe(
        Math.min(
          ...readings.map(({ observed_at }) => (observed_at ? Date.parse(observed_at) || 0 : now)),
        ),
      ),
    ),
    windows: readings.map((window) => ({
      kind: windowKind(window.kind),
      usedPercent: window.state === "exhausted" ? 100 : 100 - (window.remaining_percent ?? 100),
      exhausted: window.state === "exhausted",
      resetsAt: window.resets_at,
      headroom: window.headroom,
      capacityShare: window.capacity_share,
    })),
  };
}

// Names an outdated Codex that would otherwise serve the application agent, so the refusal says
// what to update instead of that no model is available.
function outdatedCodex(
  { settings, projectId }: IndependentJob,
  snapshots: readonly ServerProvider[],
) {
  for (const { driver, instanceId, version } of snapshots) {
    if (
      ApplicationAgents.supportsApplications(driver) &&
      resolveProjectProviderInstanceEnabled(settings, projectId, instanceId, true)
    ) {
      const problem = ApplicationAgents.versionProblem(driver, version);
      if (problem) return problem;
    }
  }
  return undefined;
}

// Resolve a portable harness name only among eligible local accounts. An
// exhausted account must not mask a second one offering the same model.
function jobProviders(
  job: IndependentJob,
  snapshots: readonly ServerProvider[],
  now: number,
  options?: { readonly includeUnpinned?: boolean },
) {
  const { settings, projectId, pin, runtimeMode } = job;
  const allowed: ServerProvider[] = [];
  for (const snapshot of snapshots) {
    const id = snapshot.instanceId;
    if (
      job.applicationAgent &&
      (!ApplicationAgents.supportsApplications(snapshot.driver) ||
        ApplicationAgents.versionProblem(snapshot.driver, snapshot.version))
    )
      continue;
    if (pin && !options?.includeUnpinned && pin.instanceId !== id) continue;
    if (
      (snapshot.applicationOnly === true) !==
      (settings.providerInstances[id]?.applicationOnly === true)
    )
      continue;
    // A tool-free run carries no coding profile, so an instance reserved for applications serves it.
    const applicationRole = job.applicationAgent || (job.ephemeral && snapshot.applicationOnly);
    if (!resolveProjectProviderInstanceEnabled(settings, projectId, id, applicationRole)) continue;
    // The SDK fills in the host's default mode, which an application neither chooses nor shows.
    if (
      runtimeMode &&
      !job.applicationAgent &&
      snapshot.supportedRuntimeModes &&
      !snapshot.supportedRuntimeModes.includes(runtimeMode)
    )
      continue;
    if (
      job.ephemeral &&
      (!job.ephemeral.has(id) ||
        snapshot.supportsTextGeneration === false ||
        textGeneratorForSelection(settings, id) !== undefined)
    )
      continue;
    const limits = snapshot.usageLimits;
    const provider = !limits
      ? snapshot
      : {
          ...snapshot,
          usageLimits: {
            ...limits,
            windows: limits.windows
              .filter(
                (window) =>
                  window.resetsAt ||
                  now - Date.parse(limits.checkedAt) <= MODEL_ROUTING_OBSERVATION_STALE_MS,
              )
              .map((window) => (window.exhausted ? { ...window, usedPercent: 100 } : window)),
          },
        };
    allowed.push(
      job.ephemeral
        ? {
            ...provider,
            models: provider.models.filter(
              (model) => model.supportsTextGeneration !== false && model.slug !== "default",
            ),
          }
        : provider,
    );
  }
  // Text generators have no agent catalog. Offer only the exact model the owner
  // configured for ephemeral runs, never a client-provided model or endpoint.
  const { instanceId, model } = resolveEphemeralModelSelection(settings);
  const generator = textGeneratorForSelection(settings, instanceId);
  if (job.ephemeral && generator?.enabled && (!pin || pin.instanceId === instanceId)) {
    allowed.push({
      instanceId,
      driver: ProviderDriverKind.make(generator.kind),
      enabled: true,
      installed: true,
      version: null,
      status: "ready",
      auth: { status: "unknown" },
      checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
      models: [
        {
          slug: model,
          name: model,
          isCustom: true,
          capabilities: { modelFamily: ModelFamily.make("unknown") },
        },
      ],
      skills: [],
      slashCommands: [],
    });
  }
  return allowed;
}

// The owner's choice for tool-free runs, or the text model. When nobody chose and the text model
// cannot run here, such as with only Claude signed in, the first provider that can takes over.
function ephemeralSelection(settings: ServerSettings, snapshots: readonly ServerProvider[]) {
  const chosen = resolveEphemeralModelSelection(settings);
  if (settings.ephemeralModelSelection || textGeneratorForSelection(settings, chosen.instanceId))
    return chosen;
  const usable = (id: ProviderInstanceId) =>
    snapshots.find(
      ({ instanceId, status, auth, models }) =>
        instanceId === id &&
        status !== "error" &&
        auth.status !== "unauthenticated" &&
        models.length > 0,
    );
  const selection = usable(chosen.instanceId)
    ? chosen
    : (fallbackTextGenerationModelSelection(settings.providerInstances, (id) => !!usable(id)) ??
      chosen);
  // The default can be a model this account does not list.
  const models = usable(selection.instanceId)?.models ?? [];
  const family = codexModelFamily(selection.model);
  const model =
    models.find(({ slug }) => slug === selection.model) ??
    models.find(({ slug }) => codexModelFamily(slug) === family) ??
    models.find(({ isDefault }) => isDefault) ??
    models[0];
  return !model || model.slug === selection.model
    ? selection
    : { instanceId: selection.instanceId, model: model.slug };
}

const JOB_PREFIX = "independent:";

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig;
  const http = yield* HttpClient.HttpClient;
  const providers = yield* ProviderRegistry;
  const environmentId = yield* (yield* ServerEnvironmentIdentity).getEnvironmentId;
  const activityLock = yield* Semaphore.make(1);
  const connectionPath = path.join(config.stateDir, "settings-sync.json");
  const clock = yield* Clock.Clock;

  // Keep the coordinator fixed for the lifetime of the service, including when a
  // configured endpoint or its credentials become unavailable.
  const shared =
    (yield* fs.exists(connectionPath).pipe(Effect.orDie)) &&
    (yield* fs.readFileString(connectionPath).pipe(
      Effect.flatMap(decodeConnection),
      Effect.map((connection) => connection.modelRouting !== false),
      Effect.orElseSucceed(() => true),
    ));
  const local = shared
    ? null
    : yield* Effect.acquireRelease(
        Effect.promise(() =>
          openModelRoutingStore({
            dataDir: config.stateDir,
            now: () => clock.currentTimeMillisUnsafe(),
          }),
        ),
        (store) => Effect.sync(() => store.close()),
      );

  // A proxied provider cannot report the subscriptions behind its endpoint, but CLIProxyAPI
  // publishes what its account pools have left. Other endpoints lack the route and stay unknown.
  const poolBudgets = yield* Cache.make({
    capacity: 16,
    timeToLive: "1 minute",
    lookup: (endpoint: string) =>
      http
        .get(`${endpoint}/v0/usage/pools`)
        .pipe(
          Effect.flatMap(HttpClientResponse.filterStatusOk),
          Effect.flatMap(HttpClientResponse.schemaBodyJson(ModelRoutingPoolBudgetsPayload)),
          Effect.timeout("3 seconds"),
        ),
  });
  const budgetForModel = Effect.fn("ModelRoutingService.budgetForModel")(function* (
    provider: ServerProvider | undefined,
    model: string,
    now: number,
  ) {
    const reported = localBudgetForModel(provider, model, now);
    const endpoint = provider?.auth.endpoint;
    // A shared coordinator reads the proxy's pools itself.
    if (reported || local === null || !endpoint) return reported;
    return yield* Cache.get(poolBudgets, endpoint).pipe(
      Effect.map((payload) => poolBudgetForModel(payload, model, now)),
      Effect.orElseSucceed(() => undefined),
    );
  });

  // One-shot admissions never resume after a host restart.
  yield* sql`UPDATE model_routing_allocations SET release_requested = 1, settlement = 'cancelled'
    WHERE release_requested = 0 AND execution_id LIKE ${JOB_PREFIX + "%"}`.pipe(Effect.orDie);

  // A crash between admission and thread.create leaves no child to own the slot.
  // Only startup can check absence without racing an in-flight launch.
  yield* sql`UPDATE model_routing_allocations SET release_requested = 1, settlement = 'startFailed'
    WHERE release_requested = 0 AND execution_id LIKE ${REMOTE_DELEGATE_PREFIX + "%"}
      AND allocation_json IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = execution_id
      )`.pipe(Effect.orDie);

  // Earlier versions also gave up a child's model when a start failed, such as the first one after
  // its host moved to another coordinator. Its task is still open, so a follow-up can use it again.
  // `startFailed` never stands for a cancel or a close, and nothing here starts work.
  yield* sql`UPDATE model_routing_allocations AS allocation
    SET release_requested = 0, settlement = 'cancelled'
    WHERE release_requested <> 0 AND settlement = 'startFailed' AND allocation_json IS NOT NULL
      AND (EXISTS (
        SELECT 1 FROM orchestration_v2_projection_subagents AS subagent
        WHERE subagent.subagent_id = COALESCE(allocation.task_id, allocation.execution_id)
          AND json_extract(subagent.payload_json, '$.closedAt') IS NULL
          AND json_extract(subagent.payload_json, '$.childThreadId') IS NOT NULL
      ) OR (execution_id LIKE ${REMOTE_DELEGATE_PREFIX + "%"} AND EXISTS (
        SELECT 1 FROM orchestration_v2_projection_threads
        WHERE thread_id = execution_id AND deleted_at IS NULL
      ) AND NOT EXISTS (
        SELECT 1 FROM orchestration_command_receipts
        WHERE command_id = ${REMOTE_CLOSE_COMMAND_PREFIX} || execution_id
      )))`.pipe(Effect.orDie);

  const request = Effect.fn("ModelRoutingService.request")(
    function* <A, I, Body>(
      endpoint: string,
      schema: Schema.Codec<A, I>,
      body: Body,
      run: (store: ModelRoutingStore, body: Body) => unknown,
      method: "GET" | "POST" | "PUT" = "POST",
    ) {
      if (local !== null) {
        const result = yield* Effect.try({
          try: () => run(local, body),
          catch: (cause) =>
            cause instanceof ModelRoutingConflictError || cause instanceof ModelRoutingRequestError
              ? routingError(cause.message)
              : new ModelRoutingError({
                  message: "Unable to read or update local model routing state.",
                  retryable: true,
                  cause,
                }),
        });
        return yield* Schema.decodeUnknownEffect(schema)(result).pipe(
          Effect.mapError(
            (cause) =>
              new ModelRoutingError({
                message: "Invalid local model routing state.",
                retryable: false,
                cause,
              }),
          ),
        );
      }
      const connection = yield* fs
        .readFileString(connectionPath)
        .pipe(Effect.flatMap(decodeConnection));
      if (!isSafeSettingsSyncUrl(connection.url))
        return yield* routingError("The routing coordinator requires HTTPS or loopback.");
      const token = (yield* fs.readFileString(connection.tokenFile)).trim();
      if (!token) return yield* routingError("Shared Seszat credentials are unavailable.");
      const url = connection.url.replace(/\/$/, "") + endpoint;
      const base = (
        method === "GET"
          ? HttpClientRequest.get(url)
          : method === "PUT"
            ? HttpClientRequest.put(url)
            : HttpClientRequest.post(url)
      ).pipe(HttpClientRequest.bearerToken(token), HttpClientRequest.acceptJson);
      const req = body === undefined ? base : yield* HttpClientRequest.bodyJson(base, body);
      const response = yield* http.execute(req);
      if (response.status !== 200) {
        const failure = yield* HttpClientResponse.schemaBodyJson(ModelRoutingErrorResponse)(
          response,
        ).pipe(Effect.orElseSucceed(() => null));
        const message =
          failure?.code === "policy-revision-conflict"
            ? "The shared palette changed on another server. Reload it before saving."
            : failure?.code === "requirements-mismatch"
              ? "This execution already has different routing requirements. Create a new task."
              : response.status === 401
                ? "The shared service rejected this server's credentials. Reconnect it in settings."
                : failure?.code === "invalid-request" || failure?.code === "policy-missing"
                  ? failure.error
                  : `Shared model routing returned HTTP ${response.status}.`;
        return yield* routingError(message, response.status >= 500 || response.status === 429);
      }
      return yield* HttpClientResponse.schemaBodyJson(schema)(response);
    },
    Effect.timeout("10 seconds"),
    Effect.mapError((error) =>
      isModelRoutingError(error)
        ? error
        : routingError("The shared model coordinator is unavailable; allocation will retry.", true),
    ),
  );

  const getPolicy = request(
    MODEL_ROUTING_PATHS.policy,
    ModelRoutingPolicyResult,
    undefined,
    (store) => store.readPolicy(),
    "GET",
  );
  const getState = request(
    MODEL_ROUTING_PATHS.state + "?environmentId=" + encodeURIComponent(environmentId),
    ModelRoutingStateResult,
    undefined,
    (store) => store.readState(environmentId),
    "GET",
  );
  // The caller chose the account, model and options. Check that exact offer without
  // consulting a task tier or advancing the coordinator's rotation.
  const checkThreadModel = Effect.fn("ModelRoutingService.checkThreadModel")(function* (
    job: IndependentJob & {
      readonly pin: ModelSelection;
      readonly context: ModelRoutingContextRequirements;
    },
  ) {
    const now = yield* Clock.currentTimeMillis;
    const { offer, skipped } = buildDefaultModelRoutingOffer({
      providers: jobProviders(job, yield* providers.getProviders, now),
      parentSelection: job.pin,
      context: job.context,
    });
    if (offer.length === 0)
      return yield* routingError(
        skipped[0]?.reason ?? "The selected provider is unavailable for this thread.",
      );
    return job.pin;
  });
  const publishPolicy = (input: Omit<ModelRoutingPolicyPutRequest, "environmentId">) =>
    request(
      MODEL_ROUTING_PATHS.policy,
      ModelRoutingPolicyResult,
      { ...input, environmentId },
      (store, body) => store.writePolicy(body),
      "PUT",
    );
  const prepare = Effect.fn("ModelRoutingService.prepare")(function* (
    input: ModelRoutingRequirement,
    revised?: ModelRoutingPolicyDocument,
  ) {
    const document = revised ?? (yield* getPolicy).document;
    if (document === null && local === null)
      return yield* routingError("Configure the shared model routing policy first.");
    if (document && !document.policy.classes[input.complexity].enabled)
      return yield* routingError(`Routing tier ${input.complexity} is disabled.`);
    const job = input.job;
    let now = yield* Clock.currentTimeMillis;
    const dedicated = job?.applicationAgent && hasApplicationProviders(job.settings);
    const keepUnpinned = Boolean(local && job?.pin && !job.applicationAgent && !job.ephemeral);
    let snapshots = yield* providers.getProviders;
    const applicationProblem = job?.applicationAgent
      ? (outdatedCodex(job, snapshots) ?? (dedicated ? applicationUnavailable : undefined))
      : undefined;
    if (job) {
      snapshots = jobProviders(job, snapshots, now, { includeUnpinned: keepUnpinned });
      if (
        !document &&
        !job.pin &&
        !job.ephemeral &&
        resolveInitialThreadModel(job.settings, snapshots, job.projectId, now, job.applicationAgent)
          .pending
      ) {
        // Wait for the first provider check as normal thread creation does, then
        // take a fresh snapshot so the offer and its budgets are from one read.
        yield* modelForNewThread(providers, job.settings, job.projectId, job.applicationAgent);
        now = yield* Clock.currentTimeMillis;
        snapshots = jobProviders(job, yield* providers.getProviders, now, {
          includeUnpinned: keepUnpinned,
        });
      }
    } else {
      snapshots = snapshots.filter((provider) => !provider.applicationOnly);
    }
    const autoPolicy =
      !document && local && job && !job.applicationAgent && !job.ephemeral
        ? buildDefaultModelRoutingPolicy(snapshots)
        : null;
    const useAutoPolicy =
      autoPolicy !== null &&
      (!job?.pin ||
        autoPolicy.classes[input.complexity].targets.some(
          (target) =>
            snapshots.some(
              (provider) =>
                provider.instanceId === job.pin!.instanceId && provider.driver === target.harness,
            ) &&
            modelSelectionsEqual(job.pin!, {
              instanceId: job.pin!.instanceId,
              model: target.model,
              options: target.options,
            }),
        ));
    const effectivePolicy = document?.policy ?? (useAutoPolicy ? autoPolicy : null);
    let parentSelection = input.parentSelection;
    if (job && !effectivePolicy) {
      parentSelection =
        job.pin ??
        (job.ephemeral
          ? ephemeralSelection(job.settings, snapshots)
          : (resolveInitialThreadModel(
              job.settings,
              snapshots,
              job.projectId,
              now,
              job.applicationAgent,
            ).modelSelection ?? undefined));
      if (!parentSelection)
        return yield* routingError(
          applicationProblem ?? "No eligible model is available for this job.",
        );
    }
    const requirements = {
      context: job
        ? { ...(input.context ?? NO_CONTEXT_REQUIREMENTS), budgetCheckAt: now }
        : (input.context ?? NO_CONTEXT_REQUIREMENTS),
      providers: snapshots,
    };
    const candidates = effectivePolicy
      ? buildModelRoutingOffer({
          ...requirements,
          policy: effectivePolicy,
          complexity: input.complexity,
        })
      : buildDefaultModelRoutingOffer({ ...requirements, parentSelection });
    if (!effectivePolicy && candidates.offer.length > 1)
      return yield* routingError(
        "Multiple local models are available. Choose a parent model or configure a routing policy.",
      );
    const exclusions = new Set(input.excludeFamilies ?? []);
    const familyAllowed = candidates.offer.filter(
      ({ modelFamily }) =>
        exclusions.size === 0 || (modelFamily !== "unknown" && !exclusions.has(modelFamily)),
    );
    const familyEligible = familyAllowed.filter(
      ({ selection }) =>
        !input.limited?.some(
          (limited) =>
            limited.instanceId === selection.instanceId && limited.model === selection.model,
        ),
    );
    const pinnedMatch = job?.pin
      ? familyEligible.find(({ selection }) => modelSelectionsEqual(job.pin!, selection))
      : undefined;
    const eligible = job?.pin
      ? pinnedMatch
        ? keepUnpinned
          ? familyEligible
          : [pinnedMatch]
        : []
      : familyEligible;
    const pinCandidateId = keepUnpinned ? pinnedMatch?.candidateId : undefined;
    if (
      eligible.length === 0 &&
      (familyEligible.length < familyAllowed.length ||
        candidates.skipped.some((s) => s.reasonCode === "model-exhausted"))
    ) {
      return yield* exhaustedError("The eligible local models are temporarily exhausted.");
    }
    if (eligible.length === 0 && applicationProblem) return yield* routingError(applicationProblem);
    if (eligible.length === 0)
      return yield* routingError(
        (exclusions.size === 0
          ? `No executable ${input.complexity} candidate is available here${describeContext(input.context)}.`
          : `No executable ${input.complexity} candidate satisfies the family constraints${describeContext(input.context)}.`) +
          describeSkips(candidates.skipped),
      );
    let defaultPolicy: ModelRoutingPolicy | undefined;
    if (!document) {
      if (useAutoPolicy && autoPolicy) {
        defaultPolicy = autoPolicy;
      } else {
        const { harness, selection } = eligible[0]!;
        const tier = {
          enabled: true,
          targets: [{ harness, model: selection.model, options: selection.options ?? [] }],
        };
        defaultPolicy = {
          schemaVersion: 2,
          classes: { routine: tier, standard: tier, complex: tier, all_in: tier },
        };
      }
    }
    const revision =
      document?.revision ?? ModelRoutingPolicyRevision.make(policyRevision(defaultPolicy!));
    if (input.policyRevision !== undefined && input.policyRevision !== revision)
      return yield* routingError("The routing policy changed. Refresh the prepared request.");
    const offer = yield* Effect.forEach(
      eligible,
      Effect.fnUntraced(function* ({
        candidateId,
        modelFamily,
        localTargetRef,
        localBudget,
        selection,
      }) {
        if (local && !localBudget) {
          const provider = snapshots.find((entry) => entry.instanceId === localTargetRef);
          localBudget = yield* budgetForModel(provider, selection.model, now);
        }
        return { candidateId, modelFamily, localTargetRef, localBudget };
      }),
    );
    return { policyRevision: revision, defaultPolicy, offer, pinCandidateId };
  });
  const read = (executionId: string) =>
    sql<AllocationRow>`SELECT * FROM model_routing_allocations WHERE execution_id = ${executionId}`;

  const settleExecution = Effect.fn("ModelRoutingService.settleExecution")(function* (
    executionId: string,
    outcome: ModelRoutingSettlement = "cancelled",
  ) {
    const [row] = yield* read(executionId);
    yield* request(
      MODEL_ROUTING_PATHS.settlements,
      ModelRoutingSettleResult,
      {
        environmentId,
        executionId: ModelRoutingExecutionId.make(wireId(executionId)),
        outcome: row?.settlement ?? outcome,
      },
      (store, body) => store.settle(body),
    );
    yield* sql`UPDATE model_routing_allocations SET release_requested = 2 WHERE execution_id = ${executionId} AND release_requested = 1`;
  });
  const releaseExecution = Effect.fn("ModelRoutingService.releaseExecution")(function* (
    executionId: string,
    outcome: ModelRoutingSettlement = "cancelled",
  ) {
    // Cancellation may arrive before allocation has created its row.
    yield* sql`INSERT INTO model_routing_allocations
        (execution_id, wire_execution_id, request_json, release_requested, settlement)
        VALUES (${executionId}, ${wireId(executionId)}, '', 1, ${outcome})
        ON CONFLICT(execution_id) DO UPDATE SET release_requested = 1, settlement = excluded.settlement
        WHERE model_routing_allocations.release_requested = 0`;
    yield* settleExecution(executionId, outcome);
  });
  const release = Effect.fn("ModelRoutingService.release")(function* (
    allocationId: string,
    outcome: ModelRoutingSettlement = "cancelled",
  ) {
    const rows =
      yield* sql<AllocationRow>`SELECT * FROM model_routing_allocations WHERE json_extract(allocation_json, '$.allocationId') = ${allocationId}`;
    for (const row of rows) yield* releaseExecution(row.execution_id, outcome);
  });
  const normalizedFamilies = (families: readonly string[] = []) =>
    decodeFamilies(families).pipe(
      Effect.mapError(
        (cause) =>
          new ModelRoutingError({
            message:
              "Excluded model families must be normalized identifiers such as openai or anthropic.",
            retryable: false,
            cause,
          }),
      ),
    );
  // One coordinator decision. A later attempt of the same execution supersedes the earlier one.
  const decide = Effect.fn("ModelRoutingService.decide")(function* (
    input: ModelRoutingRequirement,
    wireExecutionId: string,
    attempt: number,
  ) {
    const excludedFamilies = yield* normalizedFamilies(input.excludeFamilies);
    const admit = Effect.fn("ModelRoutingService.admit")(function* (
      revised?: ModelRoutingPolicyDocument,
    ) {
      const prepared = yield* prepare(input, revised);
      const body: ModelRoutingAllocationRequest = {
        environmentId,
        executionId: ModelRoutingExecutionId.make(wireExecutionId),
        attempt,
        policyRevision: prepared.policyRevision,
        complexity: input.complexity,
        role: input.role,
        excludedFamilies,
        candidates: prepared.offer,
        ...(prepared.pinCandidateId ? { pinCandidateId: prepared.pinCandidateId } : {}),
      };
      const response = yield* request(
        MODEL_ROUTING_PATHS.allocations,
        ModelRoutingAllocationResponse,
        body,
        (store, request) => store.allocate(request, prepared.defaultPolicy),
      );
      if (response.status === "allocated") {
        const { allocation } = response;
        if (
          allocation.executionId !== body.executionId ||
          allocation.environmentId !== environmentId ||
          !prepared.offer.some(
            (candidate) =>
              candidate.candidateId === modelRoutingCandidateId(allocation) &&
              candidate.modelFamily === allocation.modelFamily &&
              candidate.localTargetRef === allocation.localTargetRef,
          )
        )
          return yield* routingError("The coordinator selected a model outside this host's offer.");
      }
      return response;
    });
    let response = yield* admit();
    if (response.status === "policyStale") response = yield* admit(response.document);
    if (response.status === "waiting")
      return yield* new ModelRoutingError({
        message: response.reason,
        retryable: true,
        exhausted: true,
        retryAfterMs: response.retryAfterMs,
        availableAt: response.availableAt,
      });
    if (response.status === "unsatisfiable") return yield* routingError(response.reason);
    if (response.status === "policyStale")
      return yield* routingError(
        "The shared policy changed while allocating; retrying with a fresh offer.",
        true,
      );
    return response.allocation;
  });
  const decisionFrom = Effect.fnUntraced(function* (allocation: ModelRoutingAllocation) {
    if (allocation.localTargetRef === null)
      return yield* routingError("The recorded allocation has no local target.");
    // The offer uses a local provider instance as its opaque handle.
    const selection: ModelSelection = {
      instanceId: ProviderInstanceId.make(allocation.localTargetRef),
      model: allocation.model,
      options: allocation.options,
    };
    return {
      allocationId: allocation.allocationId as string,
      selection,
      modelFamily: allocation.modelFamily,
      reason: allocation.humanReason,
      policyRevision: allocation.policyRevision,
    };
  });
  const allocate = Effect.fn("ModelRoutingService.allocate")(function* (
    input: ModelRoutingRequirement & { readonly executionId: string },
  ) {
    yield* normalizedFamilies(input.excludeFamilies);
    const fingerprint = yield* encodeFingerprint({
      complexity: input.complexity,
      role: input.role,
      excludeFamilies: [...new Set(input.excludeFamilies ?? [])].sort(),
    });
    yield* sql`INSERT INTO model_routing_allocations (execution_id, wire_execution_id, request_json)
      VALUES (${input.executionId}, ${wireId(input.executionId)}, ${fingerprint}) ON CONFLICT DO NOTHING`;
    const [row] = yield* read(input.executionId);
    if (row?.release_requested) return yield* routingError("This model allocation was cancelled.");
    if (row === undefined || row.request_json !== fingerprint)
      return yield* routingError("Allocation identity was reused for different requirements.");
    let allocation: ModelRoutingAllocation;
    if (row.allocation_json !== null) allocation = yield* allocationFromRow(row.allocation_json);
    else {
      allocation = yield* decide(input, row.wire_execution_id, 1);
      yield* sql`UPDATE model_routing_allocations SET allocation_json = ${yield* encodeAllocation(allocation)} WHERE execution_id = ${input.executionId}`;
    }
    const [current] = yield* read(input.executionId);
    if (current?.release_requested) {
      yield* settleExecution(input.executionId);
      return yield* routingError("This model allocation was cancelled.");
    }
    return yield* decisionFrom(allocation);
  });

  /**
   * Another model for an open delegated execution whose own reached a usage limit. It keeps the
   * tier, role and family exclusions the task was delegated with. Null when nothing is allocated.
   */
  const reallocate = Effect.fn("ModelRoutingService.reallocate")(function* (
    input: Pick<ModelRoutingRequirement, "limited" | "context" | "parentSelection"> & {
      readonly executionId: string;
    },
  ) {
    const [row] = yield* read(input.executionId);
    if (row === undefined || row.allocation_json === null || row.release_requested) return null;
    const requirements = yield* decodeFingerprint(row.request_json);
    const previous = yield* allocationFromRow(row.allocation_json);
    const allocation = yield* decide(
      { ...input, ...requirements },
      row.wire_execution_id,
      previous.attempt + 1,
    );
    yield* sql`UPDATE model_routing_allocations
      SET allocation_json = ${yield* encodeAllocation(allocation)}, ever_started = 0
      WHERE execution_id = ${input.executionId} AND release_requested = 0`;
    const [current] = yield* read(input.executionId);
    // A close that landed meanwhile settled the attempt before this one.
    if (current === undefined || current.release_requested) {
      yield* settleExecution(input.executionId);
      return null;
    }
    return yield* decisionFrom(allocation);
  });

  // Charge one admission per independent job. The scope covers the prompt or the
  // launch, never subsequent turns. Only normal routing metadata reaches the store.
  const independent = Effect.fn("ModelRoutingService.independent")(function* (
    job: IndependentJob & {
      readonly complexity: TaskComplexity;
      readonly context?: ModelRoutingContextRequirements;
      readonly limited?: readonly ModelSelection[];
    },
  ) {
    const executionId = JOB_PREFIX + NodeCrypto.randomUUID();
    yield* Effect.addFinalizer((exit) =>
      releaseExecution(
        executionId,
        Exit.isSuccess(exit)
          ? "completed"
          : Cause.hasInterruptsOnly(exit.cause)
            ? "cancelled"
            : "failed",
      ).pipe(Effect.ignore),
    );
    const decision = yield* allocate({
      executionId,
      role: "implementer",
      complexity: job.complexity,
      job,
      ...(job.context ? { context: job.context } : {}),
      ...(job.limited ? { limited: job.limited } : {}),
    });
    return { selection: decision.selection, reason: decision.reason };
  });

  const bind = (allocationId: string, taskId: NodeId, parentThreadId: ThreadId) =>
    sql`
    UPDATE model_routing_allocations SET task_id = ${taskId}, parent_thread_id = ${parentThreadId}
    WHERE json_extract(allocation_json, '$.allocationId') = ${allocationId}`.pipe(Effect.asVoid);

  const beforeStart = Effect.fn("ModelRoutingService.beforeStart")(function* (input: {
    readonly allocationId: string;
    readonly threadId: ThreadId;
    readonly runId: RunId;
  }) {
    const [row] =
      yield* sql<AllocationRow>`SELECT * FROM model_routing_allocations WHERE json_extract(allocation_json, '$.allocationId') = ${input.allocationId}`;
    if (row === undefined || row.release_requested)
      return yield* routingError("The child's model allocation is not available.");
    yield* sql`INSERT INTO model_routing_runs (run_id, execution_id, thread_id)
      VALUES (${input.runId}, ${row.execution_id}, ${input.threadId}) ON CONFLICT DO NOTHING`;
    // A coordinator keeps every allocation it made, so one it does not know was made by another: this
    // host moved between the shared and the local coordinator when it restarted. The row here still
    // owns the child, and only a release here ends it.
    if (!row.ever_started) {
      const confirmed = yield* request(
        MODEL_ROUTING_PATHS.confirmations,
        ModelRoutingConfirmResult,
        { environmentId, executionId: ModelRoutingExecutionId.make(row.wire_execution_id) },
        (store, body) => store.confirm(body),
      );
      if (!confirmed.confirmed && confirmed.reasonCode !== "unknown-allocation")
        return yield* routingError(confirmed.reason);
    }
    const started = request(
      MODEL_ROUTING_PATHS.activity,
      ModelRoutingActivityResult,
      {
        environmentId,
        executionId: ModelRoutingExecutionId.make(row.wire_execution_id),
        runId: ModelRoutingRunId.make(wireId(input.runId)),
        phase: "started" as const,
      },
      (store, body) => store.reportActivity(body),
    ).pipe(
      Effect.flatMap((result) =>
        result.allocation?.state === "settled"
          ? routingError("The child allocation has been settled; create a new delegated task.")
          : Effect.void,
      ),
    );
    yield* row.ever_started
      ? started.pipe(
          Effect.catchIf(
            (error) => error.retryable,
            () => Effect.void,
          ),
        )
      : started;
    yield* sql`UPDATE model_routing_allocations SET ever_started = 1 WHERE execution_id = ${row.execution_id}`;
  });

  const reconcileUnlocked = Effect.gen(function* () {
    // Closing a task or deleting its thread releases the collaboration. Idle open tasks, and
    // those whose start failed, retain their allocation, while only canonical non-terminal
    // runs contribute load.
    // The explicit <> 2 predicate selects the partial index of open allocations.
    yield* sql`
      UPDATE model_routing_allocations AS allocation
      SET release_requested = 1, settlement = CASE subagent.status
        WHEN 'completed' THEN 'completed' WHEN 'failed' THEN 'failed' ELSE 'cancelled' END
      FROM orchestration_v2_projection_subagents AS subagent
      WHERE allocation.release_requested <> 2 AND allocation.release_requested = 0
        AND subagent.subagent_id = COALESCE(allocation.task_id, allocation.execution_id)
        AND (json_extract(subagent.payload_json, '$.closedAt') IS NOT NULL
          OR EXISTS (SELECT 1 FROM orchestration_v2_projection_threads AS child
            WHERE child.thread_id = subagent.child_thread_id AND child.deleted_at IS NOT NULL)
          OR (json_extract(subagent.payload_json, '$.childThreadId') IS NULL AND subagent.status IN ('cancelled', 'failed')))
    `;
    yield* sql`UPDATE model_routing_allocations SET release_requested = 1, settlement = 'cancelled'
      WHERE release_requested <> 2 AND release_requested = 0 AND execution_id LIKE ${REMOTE_DELEGATE_PREFIX + "%"}
      AND execution_id IN (SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NOT NULL)`;
    const rows =
      yield* sql<AllocationRow>`SELECT * FROM model_routing_allocations WHERE release_requested <> 2`;
    for (const row of rows.filter((row) => row.release_requested === 1)) {
      yield* settleExecution(row.execution_id);
    }
    // A cancellation can settle "absent" while an allocation request is still
    // in flight. Read local ownership after observing the remote admission so
    // a late reply or process loss cannot leave that admission orphaned.
    const state = yield* getState;
    for (const allocation of state.allocations) {
      const [owner] = yield* sql<AllocationRow>`SELECT * FROM model_routing_allocations
        WHERE wire_execution_id = ${allocation.executionId}`;
      if (owner === undefined || owner.release_requested) {
        yield* request(
          MODEL_ROUTING_PATHS.settlements,
          ModelRoutingSettleResult,
          {
            environmentId,
            executionId: allocation.executionId,
            outcome: owner?.settlement ?? "reconciledAbsent",
          },
          (store, body) => store.settle(body),
        );
        if (owner)
          yield* sql`UPDATE model_routing_allocations SET release_requested = 2
          WHERE execution_id = ${owner.execution_id}`;
      }
    }
    const runs = yield* sql<{ readonly execution_id: string; readonly run_id: string }>`
      SELECT local.execution_id, local.run_id FROM model_routing_runs AS local
      JOIN orchestration_v2_projection_runs AS run ON run.run_id = local.run_id
      WHERE run.status IN ('starting', 'running', 'waiting')`;
    const runsByExecution = Map.groupBy(runs, (run) => run.execution_id);
    const executions = rows
      .filter((row) => !row.release_requested)
      .map((row) => ({
        executionId: ModelRoutingExecutionId.make(row.wire_execution_id),
        openRunIds: (runsByExecution.get(row.execution_id) ?? []).map((run) =>
          ModelRoutingRunId.make(wireId(run.run_id)),
        ),
      }));
    // Batches never claim absence: another allocation can be admitted while
    // this network request is in flight. Explicit durable release owns that.
    for (let offset = 0; offset < executions.length; offset += 512)
      yield* request(
        MODEL_ROUTING_PATHS.reconciliations,
        ModelRoutingReconcileResult,
        {
          environmentId,
          executions: executions.slice(offset, offset + 512),
          settleAbsent: false,
        },
        (store, body) => store.reconcile(body),
      );
    // The coordinator retains run history; locally only unsettled activity is
    // needed. Allocation rows remain as cancellation/idempotency fences.
    yield* sql`DELETE FROM model_routing_runs WHERE NOT EXISTS (
      SELECT 1 FROM orchestration_v2_projection_runs AS run
      WHERE run.run_id = model_routing_runs.run_id AND run.status IN ('starting', 'running', 'waiting'))`;
  });

  const preview = Effect.fn("ModelRoutingService.preview")(function* (input: {
    readonly settings: ServerSettings;
    readonly projectId: ProjectId | null;
    readonly runtimeMode?: RuntimeMode | undefined;
    readonly locationContext?: boolean | undefined;
    readonly tiers?: ReadonlyArray<TaskComplexity> | undefined;
  }): Effect.fn.Return<ModelRoutingPreviewResult, ModelRoutingError> {
    const requestedTiers: ReadonlyArray<TaskComplexity> =
      input.tiers && input.tiers.length > 0
        ? input.tiers
        : ["routine", "standard", "complex", "all_in"];
    const document = (yield* getPolicy).document;
    const remoteState = local === null ? yield* getState : null;
    const now = yield* Clock.currentTimeMillis;
    const snapshots = jobProviders(
      {
        settings: input.settings,
        projectId: input.projectId,
        runtimeMode: input.runtimeMode,
      },
      yield* providers.getProviders,
      now,
    ).filter((provider) => !provider.applicationOnly);

    const effectivePolicy = document?.policy ?? buildDefaultModelRoutingPolicy(snapshots);
    const source: "policy" | "default" = document ? "policy" : "default";
    if (!effectivePolicy) {
      return {
        source,
        policyRevision: document?.revision ?? null,
        tiers: requestedTiers.map((complexity) => ({
          complexity,
          enabled: false,
          status: "unsatisfiable" as const,
          reason: "No ready provider models are available.",
          winner: null,
          alternatives: [],
        })),
      };
    }

    const remotePools = remoteState?.pools ?? [];
    const remotePublishedPools =
      remoteState && remoteState.poolBudgetFresh
        ? new Set(remotePools.filter((pool) => pool.published).map((pool) => pool.poolId as string))
        : null;
    const remoteWindows: Array<PoolWindow> = remotePools.flatMap((pool) =>
      pool.published
        ? pool.windows.map((window) => ({
            poolId: pool.poolId,
            windowId: window.windowId,
            kind: window.kind,
            scope: window.scope,
            observedAtMs: Date.parse(window.observedAt),
            state: window.state,
            headroom: window.headroom,
            remainingPercent: window.remainingPercent,
            capacityShare: window.capacityShare,
            resetsAtMs: window.resetsAt === null ? null : Date.parse(window.resetsAt),
          }))
        : [],
    );

    const evaluateRemote = (
      complexity: TaskComplexity,
      offerEntries: ReadonlyArray<ModelRoutingOfferEntry>,
    ): ModelRoutingStorePreviewResult => {
      const classPolicy = effectivePolicy.classes[complexity];
      if (!classPolicy.enabled) {
        return {
          status: "unsatisfiable",
          reason: `Routing tier ${complexity} is disabled.`,
          selectedCandidateId: null,
          candidates: [],
        };
      }
      if (classPolicy.targets.length === 0) {
        return {
          status: "unsatisfiable",
          reason: `Routing tier ${complexity} has no targets.`,
          selectedCandidateId: null,
          candidates: [],
        };
      }
      const selectable: Array<SelectableCandidate> = [];
      const evaluations = new Map<string, ModelRoutingStorePreviewCandidate>();
      for (const entry of offerEntries) {
        const bindings: Array<CandidateBinding> = [];
        if (modelRoutingUsesProxyPool(entry.harness)) {
          for (const pool of remotePools) {
            if (!pool.published) continue;
            const matched = modelRoutingPoolModel(pool.models, entry.selection.model);
            if (!matched) continue;
            const windowIds = pool.windows
              .filter((window) => window.scope === "model" && window.models.includes(matched))
              .map((window) => window.windowId as string);
            bindings.push({ poolId: pool.poolId, windowIds });
          }
        }
        if (
          remotePublishedPools !== null &&
          bindings.length === 0 &&
          modelRoutingUsesProxyPool(entry.harness)
        ) {
          evaluations.set(entry.candidateId, {
            candidateId: entry.candidateId,
            available: false,
            reserve: false,
            headroom: null,
            availableAt: null,
            reasonCode: "pool-missing",
          });
          continue;
        }
        selectable.push({
          candidateId: entry.candidateId,
          modelFamily: entry.modelFamily,
          bindings,
          localBudget: bindings.length === 0 ? entry.localBudget : undefined,
        });
      }
      if (selectable.length === 0) {
        return {
          status: "unsatisfiable",
          reason: `No executable ${complexity} candidate is available here.`,
          selectedCandidateId: null,
          candidates: [...evaluations.values()],
        };
      }
      const outcome = selectCandidate({
        candidates: selectable,
        windows: remoteWindows,
        publishedPools: remotePublishedPools,
        rotation: { weights: new Map(), cursors: new Map() },
        boostedFamilies: effectivePolicy.boostedFamilies ?? [],
        nowMs: now,
      });
      for (const candidate of selectable) {
        const availability = outcome.availability.get(candidate.candidateId);
        const available = availability?.available ?? false;
        const selected = outcome.selected?.candidateId === candidate.candidateId;
        evaluations.set(candidate.candidateId, {
          candidateId: candidate.candidateId,
          available,
          reserve: outcome.reserves.get(candidate.candidateId) ?? false,
          headroom: available ? (outcome.headrooms.get(candidate.candidateId) ?? null) : null,
          availableAt:
            availability?.availableAtMs == null
              ? null
              : DateTime.formatIso(DateTime.makeUnsafe(availability.availableAtMs)),
          reasonCode: selected
            ? "selected"
            : available
              ? "eligible"
              : availability?.reason === "pool-missing"
                ? "pool-missing"
                : "exhausted",
        });
      }
      const ordered = offerEntries
        .map((entry) => evaluations.get(entry.candidateId))
        .filter((entry): entry is ModelRoutingStorePreviewCandidate => entry !== undefined);
      if (outcome.selected === null) {
        return {
          status: "waiting",
          reason: `Every eligible ${complexity} target is temporarily exhausted.`,
          selectedCandidateId: null,
          candidates: ordered,
        };
      }
      const selectedEntry = offerEntries.find(
        (entry) => entry.candidateId === outcome.selected!.candidateId,
      )!;
      const reason = outcome.selected.reserve
        ? `Reserve (${selectedEntry.modelFamily}): session window nearly spent.`
        : effectivePolicy.boostedFamilies?.includes(selectedEntry.modelFamily)
          ? `Selected ${selectedEntry.selection.model} (headroom ${outcome.selected.headroom.toFixed(2)}, boosted).`
          : `Selected ${selectedEntry.selection.model} (headroom ${outcome.selected.headroom.toFixed(2)}).`;
      return {
        status: "ready",
        reason,
        selectedCandidateId: outcome.selected.candidateId,
        candidates: ordered,
      };
    };

    const rankAlternative = (
      left: ModelRoutingPreviewCandidate,
      right: ModelRoutingPreviewCandidate,
    ): number => {
      if (left.available !== right.available) return left.available ? -1 : 1;
      if (left.reserve !== right.reserve) return left.reserve ? 1 : -1;
      const lh = left.headroom ?? Number.NEGATIVE_INFINITY;
      const rh = right.headroom ?? Number.NEGATIVE_INFINITY;
      if (Math.abs(lh - rh) > 1e-9) return rh - lh;
      return 0;
    };

    const tiers: Array<ModelRoutingTierPreview> = [];
    for (const complexity of requestedTiers) {
      const classPolicy = effectivePolicy.classes[complexity];
      if (!classPolicy.enabled) {
        tiers.push({
          complexity,
          enabled: false,
          status: "unsatisfiable",
          reason: `Routing tier ${complexity} is disabled.`,
          winner: null,
          alternatives: [],
        });
        continue;
      }
      const { offer } = buildModelRoutingOffer({
        policy: effectivePolicy,
        complexity,
        providers: snapshots,
        context: {
          repositoryFree: input.projectId === null,
          locationContext: input.locationContext === true,
        },
      });
      const enriched = yield* Effect.forEach(
        offer,
        Effect.fnUntraced(function* (entry) {
          if ((local !== null || !modelRoutingUsesProxyPool(entry.harness)) && !entry.localBudget) {
            const provider = snapshots.find((p) => p.instanceId === entry.localTargetRef);
            return {
              ...entry,
              localBudget: yield* budgetForModel(provider, entry.selection.model, now),
            };
          }
          return entry;
        }),
      );
      const offerById = new Map(enriched.map((entry) => [entry.candidateId as string, entry]));
      const evaluation =
        local !== null
          ? local.preview(
              {
                complexity,
                candidates: enriched.map(
                  ({ candidateId, modelFamily, localTargetRef, localBudget }) => ({
                    candidateId,
                    modelFamily,
                    localTargetRef,
                    localBudget,
                  }),
                ),
              },
              document ? undefined : effectivePolicy,
            )
          : evaluateRemote(complexity, enriched);

      const previewCandidates: Array<ModelRoutingPreviewCandidate> = [];
      for (const item of evaluation.candidates) {
        const entry = offerById.get(item.candidateId);
        if (!entry) continue;
        previewCandidates.push({
          candidateId: entry.candidateId,
          instanceId: entry.selection.instanceId,
          harness: entry.harness,
          model: entry.selection.model,
          modelFamily: entry.modelFamily,
          options: entry.selection.options ?? [],
          available: item.available,
          reserve: item.reserve,
          headroom: item.headroom,
          availableAt: item.availableAt,
          reasonCode: item.reasonCode,
        });
      }

      const winner =
        evaluation.selectedCandidateId === null
          ? null
          : (previewCandidates.find(
              (candidate) => candidate.candidateId === evaluation.selectedCandidateId,
            ) ?? null);
      const bestByFamily = new Map<string, ModelRoutingPreviewCandidate>();
      if (winner) bestByFamily.set(winner.modelFamily, winner);
      for (const candidate of previewCandidates) {
        if (winner && candidate.modelFamily === winner.modelFamily) continue;
        const current = bestByFamily.get(candidate.modelFamily);
        if (!current || rankAlternative(candidate, current) < 0) {
          bestByFamily.set(candidate.modelFamily, candidate);
        }
      }
      const alternatives = winner
        ? [
            winner,
            ...[...bestByFamily.values()]
              .filter((candidate) => candidate.modelFamily !== winner.modelFamily)
              .sort(rankAlternative),
          ]
        : [...bestByFamily.values()].sort(rankAlternative);

      tiers.push({
        complexity,
        enabled: true,
        status: evaluation.status,
        reason: evaluation.reason,
        winner,
        alternatives,
      });
    }

    return {
      source,
      policyRevision: document?.revision ?? null,
      tiers,
    };
  });

  const normalize = (error: unknown) =>
    isModelRoutingError(error)
      ? error
      : routingError("Unable to persist or decode model routing state.", true);
  return {
    getPolicy,
    publishPolicy,
    getState,
    preview: (input: Parameters<typeof preview>[0]) =>
      preview(input).pipe(Effect.mapError(normalize)),
    checkThreadModel,
    independent: (input: Parameters<typeof independent>[0]) =>
      independent(input).pipe(Effect.mapError(normalize)),
    prepare: (input: ModelRoutingRequirement) =>
      prepare(input).pipe(
        Effect.map(({ policyRevision }) => ({ policyRevision })),
        Effect.mapError(normalize),
      ),
    allocate: (input: ModelRoutingRequirement & { readonly executionId: string }) =>
      allocate(input).pipe(Effect.mapError(normalize)),
    reallocate: (input: Parameters<typeof reallocate>[0]) =>
      reallocate(input).pipe(Effect.mapError(normalize)),
    remoteAllocation: (threadId: ThreadId) =>
      read(threadId).pipe(
        Effect.flatMap(([row]) =>
          row?.allocation_json == null || row.release_requested
            ? Effect.succeed(null)
            : allocationFromRow(row.allocation_json),
        ),
        Effect.mapError(normalize),
      ),
    release: (id: string, outcome?: ModelRoutingSettlement) =>
      release(id, outcome).pipe(Effect.mapError(normalize)),
    releaseExecution: (id: string, outcome?: ModelRoutingSettlement) =>
      releaseExecution(id, outcome).pipe(Effect.mapError(normalize)),
    bind: (...args: Parameters<typeof bind>) => bind(...args).pipe(Effect.mapError(normalize)),
    beforeStart: (input: Parameters<typeof beforeStart>[0]) =>
      activityLock.withPermits(1)(beforeStart(input)).pipe(Effect.mapError(normalize)),
    reconcileRun: (runId: RunId) =>
      sql`SELECT 1 FROM model_routing_runs WHERE run_id = ${runId}`.pipe(
        Effect.flatMap((rows) =>
          rows.length === 0 ? Effect.void : activityLock.withPermits(1)(reconcileUnlocked),
        ),
        Effect.mapError(normalize),
      ),
    reconcile: activityLock.withPermits(1)(reconcileUnlocked).pipe(Effect.mapError(normalize)),
  };
});

export class ModelRoutingService extends Context.Service<
  ModelRoutingService,
  Effect.Success<typeof make>
>()("@seszat/server/orchestration-v2/ModelRoutingService") {}
export const layer = Layer.effect(ModelRoutingService, make);
