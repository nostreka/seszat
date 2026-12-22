// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-date, effecttsgo/extends-native-error -- The synchronous store uses Node SQLite, native errors and injectable wall-clock time outside the Effect runtime.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import {
  MODEL_ROUTING_DEFAULT_RETRY_AFTER_MS,
  MODEL_ROUTING_OBSERVATION_STALE_MS,
  MODEL_ROUTING_START_LEASE_MS,
  type ModelRoutingActivityRequest,
  type ModelRoutingAllocationRequest,
  type ModelRoutingCandidateReasonCode,
  type ModelRoutingConfirmRequest,
  modelRoutingCandidateId,
  modelRoutingPoolModel,
  type ModelRoutingPoolBudgetsPayload,
  type ModelRoutingWindowKind,
  type ModelRoutingOfferCandidate,
  type ModelRoutingPolicy,
  type ModelRoutingPolicyPutRequest,
  type ModelRoutingReconcileExecution,
  type ModelRoutingReconcileRequest,
  type ModelRoutingSettleRequest,
  type ModelRoutingTarget,
  type TaskComplexity,
} from "@seszat/contracts";

import {
  poolHeadroom,
  selectCandidate,
  windowBlock,
  type SelectableCandidate,
  type PoolWindow,
} from "./modelRoutingSelection.ts";

const MODEL_ROUTING_DB_NAME = "model-routing.sqlite";

const MAX_RETRY_AFTER_MS = 15 * 60 * 1000;
const MIN_RETRY_AFTER_MS = 1_000;

/** Raised for answers the caller must distinguish, never for ordinary outcomes. */
export class ModelRoutingConflictError extends Error {
  readonly code: "requirements-mismatch" | "policy-revision-conflict";

  constructor(code: ModelRoutingConflictError["code"], message: string) {
    super(message);
    this.name = "ModelRoutingConflictError";
    this.code = code;
  }
}

export class ModelRoutingRequestError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ModelRoutingRequestError";
  }
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS policy (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  revision TEXT NOT NULL,
  document TEXT NOT NULL,
  updated_at_ms INTEGER NOT NULL,
  updated_by TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS allocation (
  allocation_id TEXT PRIMARY KEY,
  environment_id TEXT NOT NULL,
  execution_id TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  requirements_hash TEXT NOT NULL,
  policy_revision TEXT NOT NULL,
  complexity TEXT NOT NULL,
  role TEXT NOT NULL,
  excluded_families TEXT NOT NULL,
  candidate_id TEXT NOT NULL,
  local_target_ref TEXT,
  harness TEXT NOT NULL,
  model TEXT NOT NULL,
  model_family TEXT NOT NULL,
  options TEXT NOT NULL,
  created_at_ms INTEGER NOT NULL,
  lease_expires_at_ms INTEGER NOT NULL,
  started_at_ms INTEGER,
  settled_at_ms INTEGER,
  settlement TEXT,
  settlement_detail TEXT,
  replaces_allocation_id TEXT,
  human_reason TEXT NOT NULL,
  UNIQUE (environment_id, execution_id, attempt)
) STRICT;

CREATE INDEX IF NOT EXISTS allocation_by_execution
  ON allocation (environment_id, execution_id, attempt DESC);
CREATE INDEX IF NOT EXISTS allocation_open ON allocation (settled_at_ms);

CREATE TABLE IF NOT EXISTS allocation_pool (
  allocation_id TEXT NOT NULL REFERENCES allocation (allocation_id) ON DELETE CASCADE,
  pool_id TEXT NOT NULL,
  PRIMARY KEY (allocation_id, pool_id)
) STRICT;

CREATE INDEX IF NOT EXISTS allocation_pool_by_pool ON allocation_pool (pool_id);

CREATE TABLE IF NOT EXISTS run (
  allocation_id TEXT NOT NULL REFERENCES allocation (allocation_id) ON DELETE CASCADE,
  run_id TEXT NOT NULL,
  started_at_ms INTEGER NOT NULL,
  heartbeat_at_ms INTEGER NOT NULL,
  ended_at_ms INTEGER,
  PRIMARY KEY (allocation_id, run_id)
) STRICT;

CREATE INDEX IF NOT EXISTS run_open ON run (allocation_id, ended_at_ms);

DROP TABLE IF EXISTS observation;
DROP TABLE IF EXISTS pool_window;
DROP TABLE IF EXISTS pool_read;

CREATE TABLE IF NOT EXISTS budget_window (
  pool_id TEXT NOT NULL,
  window_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  scope TEXT NOT NULL,
  model TEXT,
  models TEXT NOT NULL,
  observed_at_ms INTEGER NOT NULL,
  state TEXT NOT NULL,
  headroom REAL,
  remaining_percent REAL,
  capacity_share REAL NOT NULL,
  resets_at_ms INTEGER,
  members INTEGER NOT NULL,
  PRIMARY KEY (pool_id, window_id)
) STRICT;

CREATE TABLE IF NOT EXISTS budget_read (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  read_at_ms INTEGER NOT NULL,
  pools TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS rotation (
  group_key TEXT PRIMARY KEY,
  current_weight REAL NOT NULL DEFAULT 0,
  cursor INTEGER NOT NULL DEFAULT 0
) STRICT;
`;

interface AllocationRow {
  readonly allocation_id: string;
  readonly environment_id: string;
  readonly execution_id: string;
  readonly attempt: number;
  readonly requirements_hash: string;
  readonly policy_revision: string;
  readonly complexity: string;
  readonly role: string;
  readonly excluded_families: string;
  readonly candidate_id: string;
  readonly local_target_ref: string | null;
  readonly harness: string;
  readonly model: string;
  readonly model_family: string;
  readonly options: string;
  readonly created_at_ms: number;
  readonly lease_expires_at_ms: number;
  readonly started_at_ms: number | null;
  readonly settled_at_ms: number | null;
  readonly settlement: string | null;
  readonly replaces_allocation_id: string | null;
  readonly human_reason: string;
}

interface PoolWindowRow {
  readonly pool_id: string;
  readonly window_id: string;
  readonly kind: string;
  readonly scope: string;
  readonly model: string | null;
  readonly models: string;
  readonly observed_at_ms: number;
  readonly state: string;
  readonly headroom: number | null;
  readonly remaining_percent: number | null;
  readonly capacity_share: number;
  readonly resets_at_ms: number | null;
  readonly members: number;
}

const WINDOW_KINDS = new Set<string>(["session", "weekly", "monthly", "other"]);

/** A kind the proxy publishes that this build does not know ranks as `other`, never as a long window. */
export function windowKind(value: string): ModelRoutingWindowKind {
  return WINDOW_KINDS.has(value) ? (value as ModelRoutingWindowKind) : "other";
}

function iso(value: number): string {
  return new Date(value).toISOString();
}

function parseTimestamp(value: string, field: string): number {
  const parsed = Date.parse(value);
  if (!Number.isFinite(parsed)) {
    throw new ModelRoutingRequestError(`${field} is not a valid ISO timestamp.`);
  }
  return parsed;
}

function optionalTimestamp(value: string | undefined, field: string): number | null {
  return value === undefined ? null : parseTimestamp(value, field);
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value) ?? "null";
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const record = value as Record<string, unknown>;
  return `{${Object.keys(record)
    .sort()
    .filter((key) => record[key] !== undefined)
    .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`)
    .join(",")}}`;
}

function sha256(value: string): string {
  return NodeCrypto.createHash("sha256").update(value).digest("hex");
}

/**
 * Publishing an identical policy is a no-op: the revision is the content hash,
 * so a re-publish neither invalidates in-flight offers nor rewrites history.
 */
export function policyRevision(policy: ModelRoutingPolicy): string {
  return sha256(canonicalJson(policy)).slice(0, 32);
}

function validatePolicy(policy: ModelRoutingPolicy): void {
  for (const [className, classPolicy] of Object.entries(policy.classes)) {
    const seen = new Set<string>();
    for (const target of classPolicy.targets) {
      const candidateId = modelRoutingCandidateId(target);
      if (seen.has(candidateId)) {
        throw new ModelRoutingRequestError(
          `Routing class ${className} repeats target ${candidateId}.`,
        );
      }
      seen.add(candidateId);
    }
  }
}

function targetLabel(target: ModelRoutingTarget): string {
  const options = target.options.map((option) => `${option.id}=${String(option.value)}`);
  return options.length === 0 ? target.model : `${target.model} (${options.join(", ")})`;
}

function requirementsHash(input: {
  readonly complexity: string;
  readonly role: string;
  readonly excludedFamilies: ReadonlyArray<string>;
  readonly pinCandidateId?: string | undefined;
}): string {
  // Deduplicated and ordered, so a caller repeating a family in its retry is a
  // replay rather than a different requirement.
  const fields: ReadonlyArray<unknown> =
    input.pinCandidateId === undefined
      ? [input.complexity, input.role, [...new Set(input.excludedFamilies)].sort()]
      : [
          input.complexity,
          input.role,
          [...new Set(input.excludedFamilies)].sort(),
          input.pinCandidateId,
        ];
  return sha256(canonicalJson(fields)).slice(0, 32);
}

function toPoolWindow(row: PoolWindowRow): PoolWindow {
  return {
    poolId: row.pool_id,
    windowId: row.window_id,
    kind: windowKind(row.kind),
    scope: row.scope === "model" ? "model" : "account",
    observedAtMs: row.observed_at_ms,
    state: row.state === "exhausted" ? "exhausted" : row.state === "known" ? "known" : "unknown",
    headroom: row.headroom,
    remainingPercent: row.remaining_percent,
    capacityShare: row.capacity_share,
    resetsAtMs: row.resets_at_ms,
  };
}

export interface ModelRoutingStorePreviewCandidate {
  readonly candidateId: string;
  readonly available: boolean;
  readonly reserve: boolean;
  readonly headroom: number | null;
  readonly availableAt: string | null;
  readonly reasonCode: ModelRoutingCandidateReasonCode;
}

export interface ModelRoutingStorePreviewResult {
  readonly status: "ready" | "waiting" | "unsatisfiable";
  readonly reason: string | null;
  readonly selectedCandidateId: string | null;
  readonly candidates: ReadonlyArray<ModelRoutingStorePreviewCandidate>;
}

export interface ModelRoutingStore {
  readonly readPolicy: () => unknown;
  readonly writePolicy: (request: ModelRoutingPolicyPutRequest) => unknown;
  readonly preview: (
    request: {
      readonly complexity: TaskComplexity;
      readonly candidates: ReadonlyArray<ModelRoutingOfferCandidate>;
    },
    defaultPolicy?: ModelRoutingPolicy,
  ) => ModelRoutingStorePreviewResult;
  readonly allocate: (
    request: ModelRoutingAllocationRequest,
    defaultPolicy?: ModelRoutingPolicy,
  ) => unknown;
  readonly confirm: (request: ModelRoutingConfirmRequest) => unknown;
  readonly reportActivity: (request: ModelRoutingActivityRequest) => unknown;
  readonly settle: (request: ModelRoutingSettleRequest) => unknown;
  /** Replaces the whole quota view with one successful read of the proxy's pool budgets. */
  readonly ingestPoolBudgets: (payload: ModelRoutingPoolBudgetsPayload) => unknown;
  readonly reconcile: (request: ModelRoutingReconcileRequest) => unknown;
  readonly readState: (environmentId: string | null) => unknown;
  readonly close: () => void;
}

export interface ModelRoutingStoreOptions {
  readonly dataDir: string;
  readonly usesPool?: (harness: ModelRoutingTarget["harness"]) => boolean;
  /** Injected in tests so lease expiry and staleness are exercised without sleeping. */
  readonly now?: (() => number) | undefined;
}

export async function openModelRoutingStore(
  options: ModelRoutingStoreOptions,
): Promise<ModelRoutingStore> {
  await NodeFSP.mkdir(options.dataDir, { recursive: true, mode: 0o700 });
  const database = new NodeSqlite.DatabaseSync(
    NodePath.join(options.dataDir, MODEL_ROUTING_DB_NAME),
  );
  database.exec("PRAGMA journal_mode = WAL");
  database.exec("PRAGMA synchronous = FULL");
  database.exec("PRAGMA foreign_keys = ON");
  database.exec("PRAGMA busy_timeout = 5000");
  database.exec(SCHEMA);

  const now = options.now ?? (() => Date.now());

  /**
   * Every mutation runs as one immediate transaction: a decision, the rotation
   * it advanced and the capacity it reserved either all land or none do.
   */
  function transact<A>(operation: () => A): A {
    database.exec("BEGIN IMMEDIATE");
    try {
      const result = operation();
      database.exec("COMMIT");
      return result;
    } catch (error) {
      try {
        database.exec("ROLLBACK");
      } catch {
        // The transaction was already resolved; the original error is what matters.
      }
      throw error;
    }
  }

  function currentPolicy(): {
    readonly revision: string;
    readonly policy: ModelRoutingPolicy;
    readonly updatedAtMs: number;
    readonly updatedBy: string;
  } | null {
    const row = database
      .prepare("SELECT revision, document, updated_at_ms, updated_by FROM policy WHERE id = 1")
      .get() as
      | {
          readonly revision: string;
          readonly document: string;
          readonly updated_at_ms: number;
          readonly updated_by: string;
        }
      | undefined;
    if (row === undefined) return null;
    return {
      revision: row.revision,
      policy: JSON.parse(row.document) as ModelRoutingPolicy,
      updatedAtMs: row.updated_at_ms,
      updatedBy: row.updated_by,
    };
  }

  function policyDocument() {
    const stored = currentPolicy();
    return stored === null
      ? null
      : {
          revision: stored.revision,
          updatedAt: iso(stored.updatedAtMs),
          updatedBy: stored.updatedBy,
          policy: stored.policy,
        };
  }

  function allocationPoolIds(allocationId: string): ReadonlyArray<string> {
    return (
      database
        .prepare("SELECT pool_id FROM allocation_pool WHERE allocation_id = ? ORDER BY pool_id")
        .all(allocationId) as unknown as ReadonlyArray<{ readonly pool_id: string }>
    ).map((row) => row.pool_id);
  }

  function openRunIds(allocationId: string): ReadonlyArray<string> {
    return (
      database
        .prepare(
          "SELECT run_id FROM run WHERE allocation_id = ? AND ended_at_ms IS NULL ORDER BY started_at_ms",
        )
        .all(allocationId) as unknown as ReadonlyArray<{ readonly run_id: string }>
    ).map((row) => row.run_id);
  }

  function allocationState(row: AllocationRow): "admitted" | "active" | "idle" | "settled" {
    if (row.settled_at_ms !== null) return "settled";
    if (openRunIds(row.allocation_id).length > 0) return "active";
    return row.started_at_ms === null ? "admitted" : "idle";
  }

  function presentAllocation(row: AllocationRow) {
    return {
      allocationId: row.allocation_id,
      environmentId: row.environment_id,
      executionId: row.execution_id,
      attempt: row.attempt,
      policyRevision: row.policy_revision,
      complexity: row.complexity,
      role: row.role,
      excludedFamilies: JSON.parse(row.excluded_families) as ReadonlyArray<string>,
      candidateId: row.candidate_id,
      localTargetRef: row.local_target_ref,
      harness: row.harness,
      model: row.model,
      modelFamily: row.model_family,
      options: JSON.parse(row.options) as ReadonlyArray<unknown>,
      poolIds: allocationPoolIds(row.allocation_id),
      state: allocationState(row),
      createdAt: iso(row.created_at_ms),
      leaseExpiresAt: iso(row.lease_expires_at_ms),
      startedAt: row.started_at_ms === null ? null : iso(row.started_at_ms),
      settledAt: row.settled_at_ms === null ? null : iso(row.settled_at_ms),
      settlement: row.settlement,
      replacesAllocationId: row.replaces_allocation_id,
      humanReason: row.human_reason,
    };
  }

  function findAllocation(
    environmentId: string,
    executionId: string,
    attempt: number | undefined,
  ): AllocationRow | undefined {
    if (attempt === undefined) {
      return database
        .prepare(
          "SELECT * FROM allocation WHERE environment_id = ? AND execution_id = ? ORDER BY attempt DESC LIMIT 1",
        )
        .get(environmentId, executionId) as unknown as AllocationRow | undefined;
    }
    return database
      .prepare(
        "SELECT * FROM allocation WHERE environment_id = ? AND execution_id = ? AND attempt = ?",
      )
      .get(environmentId, executionId, attempt) as unknown as AllocationRow | undefined;
  }

  function requireAllocation(allocationId: string): AllocationRow {
    return database
      .prepare("SELECT * FROM allocation WHERE allocation_id = ?")
      .get(allocationId) as unknown as AllocationRow;
  }

  /**
   * Capacity in use right now: an admission whose start lease still runs, or an
   * allocation with an open run. An idle open child keeps its model without
   * occupying a share, and an admission nobody confirmed stops charging the
   * pool once its lease lapses.
   */
  function outstandingByPool(nowMs: number): Map<string, number> {
    const rows = database
      .prepare(
        `SELECT ap.pool_id AS pool_id, COUNT(*) AS count
         FROM allocation a
         JOIN allocation_pool ap ON ap.allocation_id = a.allocation_id
         WHERE a.settled_at_ms IS NULL
           AND (
             (a.started_at_ms IS NULL AND a.lease_expires_at_ms > ?)
             OR EXISTS (
               SELECT 1 FROM run r
               WHERE r.allocation_id = a.allocation_id AND r.ended_at_ms IS NULL
             )
           )
         GROUP BY ap.pool_id`,
      )
      .all(nowMs) as unknown as ReadonlyArray<{ readonly pool_id: string; readonly count: number }>;
    return new Map(rows.map((row) => [row.pool_id, row.count]));
  }

  function allPoolWindowRows(): ReadonlyArray<PoolWindowRow> {
    return database
      .prepare("SELECT * FROM budget_window")
      .all() as unknown as ReadonlyArray<PoolWindowRow>;
  }

  function allPoolWindows(): ReadonlyArray<PoolWindow> {
    return allPoolWindowRows().map(toPoolWindow);
  }

  /**
   * Pools the proxy published in its last usable read, or null when there is
   * none: a proxy nobody could read recently leaves nothing known and nothing
   * missing, so every pool stays allocatable at neutral headroom.
   */
  function publishedPools(nowMs: number): ReadonlySet<string> | null {
    const read = lastBudgetRead();
    if (read === null || nowMs - read.readAtMs > MODEL_ROUTING_OBSERVATION_STALE_MS) return null;
    return new Set(read.pools.map((pool) => pool.name));
  }

  function lastBudgetRead(): {
    readonly readAtMs: number;
    readonly pools: ReadonlyArray<{
      readonly name: string;
      readonly models: ReadonlyArray<string>;
    }>;
  } | null {
    const row = database.prepare("SELECT read_at_ms, pools FROM budget_read WHERE id = 1").get() as
      | { readonly read_at_ms: number; readonly pools: string }
      | undefined;
    return row === undefined
      ? null
      : { readAtMs: row.read_at_ms, pools: JSON.parse(row.pools) as never };
  }

  /**
   * The budgets a target spends, derived from what the proxy publishes: every
   * pool serving its model, plus that pool's model-scoped windows naming it.
   * Model lists change rarely, so a stale read still binds; with no read at
   * all the target binds nothing and counts as unknown headroom.
   */
  function targetBindings(
    target: ModelRoutingTarget,
  ): ReadonlyArray<{ readonly poolId: string; readonly windowIds: ReadonlyArray<string> }> {
    if (!options.usesPool?.(target.harness)) return [];
    const read = lastBudgetRead();
    if (read === null) return [];
    const windows = allPoolWindowRows();
    return read.pools.flatMap((pool) => {
      const model = modelRoutingPoolModel(pool.models, target.model);
      if (model === null) return [];
      const windowIds = windows
        .filter(
          (row) =>
            row.pool_id === pool.name &&
            row.scope === "model" &&
            (JSON.parse(row.models) as ReadonlyArray<string>).includes(model),
        )
        .map((row) => row.window_id);
      return [{ poolId: pool.name, windowIds }];
    });
  }

  function rotationState() {
    const rows = database
      .prepare("SELECT group_key, current_weight, cursor FROM rotation")
      .all() as unknown as ReadonlyArray<{
      readonly group_key: string;
      readonly current_weight: number;
      readonly cursor: number;
    }>;
    return {
      weights: new Map(rows.map((row) => [row.group_key, row.current_weight])),
      cursors: new Map(rows.map((row) => [row.group_key, row.cursor])),
    };
  }

  function poolStates(nowMs: number) {
    const read = lastBudgetRead();
    const modelsByPool = new Map((read?.pools ?? []).map((pool) => [pool.name, pool.models]));
    const rows = allPoolWindowRows();
    const published = publishedPools(nowMs);
    const outstanding = outstandingByPool(nowMs);
    const poolIds = [
      ...new Set([
        ...modelsByPool.keys(),
        ...rows.map((row) => row.pool_id),
        ...outstanding.keys(),
      ]),
    ].sort();

    return poolIds.map((poolId) => {
      const own = rows.filter((row) => row.pool_id === poolId);
      const windows = own.map(toPoolWindow);
      const headroom = poolHeadroom(windows, nowMs);
      let availableAtMs: number | null = null;
      let blocked = false;
      for (const window of windows) {
        const block = windowBlock(window, nowMs);
        if (!block.blocked) continue;
        blocked = true;
        if (block.untilMs !== null) {
          availableAtMs =
            availableAtMs === null ? block.untilMs : Math.min(availableAtMs, block.untilMs);
        }
      }
      return {
        poolId,
        models: modelsByPool.get(poolId) ?? [],
        // With no usable read nothing is known to be missing.
        published: published === null ? true : published.has(poolId),
        known: headroom.known,
        headroom: headroom.headroom,
        reserve: headroom.reserve,
        outstanding: outstanding.get(poolId) ?? 0,
        availableAt: blocked && availableAtMs !== null ? iso(availableAtMs) : null,
        windows: own
          .sort((left, right) => (left.window_id < right.window_id ? -1 : 1))
          .map((row) => {
            const window = toPoolWindow(row);
            return {
              windowId: row.window_id,
              kind: window.kind,
              scope: window.scope,
              model: row.model,
              models: JSON.parse(row.models) as ReadonlyArray<string>,
              observedAt: iso(row.observed_at_ms),
              state: window.state,
              headroom: row.headroom,
              remainingPercent: row.remaining_percent,
              capacityShare: row.capacity_share,
              resetsAt: row.resets_at_ms === null ? null : iso(row.resets_at_ms),
              stale: nowMs - row.observed_at_ms > MODEL_ROUTING_OBSERVATION_STALE_MS,
              exhausted: windowBlock(window, nowMs).blocked,
            };
          }),
      };
    });
  }

  function settleRow(
    row: AllocationRow,
    outcome: string,
    nowMs: number,
    detail: string | null,
  ): void {
    database
      .prepare(
        "UPDATE allocation SET settled_at_ms = ?, settlement = ?, settlement_detail = ? WHERE allocation_id = ?",
      )
      .run(nowMs, outcome, detail, row.allocation_id);
    database
      .prepare("UPDATE run SET ended_at_ms = ? WHERE allocation_id = ? AND ended_at_ms IS NULL")
      .run(nowMs, row.allocation_id);
  }

  return {
    readPolicy: () => ({ document: policyDocument() }),

    writePolicy: (request) =>
      transact(() => {
        validatePolicy(request.policy);
        const stored = currentPolicy();
        const expected = request.expectedRevision;
        if ((stored?.revision ?? null) !== expected) {
          throw new ModelRoutingConflictError(
            "policy-revision-conflict",
            stored === null
              ? "No routing policy is published yet; expectedRevision must be null."
              : `The routing policy is at revision ${stored.revision}.`,
          );
        }
        const { boostedFamilies, ...rest } = request.policy;
        const families = [...new Set(boostedFamilies ?? stored?.policy.boostedFamilies)].sort();
        const policy = families.length === 0 ? rest : { ...rest, boostedFamilies: families };
        const revision = policyRevision(policy);
        const timestamp = now();
        database
          .prepare(
            `INSERT INTO policy (id, revision, document, updated_at_ms, updated_by)
             VALUES (1, ?, ?, ?, ?)
             ON CONFLICT (id) DO UPDATE SET
               revision = excluded.revision,
               document = excluded.document,
               updated_at_ms = excluded.updated_at_ms,
               updated_by = excluded.updated_by`,
          )
          .run(revision, JSON.stringify(policy), timestamp, request.environmentId);
        return { document: policyDocument() };
      }),

    preview: (request, defaultPolicy) => {
      const nowMs = now();
      const published = currentPolicy();
      const stored =
        published ??
        (defaultPolicy && {
          revision: policyRevision(defaultPolicy),
          policy: defaultPolicy,
        });
      if (stored === undefined) {
        return {
          status: "unsatisfiable",
          reason: "No shared routing policy is published yet.",
          selectedCandidateId: null,
          candidates: [],
        };
      }
      const classPolicy = stored.policy.classes[request.complexity];
      if (!classPolicy.enabled) {
        return {
          status: "unsatisfiable",
          reason: `Routing class ${request.complexity} is disabled in the routing policy.`,
          selectedCandidateId: null,
          candidates: [],
        };
      }
      const targets = new Map<string, ModelRoutingTarget>(
        classPolicy.targets.map((target) => [modelRoutingCandidateId(target), target] as const),
      );
      if (targets.size === 0) {
        return {
          status: "unsatisfiable",
          reason: `Routing class ${request.complexity} has no targets.`,
          selectedCandidateId: null,
          candidates: [],
        };
      }
      const offered = new Map<string, ModelRoutingOfferCandidate>(
        request.candidates.map((candidate) => [candidate.candidateId as string, candidate] as const),
      );
      const fresh = publishedPools(nowMs) !== null;
      const eligible: Array<SelectableCandidate> = [];
      const evaluations = new Map<string, ModelRoutingStorePreviewCandidate>();
      for (const [candidateId, target] of targets) {
        const offer = offered.get(candidateId);
        if (offer === undefined) continue;
        const bindings = targetBindings(target);
        if (fresh && bindings.length === 0 && options.usesPool?.(target.harness)) {
          evaluations.set(candidateId, {
            candidateId,
            available: false,
            reserve: false,
            headroom: null,
            availableAt: null,
            reasonCode: "pool-missing",
          });
          continue;
        }
        eligible.push({
          candidateId,
          modelFamily: offer.modelFamily,
          bindings,
          localBudget: bindings.length === 0 ? offer.localBudget : undefined,
        });
      }
      if (eligible.length === 0) {
        const anyPoolMissing = [...evaluations.values()].some(
          (entry) => entry.reasonCode === "pool-missing",
        );
        return {
          status: "unsatisfiable",
          reason: anyPoolMissing
            ? `No published pool serves an offered ${request.complexity} target.`
            : `This environment offered no ${request.complexity} target.`,
          selectedCandidateId: null,
          candidates: [...evaluations.values()],
        };
      }
      const outcome = selectCandidate({
        candidates: eligible,
        windows: allPoolWindows(),
        publishedPools: publishedPools(nowMs),
        rotation: rotationState(),
        boostedFamilies: stored.policy.boostedFamilies ?? [],
        nowMs,
      });
      for (const candidate of eligible) {
        const availability = outcome.availability.get(candidate.candidateId);
        const available = availability?.available ?? false;
        const selected = outcome.selected?.candidateId === candidate.candidateId;
        evaluations.set(candidate.candidateId, {
          candidateId: candidate.candidateId,
          available,
          reserve: outcome.reserves.get(candidate.candidateId) ?? false,
          headroom: available ? (outcome.headrooms.get(candidate.candidateId) ?? null) : null,
          availableAt:
            availability?.availableAtMs == null ? null : iso(availability.availableAtMs),
          reasonCode: selected
            ? "selected"
            : available
              ? "eligible"
              : availability?.reason === "pool-missing"
                ? "pool-missing"
                : "exhausted",
        });
      }
      const ordered = [...targets.keys()]
        .map((candidateId) => evaluations.get(candidateId))
        .filter((entry): entry is ModelRoutingStorePreviewCandidate => entry !== undefined);
      if (
        outcome.selected === null &&
        eligible.every(
          (candidate) =>
            outcome.availability.get(candidate.candidateId)?.reason === "pool-missing",
        )
      ) {
        return {
          status: "unsatisfiable",
          reason: `No published pool serves an eligible ${request.complexity} target.`,
          selectedCandidateId: null,
          candidates: ordered,
        };
      }
      if (outcome.selected === null) {
        return {
          status: "waiting",
          reason: `Every eligible ${request.complexity} target is temporarily exhausted.`,
          selectedCandidateId: null,
          candidates: ordered,
        };
      }
      const selectedId = outcome.selected.candidateId;
      const selectedTarget = targets.get(selectedId)!;
      const selectedFamily = offered.get(selectedId)!.modelFamily;
      const reason = outcome.selected.reserve
        ? `Reserve (${selectedFamily}): session window nearly spent.`
        : stored.policy.boostedFamilies?.includes(selectedFamily)
          ? `Selected ${targetLabel(selectedTarget)} (headroom ${outcome.selected.headroom.toFixed(2)}, boosted).`
          : `Selected ${targetLabel(selectedTarget)} (headroom ${outcome.selected.headroom.toFixed(2)}).`;
      return {
        status: "ready",
        reason,
        selectedCandidateId: selectedId,
        candidates: ordered,
      };
    },

    allocate: (request, defaultPolicy) =>
      transact(() => {
        const nowMs = now();
        const requirements = requirementsHash({
          complexity: request.complexity,
          role: request.role,
          excludedFamilies: request.excludedFamilies,
          pinCandidateId: request.pinCandidateId,
        });

        const existing = findAllocation(
          request.environmentId,
          request.executionId,
          request.attempt,
        );
        if (existing !== undefined) {
          if (existing.requirements_hash !== requirements) {
            throw new ModelRoutingConflictError(
              "requirements-mismatch",
              `Allocation ${existing.execution_id}#${existing.attempt} already exists with different requirements.`,
            );
          }
          // A replay of a lost reply: the same decision, no rotation advanced
          // and no second reservation.
          return {
            status: "allocated" as const,
            allocation: presentAllocation(existing),
            pools: poolStates(nowMs),
            candidates: [
              {
                candidateId: existing.candidate_id,
                reasonCode: "selected" as const,
                poolIds: allocationPoolIds(existing.allocation_id),
                availableAt: null,
                headroom: null,
              },
            ],
          };
        }

        // A per-execution default must never become another parent's policy.
        const published = currentPolicy();
        const stored =
          published ??
          (defaultPolicy && {
            revision: policyRevision(defaultPolicy),
            policy: defaultPolicy,
          });
        if (stored === undefined) {
          return {
            status: "unsatisfiable" as const,
            reasonCode: "policy-missing" as const,
            reason: "No shared routing policy is published yet.",
            candidates: [],
          };
        }
        if (request.policyRevision !== undefined && request.policyRevision !== stored.revision) {
          if (published === null) throw new ModelRoutingRequestError("The default model changed.");
          return { status: "policyStale" as const, document: policyDocument()! };
        }

        const classPolicy = stored.policy.classes[request.complexity];
        const targets = new Map<string, ModelRoutingTarget>(
          classPolicy.targets.map((target) => [modelRoutingCandidateId(target), target] as const),
        );
        const configuredIds = [...targets.keys()];
        const offered = new Map<string, ModelRoutingOfferCandidate>(
          request.candidates.map(
            (candidate) => [candidate.candidateId as string, candidate] as const,
          ),
        );
        const excluded = new Set<string>(request.excludedFamilies);

        const evaluations: Array<{
          candidateId: string;
          reasonCode: string;
          poolIds: ReadonlyArray<string>;
          availableAt: string | null;
          headroom: number | null;
        }> = [];
        const eligible: Array<SelectableCandidate> = [];
        const bindingsById = new Map<string, SelectableCandidate["bindings"]>();

        // Only a fresh read proves a model unserved; a stale one still binds.
        const fresh = publishedPools(nowMs) !== null;
        for (const [candidateId, target] of targets) {
          const bindings = targetBindings(target);
          bindingsById.set(candidateId, bindings);
          const poolIds = bindings.map((binding) => binding.poolId).sort();
          const offer = offered.get(candidateId);
          const evaluation = { candidateId, poolIds, availableAt: null, headroom: null };
          if (offer === undefined) {
            evaluations.push({ ...evaluation, reasonCode: "not-offered" });
            continue;
          }
          if (fresh && bindings.length === 0 && options.usesPool?.(target.harness)) {
            // No published pool serves this model; no reset will change that.
            evaluations.push({ ...evaluation, reasonCode: "pool-missing" });
            continue;
          }
          const candidate = {
            candidateId,
            modelFamily: offer.modelFamily,
            bindings,
            localBudget: bindings.length === 0 ? offer.localBudget : undefined,
          };
          if (excluded.has(offer.modelFamily)) {
            evaluations.push({ ...evaluation, reasonCode: "family-excluded" });
            continue;
          }
          evaluations.push({ ...evaluation, reasonCode: "eligible" });
          eligible.push(candidate);
        }
        for (const candidateId of offered.keys()) {
          if (targets.has(candidateId)) continue;
          evaluations.push({
            candidateId,
            reasonCode: "not-in-class",
            poolIds: [],
            availableAt: null,
            headroom: null,
          });
        }

        const unsatisfiable = (
          reasonCode:
            | "class-disabled"
            | "class-empty"
            | "no-executable-candidate"
            | "pool-missing"
            | "family-excluded",
          reason: string,
        ) => ({ status: "unsatisfiable" as const, reasonCode, reason, candidates: evaluations });

        if (!classPolicy.enabled) {
          return unsatisfiable(
            "class-disabled",
            `Routing class ${request.complexity} is disabled in the routing policy.`,
          );
        }
        if (configuredIds.length === 0) {
          return unsatisfiable(
            "class-empty",
            `Routing class ${request.complexity} has no targets.`,
          );
        }
        if (eligible.length === 0) {
          const reasons = new Set(
            evaluations
              .filter((entry) => targets.has(entry.candidateId))
              .map((entry) => entry.reasonCode),
          );
          if (reasons.size === 1 && reasons.has("family-excluded")) {
            return unsatisfiable(
              "family-excluded",
              `Every ${request.complexity} target belongs to an excluded family.`,
            );
          }
          if (reasons.has("pool-missing") && !reasons.has("family-excluded")) {
            return unsatisfiable(
              "pool-missing",
              `No published pool serves an offered ${request.complexity} target.`,
            );
          }
          return unsatisfiable(
            "no-executable-candidate",
            `This environment offered no ${request.complexity} target.`,
          );
        }

        const outcome = selectCandidate({
          candidates: eligible,
          windows: allPoolWindows(),
          publishedPools: publishedPools(nowMs),
          rotation: rotationState(),
          boostedFamilies: stored.policy.boostedFamilies ?? [],
          pinCandidateId: request.pinCandidateId,
          nowMs,
        });
        for (const evaluation of evaluations) {
          const availability = outcome.availability.get(evaluation.candidateId);
          if (availability === undefined) continue;
          if (!availability.available) {
            evaluation.reasonCode =
              availability.reason === "pool-missing" ? "pool-missing" : "exhausted";
            evaluation.availableAt =
              availability.availableAtMs === null ? null : iso(availability.availableAtMs);
            continue;
          }
          evaluation.headroom = outcome.headrooms.get(evaluation.candidateId) ?? null;
        }

        if (
          outcome.selected === null &&
          eligible.length > 0 &&
          eligible.every(
            (candidate) =>
              outcome.availability.get(candidate.candidateId)?.reason === "pool-missing",
          )
        ) {
          // Nothing will free these: the proxy does not publish their pools.
          return unsatisfiable(
            "pool-missing",
            `No published pool serves an eligible ${request.complexity} target.`,
          );
        }

        if (outcome.selected === null) {
          const retryAfterMs =
            outcome.availableAtMs === null
              ? MODEL_ROUTING_DEFAULT_RETRY_AFTER_MS
              : Math.min(
                  Math.max(outcome.availableAtMs - nowMs, MIN_RETRY_AFTER_MS),
                  MAX_RETRY_AFTER_MS,
                );
          return {
            status: "waiting" as const,
            retryAfterMs,
            availableAt: outcome.availableAtMs === null ? null : iso(outcome.availableAtMs),
            reason: `Every eligible ${request.complexity} target is temporarily exhausted.`,
            candidates: evaluations,
          };
        }

        const selectedId = outcome.selected.candidateId;
        const selected = targets.get(selectedId)!;
        const selectedFamily = offered.get(selectedId)!.modelFamily;
        const selectedEvaluation = evaluations.find((entry) => entry.candidateId === selectedId);
        if (selectedEvaluation !== undefined) selectedEvaluation.reasonCode = "selected";

        // A later attempt is an explicit retarget: it supersedes the previous
        // one instead of silently running beside it.
        const previous = database
          .prepare(
            "SELECT * FROM allocation WHERE environment_id = ? AND execution_id = ? AND attempt < ? AND settled_at_ms IS NULL ORDER BY attempt DESC LIMIT 1",
          )
          .get(request.environmentId, request.executionId, request.attempt) as
          | AllocationRow
          | undefined;
        if (previous !== undefined) {
          settleRow(previous, "superseded", nowMs, request.reason ?? null);
        }

        const allocationId = NodeCrypto.randomUUID();
        const poolIds = [
          ...new Set((bindingsById.get(selectedId) ?? []).map((binding) => binding.poolId)),
        ].sort();
        const where = poolIds.join(", ") || "the local provider";
        const humanReason = outcome.selected.reserve
          ? `Selected ${targetLabel(selected)} [${selectedFamily}] on ${where} as the reserve: its session window is nearly spent and nothing else is available.`
          : `Selected ${targetLabel(selected)} [${selectedFamily}] on ${where} by weighted rotation (headroom ${outcome.selected.headroom.toFixed(2)}${stored.policy.boostedFamilies?.includes(selectedFamily) ? ", family boost ×2" : ""}).`;
        database
          .prepare(
            `INSERT INTO allocation (
               allocation_id, environment_id, execution_id, attempt, requirements_hash,
               policy_revision, complexity, role, excluded_families, candidate_id,
               local_target_ref, harness, model, model_family, options,
               created_at_ms, lease_expires_at_ms, replaces_allocation_id, human_reason
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          )
          .run(
            allocationId,
            request.environmentId,
            request.executionId,
            request.attempt,
            requirements,
            stored.revision,
            request.complexity,
            request.role,
            JSON.stringify(request.excludedFamilies),
            selectedId,
            offered.get(selectedId)?.localTargetRef ?? null,
            selected.harness,
            selected.model,
            selectedFamily,
            JSON.stringify(selected.options),
            nowMs,
            nowMs + MODEL_ROUTING_START_LEASE_MS,
            previous?.allocation_id ?? null,
            humanReason,
          );
        for (const poolId of poolIds) {
          database
            .prepare("INSERT INTO allocation_pool (allocation_id, pool_id) VALUES (?, ?)")
            .run(allocationId, poolId);
        }
        for (const [groupKey, weight] of outcome.selected.rotationWeightUpdates) {
          database
            .prepare(
              `INSERT INTO rotation (group_key, current_weight, cursor) VALUES (?, ?, 0)
               ON CONFLICT (group_key) DO UPDATE SET current_weight = excluded.current_weight`,
            )
            .run(groupKey, weight);
        }
        database
          .prepare(
            `INSERT INTO rotation (group_key, current_weight, cursor) VALUES (?, 0, ?)
             ON CONFLICT (group_key) DO UPDATE SET cursor = excluded.cursor`,
          )
          .run(outcome.selected.cursorUpdate.groupKey, outcome.selected.cursorUpdate.cursor);

        return {
          status: "allocated" as const,
          allocation: presentAllocation(requireAllocation(allocationId)),
          pools: poolStates(nowMs),
          candidates: evaluations,
        };
      }),

    confirm: (request) =>
      transact(() => {
        const nowMs = now();
        const row = findAllocation(request.environmentId, request.executionId, request.attempt);
        if (row === undefined) {
          return {
            confirmed: false as const,
            reasonCode: "unknown-allocation" as const,
            reason: "No allocation exists for this execution.",
            allocation: null,
          };
        }
        if (row.settled_at_ms !== null) {
          return {
            confirmed: false as const,
            reasonCode:
              row.settlement === "superseded" ? ("superseded" as const) : ("settled" as const),
            reason: `The allocation was already settled as ${row.settlement}.`,
            allocation: presentAllocation(row),
          };
        }
        // Confirmation renews the lease and never re-decides: an expired lease
        // is not proof anything stopped, and cannot authorize a second start.
        database
          .prepare("UPDATE allocation SET lease_expires_at_ms = ? WHERE allocation_id = ?")
          .run(nowMs + MODEL_ROUTING_START_LEASE_MS, row.allocation_id);
        return {
          confirmed: true as const,
          allocation: presentAllocation(requireAllocation(row.allocation_id)),
        };
      }),

    reportActivity: (request) =>
      transact(() => {
        const nowMs = now();
        const row = findAllocation(request.environmentId, request.executionId, request.attempt);
        if (row === undefined || row.settled_at_ms !== null) {
          return {
            allocation: row === undefined ? null : presentAllocation(row),
            openRunIds: [],
          };
        }
        if (request.phase === "ended") {
          database
            .prepare(
              "UPDATE run SET ended_at_ms = ?, heartbeat_at_ms = ? WHERE allocation_id = ? AND run_id = ? AND ended_at_ms IS NULL",
            )
            .run(nowMs, nowMs, row.allocation_id, request.runId);
        } else {
          database
            .prepare(
              `INSERT INTO run (allocation_id, run_id, started_at_ms, heartbeat_at_ms)
               VALUES (?, ?, ?, ?)
               ON CONFLICT (allocation_id, run_id) DO UPDATE SET heartbeat_at_ms = excluded.heartbeat_at_ms`,
            )
            .run(row.allocation_id, request.runId, nowMs, nowMs);
          if (row.started_at_ms === null) {
            database
              .prepare("UPDATE allocation SET started_at_ms = ? WHERE allocation_id = ?")
              .run(nowMs, row.allocation_id);
          }
        }
        return {
          allocation: presentAllocation(requireAllocation(row.allocation_id)),
          openRunIds: openRunIds(row.allocation_id),
        };
      }),

    settle: (request) =>
      transact(() => {
        const nowMs = now();
        const row = findAllocation(request.environmentId, request.executionId, request.attempt);
        if (row === undefined) return { allocation: null };
        if (row.settled_at_ms !== null) return { allocation: presentAllocation(row) };
        settleRow(row, request.outcome, nowMs, request.detail ?? null);
        return { allocation: presentAllocation(requireAllocation(row.allocation_id)) };
      }),

    ingestPoolBudgets: (payload) =>
      transact(() => {
        const nowMs = now();
        // A successful read replaces the whole view: the proxy is the only
        // source, so what it no longer publishes is gone, not merely old.
        database.prepare("DELETE FROM budget_window").run();
        const insert = database.prepare(
          `INSERT INTO budget_window (
             pool_id, window_id, kind, scope, model, models, observed_at_ms, state,
             headroom, remaining_percent, capacity_share, resets_at_ms, members
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        );
        let windows = 0;
        for (const pool of payload.pools) {
          for (const window of pool.windows) {
            const observedAtMs =
              window.observed_at === undefined
                ? nowMs
                : parseTimestamp(window.observed_at, "observed_at");
            insert.run(
              pool.name,
              window.id,
              windowKind(window.kind),
              window.scope,
              window.model ?? null,
              JSON.stringify(window.models ?? []),
              observedAtMs,
              window.state,
              window.state === "known" ? (window.headroom ?? null) : null,
              window.state === "unknown" ? null : (window.remaining_percent ?? null),
              window.capacity_share,
              optionalTimestamp(window.resets_at, "resets_at"),
              window.members,
            );
            windows += 1;
          }
        }
        database
          .prepare(
            `INSERT INTO budget_read (id, read_at_ms, pools) VALUES (1, ?, ?)
             ON CONFLICT (id) DO UPDATE SET read_at_ms = excluded.read_at_ms, pools = excluded.pools`,
          )
          .run(
            nowMs,
            JSON.stringify(payload.pools.map((pool) => ({ name: pool.name, models: pool.models }))),
          );
        return { pools: payload.pools.length, windows };
      }),

    reconcile: (request) =>
      transact(() => {
        const nowMs = now();
        const reported = new Map<string, ModelRoutingReconcileExecution>(
          request.executions.map(
            (execution) => [execution.executionId as string, execution] as const,
          ),
        );
        const open = database
          .prepare(
            "SELECT * FROM allocation WHERE environment_id = ? AND settled_at_ms IS NULL ORDER BY created_at_ms",
          )
          .all(request.environmentId) as unknown as ReadonlyArray<AllocationRow>;

        const settledAllocationIds: Array<string> = [];
        let closedRuns = 0;
        for (const row of open) {
          const execution = reported.get(row.execution_id);
          if (
            execution === undefined ||
            (execution.attempt !== undefined && execution.attempt !== row.attempt)
          ) {
            if (request.settleAbsent) {
              settleRow(row, "reconciledAbsent", nowMs, null);
              settledAllocationIds.push(row.allocation_id);
            }
            continue;
          }
          const stillOpen = new Set<string>(execution.openRunIds);
          for (const runId of openRunIds(row.allocation_id)) {
            if (stillOpen.has(runId)) continue;
            database
              .prepare(
                "UPDATE run SET ended_at_ms = ? WHERE allocation_id = ? AND run_id = ? AND ended_at_ms IS NULL",
              )
              .run(nowMs, row.allocation_id, runId);
            closedRuns += 1;
          }
        }

        const remaining = database
          .prepare(
            "SELECT * FROM allocation WHERE environment_id = ? AND settled_at_ms IS NULL ORDER BY created_at_ms",
          )
          .all(request.environmentId) as unknown as ReadonlyArray<AllocationRow>;
        return {
          allocations: remaining.map(presentAllocation),
          settledAllocationIds,
          closedRuns,
        };
      }),

    readState: (environmentId) => {
      const nowMs = now();
      const rows = (environmentId === null
        ? database
            .prepare("SELECT * FROM allocation WHERE settled_at_ms IS NULL ORDER BY created_at_ms")
            .all()
        : database
            .prepare(
              "SELECT * FROM allocation WHERE settled_at_ms IS NULL AND environment_id = ? ORDER BY created_at_ms",
            )
            .all(environmentId)) as unknown as ReadonlyArray<AllocationRow>;
      return {
        serverTime: iso(nowMs),
        policyRevision: currentPolicy()?.revision ?? null,
        poolBudgetFresh: publishedPools(nowMs) !== null,
        pools: poolStates(nowMs),
        allocations: rows.map(presentAllocation),
      };
    },

    close: () => {
      database.close();
    },
  };
}
