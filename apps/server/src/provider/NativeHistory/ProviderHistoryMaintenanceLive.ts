/**
 * Exact purges inventory the whole instance: linked sessions outside the
 * target set retain their ancestors, and inactivity does not apply.
 * @module provider/NativeHistory/ProviderHistoryMaintenanceLive
 */
import type { ProviderDriverKind, ProviderInstanceId } from "@seszat/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

import {
  isUnsupported,
  type NativeHistoryAdapter,
  type NativeHistoryInstance,
  type UnsupportedNativeHistoryAdapter,
} from "./NativeHistoryAdapter.ts";
import { planInactiveSweep } from "./nativeHistoryPlan.ts";
import type { HomeActivityProbe } from "./nativeHomeActivity.ts";
import {
  NativeHistoryInventoryError,
  NativeHistoryPurgeError,
  preserveRequiresRetry,
  ProviderHistoryMaintenance,
  type NativeHistoryFailure,
  type NativeHistoryOutcome,
  type NativeSessionRef,
  type PreserveReason,
  type UnsupportedNativeHistory,
} from "./ProviderHistoryMaintenance.ts";

/** Thirty days, the approved inactivity window. */
const DEFAULT_MAX_INACTIVE_MILLIS = 30 * 24 * 60 * 60 * 1_000;

/**
 * Where the sweep learns what exists. Kept as a parameter so the service can be
 * exercised without a settings file or a database, and so the CLI's read-only
 * view of both is supplied by its owner rather than reimplemented here.
 */
export interface NativeHistoryInventory {
  /** Configured provider instances, resolved to the homes their history lives in. */
  readonly instances: (
    baseDir: string,
    instanceIds?: ReadonlySet<ProviderInstanceId>,
    managedOnly?: boolean,
  ) => Effect.Effect<ReadonlyArray<NativeHistoryInstance>, NativeHistoryInventoryError>;
  /** sessionId to threadId for every thread row that still exists, purge-pending included. */
  readonly retainedSessions: (
    baseDir: string,
  ) => Effect.Effect<ReadonlyMap<string, string>, NativeHistoryInventoryError>;
  /** Sessions with a run in flight or pending background work. */
  readonly activeSessions: (
    baseDir: string,
  ) => Effect.Effect<ReadonlySet<string>, NativeHistoryInventoryError>;
  /** Combined ownership read so sweeps open and scan SQLite once. */
  readonly sessionOwnership?: (baseDir: string) => Effect.Effect<
    {
      readonly retainedSessions: ReadonlyMap<string, string>;
      readonly activeSessions: ReadonlySet<string>;
    },
    NativeHistoryInventoryError
  >;
}

type AnyAdapter = NativeHistoryAdapter | UnsupportedNativeHistoryAdapter;

const emptyOutcome: NativeHistoryOutcome = {
  deleted: [],
  planned: [],
  preserved: [],
  unsupported: [],
  failures: [],
  databasePaths: [],
  reportErrors: [],
};

const concatOutcomes = (outcomes: ReadonlyArray<NativeHistoryOutcome>): NativeHistoryOutcome => ({
  deleted: outcomes.flatMap((outcome) => outcome.deleted),
  planned: outcomes.flatMap((outcome) => outcome.planned),
  preserved: outcomes.flatMap((outcome) => outcome.preserved),
  unsupported: outcomes.flatMap((outcome) => outcome.unsupported),
  failures: outcomes.flatMap((outcome) => outcome.failures),
  databasePaths: Array.from(new Set(outcomes.flatMap((outcome) => outcome.databasePaths))),
  reportErrors: outcomes.flatMap((outcome) => outcome.reportErrors),
});

export const makeProviderHistoryMaintenance = (
  adapters: ReadonlyArray<AnyAdapter>,
  inventory: NativeHistoryInventory,
  homeActivity: HomeActivityProbe,
) =>
  Effect.sync((): ProviderHistoryMaintenance["Service"] => {
    const byProvider = new Map<ProviderDriverKind, AnyAdapter>(
      adapters.map((adapter) => [adapter.provider, adapter]),
    );

    const unsupportedFor = (
      instance: NativeHistoryInstance,
      reason: string,
    ): UnsupportedNativeHistory => ({
      provider: instance.provider,
      instanceId: instance.instanceId,
      reason,
    });

    const ref = (instance: NativeHistoryInstance, sessionId: string): NativeSessionRef => ({
      provider: instance.provider,
      instanceId: instance.instanceId,
      sessionId,
    });

    /**
     * One instance's pass. `targets` limits what may be deleted; when it is
     * undefined every session in the instance is a candidate and the inactivity
     * window applies.
     */
    const sweepInstance = Effect.fn("ProviderHistoryMaintenance.sweepInstance")(function* (input: {
      readonly instance: NativeHistoryInstance;
      readonly targets?: ReadonlySet<string>;
      readonly retainedSessions: ReadonlyMap<string, string>;
      readonly activeSessions: ReadonlySet<string>;
      readonly maxInactiveMillis: number;
      readonly apply: boolean;
    }): Effect.fn.Return<NativeHistoryOutcome> {
      const { instance } = input;
      const adapter = byProvider.get(instance.provider);
      if (adapter === undefined) {
        return {
          ...emptyOutcome,
          unsupported: [
            unsupportedFor(instance, "no native history adapter is registered for this provider"),
          ],
        };
      }
      if (isUnsupported(adapter)) {
        return {
          ...emptyOutcome,
          unsupported: [unsupportedFor(instance, adapter.unsupportedReason)],
        };
      }

      const databasePaths =
        adapter.databasePaths === undefined
          ? ([] as ReadonlyArray<string>)
          : yield* adapter.databasePaths(instance);

      const listed = yield* adapter.listSessions(instance).pipe(Effect.result);
      if (listed._tag === "Failure") {
        const failure: NativeHistoryFailure = {
          provider: instance.provider,
          instanceId: instance.instanceId,
          reason: listed.failure.reason,
        };
        return { ...emptyOutcome, failures: [failure], databasePaths };
      }
      const listedIds = new Set(listed.success.map((session) => session.sessionId));
      // A retried exact purge still reports already-absent targets. Include
      // them in the plan so explicit active/retained guards apply to them too.
      const sessions = [
        ...listed.success,
        ...Array.from(input.targets ?? [])
          .filter((sessionId) => !listedIds.has(sessionId))
          .map((sessionId) => ({ sessionId, lastModified: 0 })),
      ];

      // For an exact purge, anything not named is retained by definition, so
      // the planner can protect it and everything it descends from.
      const retained = new Map(input.retainedSessions);
      if (input.targets !== undefined) {
        for (const session of sessions) {
          if (!input.targets.has(session.sessionId) && !retained.has(session.sessionId)) {
            retained.set(session.sessionId, "");
          }
        }
      }

      const now = yield* Clock.currentTimeMillis;
      const decisions = planInactiveSweep({
        sessions,
        ancestry: adapter.ancestry,
        retainedSessions: retained,
        activeSessions: input.activeSessions,
        now,
        maxInactiveMillis: input.maxInactiveMillis,
      });

      const preserved: Array<{ session: NativeSessionRef; reason: PreserveReason }> = [];
      const deletable: Array<string> = [];
      for (const decision of decisions) {
        // A session outside the target set is not this pass's business, and
        // reporting it as preserved would drown the real reasons.
        if (input.targets !== undefined && !input.targets.has(decision.sessionId)) continue;
        if (decision._tag === "Preserve") {
          preserved.push({ session: ref(instance, decision.sessionId), reason: decision.reason });
        } else {
          deletable.push(decision.sessionId);
        }
      }

      if (!input.apply) {
        return {
          ...emptyOutcome,
          planned: deletable.map((sessionId) => ref(instance, sessionId)),
          preserved,
          databasePaths,
        };
      }

      // Only standalone sweeps use home activity: exact purges receive per-session
      // evidence, and a busy shared provider home must not block unrelated sessions.
      const activity =
        input.targets === undefined
          ? yield* Effect.gen(function* () {
              for (const homePath of new Set([
                instance.homePath,
                ...(instance.activityPaths ?? []),
              ])) {
                const inspected = yield* homeActivity.inspect(homePath, new Set());
                if (inspected.inUse) return inspected;
              }
              return { inUse: false, detail: "" };
            })
          : { inUse: false, detail: "" };
      if (activity.inUse) {
        return {
          ...emptyOutcome,
          preserved: [
            ...preserved,
            ...deletable.map((sessionId) => ({
              session: ref(instance, sessionId),
              reason: { _tag: "HomeInUse", detail: activity.detail } as const,
            })),
          ],
          databasePaths,
        };
      }

      const deleted: Array<NativeSessionRef> = [];
      const failures: Array<NativeHistoryFailure> = [];
      for (const sessionId of deletable) {
        if (!listedIds.has(sessionId)) {
          deleted.push(ref(instance, sessionId));
          continue;
        }
        const result = yield* adapter.deleteSession(instance, sessionId).pipe(Effect.result);
        if (result._tag === "Failure") {
          failures.push({
            provider: instance.provider,
            instanceId: instance.instanceId,
            sessionId,
            reason: result.failure.reason,
          });
        } else {
          deleted.push(ref(instance, sessionId));
        }
      }
      return { ...emptyOutcome, deleted, preserved, failures, databasePaths };
    });

    const service: ProviderHistoryMaintenance["Service"] = {
      purgeSessions: Effect.fn("ProviderHistoryMaintenance.purgeSessions")(function* (input) {
        const byInstance = new Map<
          string,
          { provider: ProviderDriverKind; instanceId: ProviderInstanceId; ids: Set<string> }
        >();
        for (const session of input.sessions) {
          const key = `${session.provider} ${session.instanceId}`;
          const existing = byInstance.get(key);
          if (existing === undefined) {
            byInstance.set(key, {
              provider: session.provider,
              instanceId: session.instanceId,
              ids: new Set([session.sessionId]),
            });
          } else existing.ids.add(session.sessionId);
        }

        // Homes live in configuration, not in the ref the caller passes. An
        // inventory this run cannot read is a reason to keep the thread, not
        // a reason to sweep against a default home.
        const targetInstanceIds = new Set(
          Array.from(byInstance.values(), (group) => group.instanceId),
        );
        const configured = yield* inventory.instances("", targetInstanceIds).pipe(Effect.result);
        if (configured._tag === "Failure") {
          return yield* new NativeHistoryPurgeError({
            outcome: { ...emptyOutcome, reportErrors: [configured.failure.reason] },
            message:
              "provider configuration could not be read, so no native session was deleted. " +
              "The thread's metadata must be kept so the next sweep can retry.",
          });
        }

        const outcomes: Array<NativeHistoryOutcome> = [];
        for (const [, group] of byInstance) {
          const resolved = configured.success.find(
            (candidate) =>
              candidate.provider === group.provider && candidate.instanceId === group.instanceId,
          );
          if (resolved === undefined) {
            // A blank home could sweep the ambient profile. Unsupported providers need
            // no retry; a missing configured instance must retain metadata for retry.
            const adapter = byProvider.get(group.provider);
            const unresolved: NativeHistoryInstance = {
              provider: group.provider,
              instanceId: group.instanceId,
              homePath: "",
            };
            outcomes.push(
              adapter === undefined || isUnsupported(adapter)
                ? {
                    ...emptyOutcome,
                    unsupported: [
                      unsupportedFor(
                        unresolved,
                        adapter === undefined
                          ? "no native history adapter is registered for this provider"
                          : adapter.unsupportedReason,
                      ),
                    ],
                  }
                : {
                    ...emptyOutcome,
                    failures: [
                      {
                        provider: group.provider,
                        instanceId: group.instanceId,
                        reason:
                          `provider instance ${group.instanceId} is not in the current ` +
                          "configuration, so its home cannot be resolved and its sessions " +
                          "were not touched",
                      },
                    ],
                  },
            );
            continue;
          }
          outcomes.push(
            yield* sweepInstance({
              instance: resolved,
              targets: group.ids,
              retainedSessions: input.retainedSessions,
              activeSessions: input.activeSessions,
              // An exact purge is asked for by name; recency does not apply.
              maxInactiveMillis: 0,
              apply: true,
            }),
          );
        }

        const outcome = concatOutcomes(outcomes);
        const unfinished = outcome.preserved.filter((entry) => preserveRequiresRetry(entry.reason));
        if (outcome.failures.length > 0 || unfinished.length > 0) {
          return yield* new NativeHistoryPurgeError({
            outcome,
            message: describeUnfinishedPurge(outcome, unfinished.length),
          });
        }
        return outcome;
      }),

      sweepInactive: Effect.fn("ProviderHistoryMaintenance.sweepInactive")(function* (input) {
        // All ownership and config reads happen before anything is deleted. A
        // failure in any of them means the run has no trustworthy picture of
        // what is still referenced, and an unreadable database must never read
        // as "nothing is retained" -- that is exactly the input that deletes
        // everything.
        const readOwnership =
          inventory.sessionOwnership !== undefined
            ? inventory.sessionOwnership(input.baseDir)
            : Effect.all([
                inventory.retainedSessions(input.baseDir),
                inventory.activeSessions(input.baseDir),
              ]).pipe(
                Effect.map(([retainedSessions, activeSessions]) => ({
                  retainedSessions,
                  activeSessions,
                })),
              );
        const looked = yield* Effect.all([
          inventory.instances(input.baseDir, undefined, input.managedOnly),
          readOwnership,
        ]).pipe(Effect.result);
        if (looked._tag === "Failure") {
          return { ...emptyOutcome, reportErrors: [looked.failure.reason] };
        }
        const [instances, { retainedSessions, activeSessions }] = looked.success;

        const outcomes: Array<NativeHistoryOutcome> = [];
        for (const instance of instances) {
          outcomes.push(
            yield* sweepInstance({
              instance,
              retainedSessions,
              activeSessions,
              maxInactiveMillis: input.maxInactiveMillis ?? DEFAULT_MAX_INACTIVE_MILLIS,
              apply: input.apply,
            }),
          );
        }
        return concatOutcomes(outcomes);
      }),
    };

    return service;
  });

const describeUnfinishedPurge = (outcome: NativeHistoryOutcome, unfinished: number): string => {
  const parts: Array<string> = [];
  if (outcome.failures.length > 0) {
    parts.push(`${outcome.failures.length} native session(s) could not be deleted`);
  }
  if (unfinished > 0) {
    parts.push(
      `${unfinished} native session(s) are still in use or cannot be proven safe to delete`,
    );
  }
  return `${parts.join("; ")}. The thread's metadata must be kept so the next sweep can retry.`;
};
