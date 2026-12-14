/**
 * The decision half of native history retention, kept free of any provider so
 * the guards can be tested without one.
 *
 * The rule the guards encode: a native session is deleted only when nothing
 * still needs it. "Nothing still needs it" is three separate claims — no turn is
 * running against it, no surviving Seszat thread references it, and it has been
 * inactive long enough — plus, for providers whose sessions are linked, that
 * deleting it cannot take a session someone still needs with it.
 *
 * @module provider/NativeHistory/nativeHistoryPlan
 */
import type { PreserveReason } from "./ProviderHistoryMaintenance.ts";

/**
 * How one provider's sessions relate to each other, which decides whether
 * ancestry has to be reasoned about before deleting.
 *
 *  - `linked` — sessions carry a parent, and a parent's deletion may take
 *    descendants with it. Codex threads (`parentThreadId`, `forkedFromId`) and
 *    OpenCode sessions (`parentID`) are linked.
 *  - `independent` — each session is a self-contained record whose deletion
 *    cannot affect another. Claude sessions are one transcript file each.
 *  - `unknown` — the adapter cannot tell. Nothing is deleted; sessions are
 *    reported as preserved so the gap is visible rather than silently risky.
 */
export type NativeAncestry = "linked" | "independent" | "unknown";

/** One session as its provider reports it, reduced to what a decision needs. */
export interface NativeSessionRecord {
  readonly sessionId: string;
  /** Epoch milliseconds of the last activity the provider records. */
  readonly lastModified: number;
  /** Parent or fork origin, when the provider reports one. */
  readonly parentSessionId?: string;
}

export type NativeHistoryDecision =
  | { readonly _tag: "Delete"; readonly sessionId: string }
  | { readonly _tag: "Preserve"; readonly sessionId: string; readonly reason: PreserveReason };

export interface NativeHistoryPlanInput {
  readonly sessions: ReadonlyArray<NativeSessionRecord>;
  readonly ancestry: NativeAncestry;
  /** sessionId -> threadId, for threads that survive this sweep. */
  readonly retainedSessions: ReadonlyMap<string, string>;
  readonly activeSessions: ReadonlySet<string>;
  readonly now: number;
  /**
   * How long a session must have been inactive to become a candidate. Applied
   * to sessions Seszat never owned too: absence from Seszat is not expiry.
   */
  readonly maxInactiveMillis: number;
}

/**
 * Decide what may be deleted from one provider instance's inventory.
 *
 * Every session in `sessions` appears in the result exactly once, so a caller
 * can report why anything survived instead of reporting a silent skip.
 */
export const planInactiveSweep = (
  input: NativeHistoryPlanInput,
): ReadonlyArray<NativeHistoryDecision> => {
  const preserved = new Map<string, PreserveReason>();
  for (const session of input.sessions) {
    const reason = ownReasonToPreserve(session, input);
    if (reason !== undefined) preserved.set(session.sessionId, reason);
  }
  if (input.ancestry === "linked") preserveAncestorsOfPreserved(input.sessions, preserved);
  return input.sessions.map((session) => {
    const reason = preserved.get(session.sessionId);
    return reason === undefined
      ? ({ _tag: "Delete", sessionId: session.sessionId } as const)
      : ({ _tag: "Preserve", sessionId: session.sessionId, reason } as const);
  });
};

/**
 * Reasons that depend only on the session itself, in the order a reader would
 * want them: a running turn outranks a reference, which outranks recency.
 */
const ownReasonToPreserve = (
  session: NativeSessionRecord,
  input: NativeHistoryPlanInput,
): PreserveReason | undefined => {
  if (input.activeSessions.has(session.sessionId)) return { _tag: "Active" };
  const threadId = input.retainedSessions.get(session.sessionId);
  if (threadId !== undefined) return { _tag: "ReferencedByRetainedThread", threadId };
  if (input.ancestry === "unknown") {
    return {
      _tag: "AncestryUnknown",
      detail:
        "the provider does not report how sessions relate, so a deletion cannot be proven safe",
    };
  }
  if (input.now - session.lastModified < input.maxInactiveMillis) {
    return { _tag: "RecentlyActive", lastModified: session.lastModified };
  }
  return undefined;
};

/**
 * Walk from every preserved session up to its roots. A parent whose deletion
 * could take a preserved descendant with it is preserved too, transitively, so
 * a retained fork keeps the chain it was forked from.
 */
const preserveAncestorsOfPreserved = (
  sessions: ReadonlyArray<NativeSessionRecord>,
  preserved: Map<string, PreserveReason>,
): void => {
  const byId = new Map(sessions.map((session) => [session.sessionId, session]));
  for (const descendantSessionId of Array.from(preserved.keys())) {
    let current = byId.get(descendantSessionId)?.parentSessionId;
    // A malformed cycle would otherwise loop forever; seen also stops the walk
    // as soon as it reaches a chain an earlier descendant already preserved.
    const seen = new Set<string>([descendantSessionId]);
    while (current !== undefined && !seen.has(current)) {
      seen.add(current);
      if (byId.has(current) && !preserved.has(current)) {
        preserved.set(current, { _tag: "AncestorOfRetained", descendantSessionId });
      }
      current = byId.get(current)?.parentSessionId;
    }
  }
};
