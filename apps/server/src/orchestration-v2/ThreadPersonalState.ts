import type {
  OrchestrationV2AppThread,
  OrchestrationV2ThreadPersonalState,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";

/**
 * How a person other than the environment owner arranges their own view of a
 * thread. The owner keeps the thread's own visit, pin and snooze fields, so
 * existing state never moves; everyone else gets an entry in `personalStates`.
 */
export type PersonalPresentationChange =
  | { readonly type: "visit"; readonly visitedAt: DateTime.Utc }
  | { readonly type: "mark-unread"; readonly visitedAt: DateTime.Utc | null }
  | { readonly type: "pin"; readonly orderKey: string | undefined; readonly now: DateTime.Utc }
  | { readonly type: "unpin" }
  | { readonly type: "pin.reorder"; readonly orderKey: string }
  | { readonly type: "snooze"; readonly snoozedUntil: DateTime.Utc; readonly now: DateTime.Utc }
  | { readonly type: "unsnooze" };

const UNSEEN: OrchestrationV2ThreadPersonalState = {
  lastVisitedAt: null,
  pinnedAt: null,
  pinOrderKey: null,
  snoozedUntil: null,
  snoozedAt: null,
};

function nextState(
  state: OrchestrationV2ThreadPersonalState,
  change: PersonalPresentationChange,
): OrchestrationV2ThreadPersonalState {
  switch (change.type) {
    case "visit":
      // Replays and out-of-order deliveries never move a watermark backwards.
      return state.lastVisitedAt !== null &&
        DateTime.toEpochMillis(change.visitedAt) <= DateTime.toEpochMillis(state.lastVisitedAt)
        ? state
        : { ...state, lastVisitedAt: change.visitedAt };
    case "mark-unread":
      return { ...state, lastVisitedAt: change.visitedAt };
    case "pin":
      // A re-pin keeps its slot, and pinning spends a snooze, as for the owner.
      return {
        ...state,
        pinnedAt: state.pinnedAt ?? change.now,
        pinOrderKey: state.pinnedAt === null ? (change.orderKey ?? null) : state.pinOrderKey,
        snoozedUntil: null,
        snoozedAt: null,
      };
    case "unpin":
      return { ...state, pinnedAt: null, pinOrderKey: null };
    case "pin.reorder":
      return { ...state, pinOrderKey: change.orderKey };
    case "snooze": {
      const sameWake =
        state.snoozedUntil !== null &&
        DateTime.toEpochMillis(state.snoozedUntil) === DateTime.toEpochMillis(change.snoozedUntil);
      return {
        ...state,
        snoozedUntil: change.snoozedUntil,
        snoozedAt: sameWake ? state.snoozedAt : change.now,
      };
    }
    case "unsnooze":
      return { ...state, snoozedUntil: null, snoozedAt: null };
  }
}

/**
 * The thread with `subject`'s view changed. It leaves settlement and
 * `updatedAt` alone: one person arranging their list is not activity on work
 * other people share.
 */
export function applyPersonalPresentation(
  thread: OrchestrationV2AppThread,
  subject: string,
  change: PersonalPresentationChange,
): OrchestrationV2AppThread {
  const current = thread.personalStates?.[subject] ?? UNSEEN;
  const next = nextState(current, change);
  if (next === current) return thread;
  return { ...thread, personalStates: { ...thread.personalStates, [subject]: next } };
}

/** When `subject` pinned the thread; no subject is the environment owner, whose pin is the thread's own. */
export function pinnedAtFor(
  thread: Pick<OrchestrationV2AppThread, "pinnedAt" | "personalStates">,
  subject: string | undefined,
): DateTime.Utc | null {
  return subject === undefined
    ? (thread.pinnedAt ?? null)
    : (thread.personalStates?.[subject]?.pinnedAt ?? null);
}

/** The thread shown as shared with `subject`, or no longer; unsharing someone absent changes nothing. */
export function applySharing(
  thread: OrchestrationV2AppThread,
  change: { readonly type: "share" | "unshare"; readonly subject: string },
): OrchestrationV2AppThread {
  const sharedWith = thread.sharedWith ?? [];
  const present = sharedWith.includes(change.subject);
  if (change.type === "share") {
    return present ? thread : { ...thread, sharedWith: [...sharedWith, change.subject] };
  }
  return present
    ? { ...thread, sharedWith: sharedWith.filter((subject) => subject !== change.subject) }
    : thread;
}
