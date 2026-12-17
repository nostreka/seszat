/**
 * Thread purges retry incomplete native cleanup; CLI sweeps report a 30-day inactivity policy.
 * Deletion uses provider-supported operations, never direct database or file edits.
 * @module provider/NativeHistory/ProviderHistoryMaintenance
 */
import type { ProviderDriverKind, ProviderInstanceId } from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Data from "effect/Data";
import type * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

/** One native session, addressed the way its provider addresses it. */
export interface NativeSessionRef {
  readonly provider: ProviderDriverKind;
  readonly instanceId: ProviderInstanceId;
  /** Codex calls this a thread id, Claude and OpenCode a session id. */
  readonly sessionId: string;
}

/**
 * Why a session that was a candidate stayed on disk. Every preserved session
 * carries one of these; "we skipped it" is never an acceptable outcome.
 */
export type PreserveReason =
  /** A turn is running against it right now. */
  | { readonly _tag: "Active" }
  /** A Seszat thread that survives this sweep still references it. */
  | { readonly _tag: "ReferencedByRetainedThread"; readonly threadId: string }
  /** Within the inactivity window. */
  | { readonly _tag: "RecentlyActive"; readonly lastModified: number }
  /**
   * Deleting it would take a retained session with it. Codex threads carry
   * `parentThreadId`/`forkedFromId` and OpenCode sessions carry `parentID`, so
   * a fork's ancestor is preserved with its descendant.
   */
  | { readonly _tag: "AncestorOfRetained"; readonly descendantSessionId: string }
  /**
   * The provider exposes deletion but not the ancestry needed to prove the
   * cascade is safe. Claude's `listSessions` reports no parent link, so a
   * session that Seszat does not own is left alone rather than guessed at.
   */
  | { readonly _tag: "AncestryUnknown"; readonly detail: string }
  /**
   * Something outside this run is using the provider home, or the run could not
   * prove otherwise. Seszat's own state cannot see sessions started from a
   * terminal or another app-server, so the home itself is checked before any
   * deletion; an unreadable answer counts as in use.
   */
  | { readonly _tag: "HomeInUse"; readonly detail: string };

/** A provider or instance that cannot be swept at all, and why. */
export interface UnsupportedNativeHistory {
  readonly provider: ProviderDriverKind;
  readonly instanceId: ProviderInstanceId;
  readonly reason: string;
}

/** A deletion or listing that was attempted and did not succeed. */
export interface NativeHistoryFailure {
  readonly provider: ProviderDriverKind;
  readonly instanceId: ProviderInstanceId;
  /** Absent when the failure was listing the instance rather than one session. */
  readonly sessionId?: string;
  readonly reason: string;
}

/** Provider-confirmed deletions are separate from dry-run plans; already-absent sessions count as deleted. */
export interface NativeHistoryOutcome {
  readonly deleted: ReadonlyArray<NativeSessionRef>;
  /**
   * Sessions that passed every guard and would be deleted. Populated instead of
   * `deleted` when the caller asked to plan rather than apply.
   */
  readonly planned: ReadonlyArray<NativeSessionRef>;
  readonly preserved: ReadonlyArray<{
    readonly session: NativeSessionRef;
    readonly reason: PreserveReason;
  }>;
  readonly unsupported: ReadonlyArray<UnsupportedNativeHistory>;
  readonly failures: ReadonlyArray<NativeHistoryFailure>;
  /**
   * SQLite files in the touched instances' configured homes. Provider deletion may not reclaim
   * pages or log rows; callers may VACUUM only after proving the files are closed.
   * This service never vacuums or deletes provider rows by SQL.
   */
  readonly databasePaths: ReadonlyArray<string>;
  /**
   * Failures that belong to the run rather than to one instance — an unreadable
   * settings file or state database. A run that reports any of these deleted
   * nothing: without a trustworthy retained set there is no safe candidate.
   */
  readonly reportErrors: ReadonlyArray<string>;
}

/** Preserve metadata for a retry when activity or uncertain deletion safety blocks native cleanup. */
export const preserveRequiresRetry = (reason: PreserveReason): boolean =>
  reason._tag === "Active" || reason._tag === "AncestryUnknown" || reason._tag === "HomeInUse";

/**
 * An unfinished purge keeps the thread's metadata for retry. Unsupported deletion and references
 * from other retained threads are complete outcomes: retrying cannot change them.
 */
// @effect-diagnostics-next-line preferSchemaTaggedError:off -- Internal purge failures carry the typed maintenance outcome, not a serialized error contract.
export class NativeHistoryPurgeError extends Data.TaggedError(
  "provider/NativeHistory/NativeHistoryPurgeError",
)<{
  readonly outcome: NativeHistoryOutcome;
  readonly message: string;
}> {}

/** Unreadable settings or ownership must fail closed, never look like an empty retained set. */
export class NativeHistoryInventoryError extends Schema.TaggedError<NativeHistoryInventoryError>()(
  "provider/NativeHistory/NativeHistoryInventoryError",
  {
    reason: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface ProviderHistoryMaintenanceShape {
  /**
   * Purge these sessions, preserving active sessions and other retained threads' references.
   * Incomplete cleanup fails with NativeHistoryPurgeError so metadata survives for retry.
   */
  readonly purgeSessions: (input: {
    readonly sessions: ReadonlyArray<NativeSessionRef>;
    /**
     * sessionId -> threadId for every other thread row that still exists,
     * including rows soft-deleted and awaiting purge. A thread whose own
     * cleanup failed still owns its sessions; leaving it out would strand them.
     */
    readonly retainedSessions: ReadonlyMap<string, string>;
    /** Sessions with a turn in flight, by session id. */
    readonly activeSessions: ReadonlySet<string>;
  }) => Effect.Effect<NativeHistoryOutcome, NativeHistoryPurgeError>;

  /**
   * Sweep configured homes, including sessions Seszat never owned, after the inactivity window.
   * Reads settings and ownership without connecting to the live server or writing its database.
   * Listing failures, unsupported providers and failed deletions are reported, never thrown.
   */
  readonly sweepInactive: (input: {
    /** When false, plan and report without deleting anything. */
    readonly apply: boolean;
    /** Seszat home, the directory holding `userdata` and `settings.json`. */
    readonly baseDir: string;
    /** Automatic maintenance excludes shared provider homes and personal CLI sessions. */
    readonly managedOnly?: boolean;
    /** Defaults to the approved 30-day window when omitted. */
    readonly maxInactiveMillis?: number;
  }) => Effect.Effect<NativeHistoryOutcome>;
}

export class ProviderHistoryMaintenance extends Context.Service<
  ProviderHistoryMaintenance,
  ProviderHistoryMaintenanceShape
>()("@seszat/server/provider/NativeHistory/ProviderHistoryMaintenance") {}
