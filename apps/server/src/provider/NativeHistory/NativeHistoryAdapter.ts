/**
 * Adapters list and delete sessions; nativeHistoryPlan owns retention and ancestry decisions.
 * @module provider/NativeHistory/NativeHistoryAdapter
 */
import { ProviderInstanceId, type ProviderDriverKind } from "@seszat/contracts";
import * as Schema from "effect/Schema";
import type * as Effect from "effect/Effect";

import type { NativeAncestry, NativeSessionRecord } from "./nativeHistoryPlan.ts";

/** One configured provider instance, resolved to the home its history lives in. */
export interface NativeHistoryInstance {
  readonly provider: ProviderDriverKind;
  readonly instanceId: ProviderInstanceId;
  /**
   * The provider's own home for this instance, for the providers that express
   * isolation that way: `CLAUDE_CONFIG_DIR` for Claude, `CODEX_HOME` for Codex.
   * An instance configured with a custom home must be swept in that home, never
   * the ambient one. Empty when the provider has no such setting.
   */
  readonly homePath: string;
  /** Other storage roots a standalone sweep must also prove idle. */
  readonly activityPaths?: ReadonlyArray<string>;
  /**
   * The instance's configured process environment. OpenCode has no home setting
   * — its store location comes from the environment the server is started with
   * (`XDG_DATA_HOME` and friends), so this, not `homePath`, is what isolates it.
   */
  readonly environment?: NodeJS.ProcessEnv;
  /**
   * A project directory to run a project-scoped provider against. OpenCode's
   * server is bound to a project working directory, which is NOT its data home;
   * conflating the two points the server at the wrong project and leaves the
   * store ambient.
   */
  readonly projectDirectory?: string;
  /** Executable to use when the provider is reached by process rather than API. */
  readonly binaryPath?: string;
}

export class NativeHistoryAdapterError extends Schema.TaggedError<NativeHistoryAdapterError>()(
  "provider/NativeHistory/NativeHistoryAdapterError",
  {
    operation: Schema.Literals(["list", "delete"]),
    instanceId: ProviderInstanceId,
    sessionId: Schema.optional(Schema.String),
    reason: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface NativeHistoryAdapter {
  readonly provider: ProviderDriverKind;
  /**
   * How this provider's sessions relate, which decides whether ancestry has to
   * be reasoned about before deleting. See {@link NativeAncestry}.
   */
  readonly ancestry: NativeAncestry;
  readonly listSessions: (
    instance: NativeHistoryInstance,
  ) => Effect.Effect<ReadonlyArray<NativeSessionRecord>, NativeHistoryAdapterError>;
  /**
   * SQLite files this instance owns, derived from its configured home. Used by
   * a caller that reclaims space with a VACUUM after proving the files are
   * closed; this module neither vacuums nor deletes rows itself. Returns an
   * empty array for a provider that stores history as plain files.
   */
  readonly databasePaths?: (
    instance: NativeHistoryInstance,
  ) => Effect.Effect<ReadonlyArray<string>>;
  /**
   * Delete one session. A session the provider reports as already absent is a
   * success, not an error: a retried purge has to converge.
   */
  readonly deleteSession: (
    instance: NativeHistoryInstance,
    sessionId: string,
  ) => Effect.Effect<void, NativeHistoryAdapterError>;
}

/**
 * A provider Seszat can drive but whose history it cannot maintain. Declared
 * rather than omitted, so `sweepInactive` can report the gap on every run
 * instead of leaving the operator to notice that a provider never shrinks.
 */
export interface UnsupportedNativeHistoryAdapter {
  readonly provider: ProviderDriverKind;
  readonly unsupportedReason: string;
}

export const isUnsupported = (
  adapter: NativeHistoryAdapter | UnsupportedNativeHistoryAdapter,
): adapter is UnsupportedNativeHistoryAdapter => "unsupportedReason" in adapter;
