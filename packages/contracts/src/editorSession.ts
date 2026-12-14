/** Reuse one environment-owned PTY per location so remote file opens preserve unsaved editor buffers. */
import * as Schema from "effect/Schema";

import { LocationId, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";

/** Prefix that marks a terminal session as an editor rather than a shell. */
const EDITOR_SESSION_TERMINAL_PREFIX = "editor:";

export const isEditorSessionTerminalId = (terminalId: string): boolean =>
  terminalId.startsWith(EDITOR_SESSION_TERMINAL_PREFIX);

/** Stable, bounded key for a path. Only needs to separate the handful of locations in one thread. */
function pathKey(cwd: string): string {
  let hash = 0x811c9dc5;
  const normalized = cwd.replaceAll("\\", "/").replace(/\/+$/, "");
  for (let index = 0; index < normalized.length; index += 1) {
    hash ^= normalized.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, "0");
}

/** Prefer registered location identity across path/branch changes; bare directories fall back to their path. */
export const editorSessionTerminalId = (target: {
  readonly locationId?: string | null;
  readonly cwd: string;
}): string =>
  target.locationId
    ? `${EDITOR_SESSION_TERMINAL_PREFIX}${target.locationId}`
    : `${EDITOR_SESSION_TERMINAL_PREFIX}path-${pathKey(target.cwd)}`;

export const EditorSessionOpenInput = Schema.Struct({
  threadId: ThreadId,
  /** Directory the editor runs in: the live location, never a historic ref. */
  cwd: TrimmedNonEmptyString,
  /** Registered location whose identity keys the session, when the caller has one. */
  locationId: Schema.optional(Schema.NullOr(LocationId)),
  worktreePath: Schema.optional(Schema.NullOr(TrimmedNonEmptyString)),
  /** Path under `cwd`. Travels as data and is never interpolated into a shell. */
  relativePath: TrimmedNonEmptyString,
  line: Schema.optional(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1))),
});
export type EditorSessionOpenInput = typeof EditorSessionOpenInput.Type;

export const EditorSessionOpenOutcome = Schema.Literals(["launched", "reused"]);
export type EditorSessionOpenOutcome = typeof EditorSessionOpenOutcome.Type;

export const EditorSessionOpenResult = Schema.Struct({
  terminalId: TrimmedNonEmptyString,
  outcome: EditorSessionOpenOutcome,
  cwd: TrimmedNonEmptyString,
  relativePath: TrimmedNonEmptyString,
});
export type EditorSessionOpenResult = typeof EditorSessionOpenResult.Type;

export const EditorSessionUnavailableReason = Schema.Literals([
  "not-installed",
  "unsupported-platform",
]);
export type EditorSessionUnavailableReason = typeof EditorSessionUnavailableReason.Type;

/** The environment cannot host a terminal editor. A capability, never something to install here. */
export class EditorSessionUnavailableError extends Schema.TaggedError<EditorSessionUnavailableError>()(
  "EditorSessionUnavailableError",
  {
    reason: EditorSessionUnavailableReason,
    command: Schema.optional(Schema.String),
  },
) {
  override get message(): string {
    return this.reason === "not-installed"
      ? `Neovim is not installed on this environment (looked for '${this.command ?? "nvim"}').`
      : "Terminal editors are not supported on this environment's platform.";
  }
}

/** The requested file cannot be edited in place; the caller keeps its readable view. */
export class EditorSessionTargetError extends Schema.TaggedError<EditorSessionTargetError>()(
  "EditorSessionTargetError",
  {
    reason: Schema.Literals(["outside-location", "missing", "not-a-file"]),
    cwd: Schema.String,
    relativePath: Schema.String,
  },
) {
  override get message(): string {
    switch (this.reason) {
      case "outside-location":
        return `'${this.relativePath}' is outside '${this.cwd}'.`;
      case "missing":
        return `'${this.relativePath}' no longer exists in '${this.cwd}'.`;
      case "not-a-file":
        return `'${this.relativePath}' in '${this.cwd}' is not a file.`;
    }
  }
}

/**
 * The editor for this location is running but did not answer in time. Retryable
 * on purpose: an unresponsive editor is still holding the user's buffers, so
 * the only safe move is to leave it — and its socket — alone and say so.
 */
export class EditorSessionBusyError extends Schema.TaggedError<EditorSessionBusyError>()(
  "EditorSessionBusyError",
  {
    terminalId: TrimmedNonEmptyString,
    cwd: Schema.String,
  },
) {
  override get message(): string {
    return `The editor for ${this.cwd} is busy and did not respond. Its open buffers are untouched: switch to its tab, or try again.`;
  }
}

/**
 * The caller named a location this conversation does not hold, or one whose
 * recorded directory disagrees with the one supplied. Acting on either half of
 * a mismatched pair would run the editor somewhere the identity does not name.
 */
export class EditorSessionLocationError extends Schema.TaggedError<EditorSessionLocationError>()(
  "EditorSessionLocationError",
  {
    reason: Schema.Literals(["not-attached", "cwd-mismatch"]),
    locationId: Schema.String,
    cwd: Schema.String,
  },
) {
  override get message(): string {
    return this.reason === "not-attached"
      ? `Location ${this.locationId} is not attached to this conversation.`
      : `Location ${this.locationId} does not live at ${this.cwd}.`;
  }
}

export const EditorSessionError = Schema.Union([
  EditorSessionUnavailableError,
  EditorSessionTargetError,
  EditorSessionBusyError,
  EditorSessionLocationError,
]);
export type EditorSessionError = typeof EditorSessionError.Type;
