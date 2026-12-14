import {
  EnvironmentAuthorizationError,
  EnvironmentHttpCommonError,
  type EnvironmentId,
  type MessageId,
  type OrchestrationV2Run,
  type RunId,
  type ThreadId,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as Schema from "effect/Schema";
import { RpcClientError } from "effect/rpc";

export const SeszatConnectionErrorReason = Schema.Literals([
  "invalid-url",
  "invalid-pairing",
  "network",
  "timeout",
  "transport",
  "authentication",
  "permission",
  "unsupported-protocol",
  "environment-mismatch",
  "not-connected",
  "closed",
  "protocol",
  "remote-unavailable",
]);
export type SeszatConnectionErrorReason = typeof SeszatConnectionErrorReason.Type;

export class SeszatConnectionError extends Schema.TaggedError<SeszatConnectionError>()(
  "SeszatConnectionError",
  {
    reason: SeszatConnectionErrorReason,
    detail: Schema.String,
    httpStatus: Schema.optionalKey(Schema.Number),
    expectedEnvironmentId: Schema.optionalKey(Schema.String),
    actualEnvironmentId: Schema.optionalKey(Schema.String),
    cause: Schema.optionalKey(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export class SeszatHttpError extends Schema.TaggedError<SeszatHttpError>()("SeszatHttpError", {
  requestUrl: Schema.String,
  reason: Schema.Literals(["fetch", "timeout", "invalid-response", "undeclared-status", "api"]),
  detail: Schema.String,
  status: Schema.optionalKey(Schema.Number),
  apiError: Schema.optionalKey(EnvironmentHttpCommonError),
  cause: Schema.optionalKey(Schema.Defect()),
}) {
  override get message(): string {
    return this.detail;
  }
}

export class SeszatWaitTimeoutError extends Schema.TaggedError<SeszatWaitTimeoutError>()(
  "SeszatWaitTimeoutError",
  {
    threadId: Schema.String,
    runId: Schema.optionalKey(Schema.String),
    timeoutMs: Schema.Number,
  },
) {
  override get message(): string {
    return this.runId === undefined
      ? `Timed out after ${this.timeoutMs}ms waiting for thread ${this.threadId}.`
      : `Timed out after ${this.timeoutMs}ms waiting for run ${this.runId} on thread ${this.threadId}.`;
  }
}

export class SeszatMessageNotFoundError extends Schema.TaggedError<SeszatMessageNotFoundError>()(
  "SeszatMessageNotFoundError",
  {
    threadId: Schema.String,
    messageId: Schema.optionalKey(Schema.String),
    turnItemId: Schema.optionalKey(Schema.String),
  },
) {
  override get message(): string {
    if (this.messageId !== undefined) {
      return `Message ${this.messageId} was not found in thread ${this.threadId}.`;
    }
    if (this.turnItemId !== undefined) {
      return `Turn item ${this.turnItemId} was not found in thread ${this.threadId}.`;
    }
    return `Requested message context was not found in thread ${this.threadId}.`;
  }
}

export const isSeszatConnectionError = Schema.is(SeszatConnectionError);
export const isSeszatHttpError = Schema.is(SeszatHttpError);
export const isRpcClientError = Schema.is(RpcClientError.RpcClientError);
export const isEnvironmentAuthorizationError = Schema.is(EnvironmentAuthorizationError);
export const isEnvironmentHttpCommonError = Schema.is(EnvironmentHttpCommonError);

export function isBlockedConnectionReason(reason: SeszatConnectionErrorReason): boolean {
  return (
    reason === "invalid-url" ||
    reason === "invalid-pairing" ||
    reason === "authentication" ||
    reason === "permission" ||
    reason === "unsupported-protocol" ||
    reason === "environment-mismatch" ||
    reason === "closed"
  );
}

export function isLostTransportCause(cause: Cause.Cause<unknown>): boolean {
  return (
    Cause.hasInterruptsOnly(cause) ||
    cause.reasons.some((reason) => reason._tag === "Fail" && isRpcClientError(reason.error))
  );
}

export function isAuthorizationFailure(cause: Cause.Cause<unknown>): boolean {
  return cause.reasons.some(
    (reason) => reason._tag === "Fail" && isEnvironmentAuthorizationError(reason.error),
  );
}

const TERMINAL_RUN_STATUSES: ReadonlySet<OrchestrationV2Run["status"]> = new Set([
  "completed",
  "failed",
  "cancelled",
  "interrupted",
  "rolled_back",
]);

export function isTerminalRunStatus(status: OrchestrationV2Run["status"]): boolean {
  return TERMINAL_RUN_STATUSES.has(status);
}

export function environmentMismatchError(input: {
  readonly expected: EnvironmentId;
  readonly actual: EnvironmentId;
}): SeszatConnectionError {
  return new SeszatConnectionError({
    reason: "environment-mismatch",
    detail: `Connected to environment ${input.actual}, expected ${input.expected}.`,
    expectedEnvironmentId: input.expected,
    actualEnvironmentId: input.actual,
  });
}

export function waitTimeoutError(input: {
  readonly threadId: ThreadId;
  readonly runId?: RunId;
  readonly timeoutMs: number;
}): SeszatWaitTimeoutError {
  return new SeszatWaitTimeoutError({
    threadId: input.threadId,
    ...(input.runId === undefined ? {} : { runId: input.runId }),
    timeoutMs: input.timeoutMs,
  });
}

export function messageNotFoundError(input: {
  readonly threadId: ThreadId;
  readonly messageId?: MessageId;
  readonly turnItemId?: string;
}): SeszatMessageNotFoundError {
  return new SeszatMessageNotFoundError({
    threadId: input.threadId,
    ...(input.messageId === undefined ? {} : { messageId: input.messageId }),
    ...(input.turnItemId === undefined ? {} : { turnItemId: input.turnItemId }),
  });
}
