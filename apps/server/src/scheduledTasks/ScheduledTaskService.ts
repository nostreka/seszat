import { threadDrivenBy } from "@seszat/contracts";
import { AutomaticWorkAdmission } from "../maintenance/AutomaticWorkAdmission.ts";
import {
  CommandId,
  MessageId,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  type ProjectId,
  ScheduledTask,
  ScheduledTaskError,
  ScheduledTaskId,
  ThreadId,
  ScheduledTaskWebhookDeliveryId,
  type ScheduledTaskFailure,
  type ScheduledTaskDeleteInput,
  type ScheduledTaskDeleteResult,
  type ScheduledTaskGetWebhookDeliveryInput,
  type ScheduledTaskGetWebhookDeliveryResult,
  type ScheduledTaskListWebhookDeliveriesInput,
  type ScheduledTaskListWebhookDeliveriesResult,
  type ScheduledTaskRotateWebhookTokenInput,
  type ScheduledTaskWebhookDeliveryOutcome,
  type ScheduledTaskWebhookFilter,
  type ScheduledTaskListInput,
  type ScheduledTaskListResult,
  type ScheduledTaskMutationResult,
  type ScheduledTaskRunNowInput,
  type ScheduledTaskRunNowResult,
  type ScheduledTaskSetEnabledInput,
  type ScheduledTaskMode,
  type ScheduledTaskUpsertInput,
  managedPolicyDeniedMessage,
  scheduledTaskMode,
  scheduledTaskEffectiveSendMode,
  scheduledTaskThreadMode,
  managedRuntimeModeDenial,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Mac from "effect/crypto/Mac";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import { isSlashCommand } from "@seszat/shared/composerTrigger";
import { splitsSurrogatePair } from "@seszat/shared/assistantCitations";
import * as NodeSqliteClient from "@seszat/shared/nodeSqliteClient";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Exit from "effect/Exit";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as Metrics from "../observability/Metrics.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import {
  OrchestratorDispatchError,
  OrchestratorThreadMovedError,
} from "../orchestration-v2/Orchestrator.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { backgroundWorkHoldsCompletion } from "@seszat/shared/orchestrationV2PendingBackgroundWork";
import { latestRootProviderFailure } from "@seszat/shared/orchestrationV2ThreadError";
import {
  currentFixedTimeSlot,
  isMissedFixedTimeRun,
  isSameSchedule,
  nextScheduledRunAt,
} from "./Schedule.ts";
import {
  redactHeaders,
  redactQuery,
  renderWebhookPrompt,
  type WebhookRequest,
} from "./webhookTemplate.ts";
import {
  acceptWebhookDedupe,
  acceptImmediateWebhookDedupe,
  releaseWebhookReplay,
  decodePendingTask,
  encodePendingTask,
  decodePendingRequest,
  dedupeError,
} from "./webhookDedupe.ts";
import { describeFailedWebhookFilter, findFailedWebhookFilter } from "./webhookFilter.ts";
import { makeAwaitRunFailure } from "./runFailure.ts";
import { constantTimeEquals, verifyWebhookSignature } from "./webhookVerification.ts";
import { routineSpan } from "@seszat/shared/observability";

export const WEBHOOK_ROUTE_PREFIX = "/api/hooks";

/** The task a create carrying this idempotency key writes, and rewrites when the key is replayed. */
export const scheduledTaskIdForCommand = (commandId: CommandId) =>
  ScheduledTaskId.make(`scheduled-task:${commandId}`);
const directRunFireKey = (taskId: ScheduledTaskId, startedAt: DateTime.DateTime, trigger: string) =>
  `${taskId}:${DateTime.toEpochMillis(startedAt)}:${trigger}`;
const RUN_COMMAND_PREFIX = "scheduled-task:";
const RUN_MESSAGE_PREFIX = "scheduled-task-message:";
const isScheduledTaskError = Schema.is(ScheduledTaskError);
const isOrchestratorDispatchError = Schema.is(OrchestratorDispatchError);
const isThreadLaunchError = Schema.is(ThreadLaunchService.ThreadLaunchError);
const isOrchestratorThreadMovedError = Schema.is(OrchestratorThreadMovedError);
const PROMPT_TOO_LONG = "The filled-in prompt is too long.";
const GATE_TIMEOUT = "60 seconds";
/** Per task, for failures and separately for runs whose outcome is still open. */
const OCCURRENCE_RETENTION = 20;
const WEBHOOK_DELIVERY_RETENTION = 50;
const WEBHOOK_DEDUPE_DELIVERY_RETENTION = 20;
const WEBHOOK_FILTERED_DELIVERY_RETENTION = 20;
const WEBHOOK_DEDUPE_LOG_PER_MINUTE = 10;
const WEBHOOK_FILTERED_LOG_PER_MINUTE = 10;
const WEBHOOK_DELIVERY_LOG_BODY_LIMIT = 64 * 1024;
const WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT = 64 * 1024;
const loggedWebhookPrompt = (prompt: string) =>
  prompt.slice(
    0,
    splitsSurrogatePair(prompt, WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT)
      ? WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT - 1
      : WEBHOOK_DELIVERY_LOG_PROMPT_LIMIT,
  );
const WEBHOOK_MAX_QUEUED_PER_TASK = 20;
// Rate limit per task even when the endpoint is reachable from the internet.
const WEBHOOK_RATE_LIMIT_PER_MINUTE = 60;
const LEGACY_DELIVERY_OUTCOMES: ReadonlySet<string> = new Set([
  "accepted",
  "dispatch_failed",
  "rejected_signature",
  "disabled",
  "rate_limited",
  "expired",
]);

export class ScheduledTaskWebhookOrigin extends Context.Reference<string | null>(
  "seszat/scheduledTasks/ScheduledTaskWebhookOrigin",
  { defaultValue: () => null },
) {}

class WebhookDeliverySkipped extends Schema.TaggedError<WebhookDeliverySkipped>()(
  "WebhookDeliverySkipped",
  { reason: Schema.String },
) {}

interface RateWindow {
  readonly accepted: ReadonlyArray<{ readonly at: number }>;
  readonly rejectedLogged: boolean;
}

export interface WebhookTriggerRequest extends WebhookRequest {
  readonly hookId: string;
  readonly token: string;
  readonly body: Uint8Array;
}

export type WebhookDeliveryOutcome =
  | "accepted"
  | "duplicate"
  | "coalesced"
  | "prompt_too_long"
  | "queue_full"
  | "rate_limited"
  | "disabled"
  | "rejected_signature"
  | "filtered"
  | "not_found"
  | "blocked_by_policy"
  | "error";

export type WebhookTriggerResult =
  | {
      readonly _tag: "accepted";
      readonly deliveryId: ScheduledTaskWebhookDeliveryId;
      readonly outcome: "accepted" | "duplicate" | "coalesced" | "prompt_too_long" | "filtered";
    }
  | { readonly _tag: "not_found" }
  | { readonly _tag: "rejected_signature" }
  | { readonly _tag: "disabled" }
  | { readonly _tag: "blocked_by_policy" }
  | {
      readonly _tag: "rate_limited";
      readonly outcome: "rate_limited" | "queue_full";
    };

const webhookFilters = (filters: ReadonlyArray<ScheduledTaskWebhookFilter> | undefined) =>
  filters?.length ? { filters } : {};

const decodeTask = Schema.decodeUnknownEffect(ScheduledTask);
const decodeTaskId = Schema.decodeUnknownOption(ScheduledTaskId);
const decodeScheduleJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ScheduledTask.fields.schedule),
);
const decodeWorkspaceStrategyJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ScheduledTask.fields.workspaceStrategy),
);
const decodeModelSelectionJson = Schema.decodeUnknownEffect(
  Schema.fromJsonString(ScheduledTask.fields.modelSelection),
);
const HeadersJson = Schema.fromJsonString(Schema.Record(Schema.String, Schema.String));
const MissingFieldsJson = Schema.fromJsonString(Schema.Array(Schema.String));
const decodeHeadersJson = Schema.decodeUnknownOption(HeadersJson);
const decodeMissingFieldsJson = Schema.decodeUnknownOption(MissingFieldsJson);
const encodeHeadersJson = Schema.encodeSync(HeadersJson);
const encodeMissingFieldsJson = Schema.encodeSync(MissingFieldsJson);

/**
 * Clients that predate thread modes send none, and may send a thread loaded before the first run
 * bound one. An edit keeps the stored mode; binding a thread to a new-thread task continues it.
 */
function resolveThreadMode(
  input: Pick<ScheduledTaskUpsertInput, "threadId" | "threadMode">,
  existing: Pick<ScheduledTask, "threadId" | "threadMode"> | null,
): ScheduledTaskMode {
  if (input.threadMode !== undefined) return input.threadMode;
  const stored = existing === null ? "new_thread" : scheduledTaskMode(existing);
  return stored === "new_thread" && input.threadId != null ? "continue" : stored;
}

interface ScheduledTaskRow {
  readonly task_id: string;
  readonly title: string;
  readonly prompt: string;
  readonly enabled: number;
  readonly schedule_json: string;
  readonly project_id: string | null;
  readonly thread_id: string | null;
  readonly thread_mode: string;
  readonly send_mode: string;
  readonly background: number;
  readonly last_run_thread_id: string | null;
  readonly workspace_strategy_json: string;
  readonly model_selection_json: string;
  readonly runtime_mode: string;
  readonly interaction_mode: string;
  readonly created_by: string;
  readonly creation_source: string;
  readonly owner_subject: string | null;
  readonly created_at: string;
  readonly updated_at: string;
  readonly next_run_at: string | null;
  readonly last_run_at: string | null;
  readonly last_run_status: string;
  readonly last_run_error: string | null;
  readonly last_run_queued: number;
  readonly pending_outcome_message_id: MessageId | null;
  readonly run_count: number;
  readonly gate_script: string | null;
  readonly webhook_token: string | null;
  readonly webhook_secret: string | null;
}

interface WebhookDeliveryRow {
  readonly delivery_id: string;
  readonly task_id: string;
  readonly received_at: string;
  readonly method: string;
  readonly query: string;
  readonly headers_json: string;
  readonly body: string;
  readonly body_bytes: number;
  readonly body_truncated: number;
  readonly outcome: string;
  readonly signature_verified: number;
  readonly missing_fields_json: string;
  readonly rendered_prompt: string | null;
  readonly pending_window: number;
  readonly error: string | null;
}

export class ScheduledTaskService extends Context.Service<
  ScheduledTaskService,
  {
    readonly list: (
      options?: ScheduledTaskListInput,
    ) => Effect.Effect<ScheduledTaskListResult, ScheduledTaskError>;
    readonly find: (id: ScheduledTaskId) => Effect.Effect<ScheduledTask | null, ScheduledTaskError>;
    /** Like `find`, but waits out a run in progress so `nextRunAt` reflects its completion. */
    readonly findSettled: (
      id: ScheduledTaskId,
    ) => Effect.Effect<ScheduledTask | null, ScheduledTaskError>;
    readonly subscribeList: (
      options?: ScheduledTaskListInput,
    ) => Stream.Stream<ScheduledTaskListResult, ScheduledTaskError>;
    /**
     * `personSubject` is who creates the task when that is not the environment
     * owner; its runs act for them. Editing a task never changes its owner.
     */
    readonly upsert: (
      input: ScheduledTaskUpsertInput,
      personSubject?: string,
    ) => Effect.Effect<ScheduledTaskMutationResult, ScheduledTaskError>;
    readonly setEnabled: (
      input: ScheduledTaskSetEnabledInput,
    ) => Effect.Effect<ScheduledTaskMutationResult, ScheduledTaskError>;
    readonly delete: (
      input: ScheduledTaskDeleteInput,
    ) => Effect.Effect<ScheduledTaskDeleteResult, ScheduledTaskError>;
    /** Deletes only tasks that still target this thread, including their webhook deliveries. */
    readonly deleteForThread: (threadId: ThreadId) => Effect.Effect<void, ScheduledTaskError>;
    /** Points tasks bound to these threads at the project the threads moved to. */
    readonly moveThreadTasks: (input: {
      readonly threadIds: ReadonlyArray<ThreadId>;
      readonly projectId: ProjectId;
    }) => Effect.Effect<void, ScheduledTaskError>;
    /** The dispatched thread, or null if dispatch failed; leaves the task's binding unchanged. */
    readonly runNow: (
      input: ScheduledTaskRunNowInput,
    ) => Effect.Effect<
      ScheduledTaskRunNowResult & { readonly threadId: ThreadId | null },
      ScheduledTaskError
    >;
    readonly rotateWebhookToken: (
      input: ScheduledTaskRotateWebhookTokenInput,
    ) => Effect.Effect<ScheduledTaskMutationResult, ScheduledTaskError>;
    readonly listWebhookDeliveries: (
      input: ScheduledTaskListWebhookDeliveriesInput,
    ) => Effect.Effect<ScheduledTaskListWebhookDeliveriesResult, ScheduledTaskError>;
    readonly getWebhookDelivery: (
      input: ScheduledTaskGetWebhookDeliveryInput,
    ) => Effect.Effect<ScheduledTaskGetWebhookDeliveryResult, ScheduledTaskError>;
    /** Verifies, logs and dispatches; returns after logging while the run continues in the background. */
    readonly triggerWebhook: (
      request: WebhookTriggerRequest,
    ) => Effect.Effect<WebhookTriggerResult, ScheduledTaskError>;
  }
>()("@seszat/server/scheduledTasks/ScheduledTaskService") {}

function taskError(message: string, input?: { taskId?: ScheduledTaskId; cause?: unknown }) {
  return new ScheduledTaskError({
    message,
    ...(input?.taskId === undefined ? {} : { taskId: input.taskId }),
    ...(input?.cause === undefined ? {} : { cause: input.cause }),
  });
}

function iso(value: DateTime.DateTime): string {
  return DateTime.formatIso(DateTime.toUtc(value));
}

const RUN_OUTCOME_WAIT_MS = 24 * 60 * 60 * 1_000;
const HELD_OCCURRENCE_ERROR =
  "A previous occurrence is held in the thread queue. Resume or remove it to run this task again.";
const UNSUCCESSFUL_RUN_ERRORS = {
  failed: "The run failed.",
  interrupted: "The run was stopped.",
  cancelled: "The run was cancelled.",
  rolled_back: "The run was rolled back.",
} as const;
const localNow = DateTime.withCurrentZoneLocal(DateTime.nowInCurrentZone);

function nextRunAt(
  task: Pick<ScheduledTask, "enabled" | "schedule">,
  from: DateTime.DateTime,
  intervalDueAt?: string | null,
): string | null {
  if (!task.enabled) return null;
  // Decoded intervals can overflow DateTime; unrepresentable occurrences have no next run.
  try {
    // An interval keeps the cadence of the slot that was due.
    const dueAt =
      task.schedule.type === "interval" && intervalDueAt != null
        ? Option.getOrUndefined(DateTime.make(intervalDueAt))
        : undefined;
    const next = nextScheduledRunAt(task.schedule, from, dueAt);
    return next !== null && Number.isFinite(DateTime.toEpochMillis(next)) ? iso(next) : null;
  } catch {
    return null;
  }
}

/**
 * Next run after a run that started at `lastRunAt`. A one-time task counts from that
 * start, so a manual run that began before its time does not use it up. The others
 * never count from before it: a wall clock that steps back mid-run (WSL2 does) would
 * otherwise hand out the slot that just fired again.
 */
function nextRunAfterRun(
  task: Pick<ScheduledTask, "enabled" | "schedule" | "lastRunAt">,
  now: DateTime.Zoned,
  intervalDueAt?: string | null,
): string | null {
  const startedAt = task.lastRunAt === null ? Option.none() : DateTime.make(task.lastRunAt);
  if (Option.isNone(startedAt)) return nextRunAt(task, now, intervalDueAt);
  return nextRunAt(
    task,
    task.schedule.type === "once"
      ? startedAt.value
      : DateTime.max(DateTime.setZone(startedAt.value, now.zone), now),
    intervalDueAt,
  );
}

/** An enabled one-time task with a past time would never run, so saving it is an error. */
function requireFutureOnce(
  task: Pick<ScheduledTask, "enabled" | "schedule">,
  now: DateTime.DateTime,
  taskId: ScheduledTaskId,
) {
  return task.enabled && task.schedule.type === "once" && nextRunAt(task, now) === null
    ? taskError("The run time has passed. Pick a time in the future.", { taskId })
    : Effect.void;
}

function errorMessage(error: unknown): string {
  const failure = Cause.isCause(error) ? Cause.squash(error) : error;
  return failure instanceof Error ? failure.message : String(failure);
}

function dispatchErrorMessage(cause: Cause.Cause<unknown>): string {
  const failure = Cause.squash(cause);
  // Direct orchestration refusals are user-facing; nested defects can contain private data.
  if (isOrchestratorDispatchError(failure) && typeof failure.cause === "string") {
    return userFacingDispatchErrorMessage(failure.cause) ?? errorMessage(failure);
  }
  // A launch's string causes are its own short reasons, such as "Project no longer exists.";
  // its message only names the command id and step.
  if (isThreadLaunchError(failure) && typeof failure.cause === "string") {
    return failure.cause;
  }
  return errorMessage(failure);
}

/** A thread that moved to another environment refuses every later run here too. */
function threadMovedAway(cause: Cause.Cause<unknown>): boolean {
  const failure = Cause.squash(cause);
  return isOrchestratorThreadMovedError(failure) && failure.state === "departed";
}

function webhookPath(taskId: string, token: string): string {
  return `${WEBHOOK_ROUTE_PREFIX}/${encodeURIComponent(taskId)}/${token}`;
}

function webhookEndpoint(
  row: Pick<ScheduledTaskRow, "task_id" | "webhook_token" | "webhook_secret">,
  origin: string | null,
): ScheduledTask["webhook"] {
  if (row.webhook_token === null) return undefined;
  const path = webhookPath(row.task_id, row.webhook_token);
  return {
    path,
    url: origin === null ? null : `${origin}${path}`,
    hasSecret: row.webhook_secret !== null,
  };
}

// Runs per task row; list and lookup operations already own the span.
const decodeRow = Effect.fnUntraced(
  function* (row: ScheduledTaskRow, origin: string | null = null) {
    const schedule = yield* decodeScheduleJson(row.schedule_json);
    const webhook = schedule.type === "webhook" ? webhookEndpoint(row, origin) : undefined;
    const workspaceStrategy = yield* decodeWorkspaceStrategyJson(row.workspace_strategy_json);
    const modelSelection = yield* decodeModelSelectionJson(row.model_selection_json);
    return yield* decodeTask({
      id: row.task_id,
      title: row.title,
      prompt: row.prompt,
      enabled: row.enabled === 1,
      schedule,
      projectId: row.project_id,
      threadId: row.thread_id,
      threadMode: row.thread_mode,
      sendMode: row.send_mode,
      background: row.background === 1,
      ...(row.thread_mode === "new_thread" && row.last_run_thread_id !== null
        ? { lastRunThreadId: row.last_run_thread_id }
        : {}),
      workspaceStrategy,
      modelSelection,
      runtimeMode: row.runtime_mode,
      interactionMode: row.interaction_mode,
      createdBy: row.created_by,
      creationSource: row.creation_source,
      ownerSubject: row.owner_subject,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      nextRunAt: row.next_run_at,
      lastRunAt: row.last_run_at,
      lastRunStatus: row.last_run_status,
      lastRunError: row.last_run_error,
      ...(row.last_run_queued === 1 ? { lastRunQueued: true } : {}),
      ...(row.pending_outcome_message_id === null ? {} : { lastRunInProgress: true }),
      runCount: row.run_count,
      ...(row.gate_script === null ? {} : { gateScript: row.gate_script }),
      ...(webhook === undefined ? {} : { webhook }),
    });
  },
  (effect, row, _origin?) =>
    effect.pipe(
      Effect.mapError((cause) => {
        const taskId = decodeTaskId(row.task_id);
        return taskError("Could not decode schedule task row.", {
          ...(Option.isSome(taskId) ? { taskId: taskId.value } : {}),
          cause,
        });
      }),
    ),
);

export const listDueTasks = Effect.fn("ScheduledTaskService.listDueTasks")(function* (
  now: DateTime.DateTime,
) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<ScheduledTaskRow>`
    SELECT * FROM scheduled_tasks
    WHERE enabled = 1 AND next_run_at IS NOT NULL
      AND next_run_at <= ${iso(now)} AND last_run_status <> 'running'
    ORDER BY next_run_at ASC, task_id ASC
  `.pipe(NodeSqliteClient.readOnly);
  const tasks: ScheduledTask[] = [];
  for (const row of rows) {
    const decoded = yield* Effect.result(decodeRow(row));
    if (Result.isSuccess(decoded)) {
      const task = decoded.success;
      if (task.nextRunAt === null) continue;
      const dueAt = DateTime.make(task.nextRunAt);
      if (Option.isNone(dueAt)) {
        yield* Effect.logWarning("Skipping schedule task row with invalid next_run_at", {
          taskId: row.task_id,
        });
      } else if (DateTime.isLessThanOrEqualTo(dueAt.value, now)) {
        // Expanded years such as +010000 sort before ordinary ISO dates in SQLite.
        tasks.push(task);
      }
    } else {
      yield* Effect.logWarning("Skipping undecodable schedule task row", {
        taskId: row.task_id,
        cause: decoded.failure,
      });
    }
  }
  return tasks;
});

export const layer = Layer.effect(
  ScheduledTaskService,
  Effect.gen(function* () {
    const admission = yield* AutomaticWorkAdmission;
    const sql = yield* SqlClient.SqlClient;
    const random = yield* SecureRandom.SecureRandom;
    const digest = yield* Digest.Digest;
    const mac = yield* Mac.Mac;
    const threadLaunch = yield* ThreadLaunchService.ThreadLaunchService;
    const threadManagement = yield* ThreadManagementService.ThreadManagementService;
    const serviceScope = yield* Effect.scope;
    const awaitRunFailure = yield* makeAwaitRunFailure;
    // One watch per open occurrence: an earlier run can still fail after a newer one started.
    const outcomeWatches = yield* FiberMap.make<MessageId>();
    const managedFolders = yield* ManagedProjectFolders.ManagedProjectFolders;
    const secretRequests = yield* SecretRequests.SecretRequests;
    const scheduler = yield* Scheduler.Scheduler;
    const origin = yield* ScheduledTaskWebhookOrigin;
    const managedPolicy = yield* ManagedPolicy.ManagedPolicy;
    const processRunner = yield* Effect.serviceOption(ProcessRunner.ProcessRunner);
    // Scratch, and a plain folder holding no repository, cannot hold a worktree; a plain
    // folder that holds repositories gets a task folder, as a hand-started thread does.
    // Checked at fire time too: rows saved before this fallback, or whose folder has
    // since changed, still carry a worktree strategy.
    const resolveWorkspaceStrategy = Effect.fn("ScheduledTaskService.resolveWorkspaceStrategy")(
      function* (projectId: ProjectId | null, strategy: ScheduledTask["workspaceStrategy"]) {
        if (projectId === null || strategy.type !== "worktree") return strategy;
        if (yield* managedFolders.isScratchProject(projectId)) return { type: "root" } as const;
        if ((strategy.repositories ?? []).length > 0) return strategy;
        if (!(yield* threadLaunch.isNonGitProject(projectId))) return strategy;
        const resolved = yield* threadLaunch
          .resolveClientWorkspaceStrategy({ projectId, workspaceStrategy: strategy })
          .pipe(Effect.orElseSucceed(() => strategy));
        return resolved.type === "root" ? resolved : strategy;
      },
    );
    const webhookPolicyOrganization = ManagedPolicy.deniedBy(managedPolicy, "webhookTasks");
    // Existing webhook tasks stay stored but report why they do not run.
    const webhookPolicyBlock =
      webhookPolicyOrganization === undefined
        ? undefined
        : managedPolicyDeniedMessage(webhookPolicyOrganization, "webhook tasks");
    const withPolicy = (task: ScheduledTask): ScheduledTask =>
      webhookPolicyBlock !== undefined && task.schedule.type === "webhook"
        ? { ...task, blockedByPolicy: webhookPolicyBlock }
        : task;
    const webhookPermits = yield* Ref.make<ReadonlyMap<ScheduledTaskId, Semaphore.Semaphore>>(
      new Map(),
    );
    // Include creation time so late deliveries cannot decrement a recreated task's count.
    const webhookQueued = yield* Ref.make<ReadonlyMap<string, number>>(new Map());
    const webhookRateWindows = yield* Ref.make<ReadonlyMap<ScheduledTaskId, RateWindow>>(new Map());
    const webhookRejectedRateWindows = yield* Ref.make<ReadonlyMap<ScheduledTaskId, RateWindow>>(
      new Map(),
    );
    const webhookDedupeLogWindows = yield* Ref.make<
      ReadonlyMap<ScheduledTaskId, ReadonlyArray<number>>
    >(new Map());
    const pendingInFlight = yield* Ref.make<ReadonlySet<string>>(new Set());
    const webhookFilteredLogWindows = yield* Ref.make<
      ReadonlyMap<ScheduledTaskId, ReadonlyArray<number>>
    >(new Map());
    const activeRuns = yield* Ref.make<ReadonlySet<ScheduledTaskId>>(new Set());
    // Notifications re-emit the full list; slow subscribers need only the newest dirty signal.
    const changesPubSub = yield* PubSub.sliding<void>(1);
    const dueTasks = DueHint.make();
    const pendingWebhooks = DueHint.make();
    // Every scheduled_tasks write that can change next_run_at, enabled or run state notifies.
    const notifyChanged = dueTasks.invalidate.pipe(
      Effect.andThen(PubSub.publish(changesPubSub, undefined)),
      Effect.asVoid,
    );

    const selectAllRows = () =>
      sql<ScheduledTaskRow>`
      SELECT
        task_id,
        title,
        prompt,
        enabled,
        schedule_json,
        project_id,
        thread_id,
        thread_mode,
        send_mode,
        background,
        last_run_thread_id,
        workspace_strategy_json,
        model_selection_json,
        runtime_mode,
        interaction_mode,
        created_by,
        creation_source,
        owner_subject,
        created_at,
        updated_at,
        next_run_at,
        last_run_at,
        last_run_status,
        last_run_error,
        last_run_queued,
        pending_outcome_message_id,
        run_count,
        gate_script,
        webhook_token,
        webhook_secret
      FROM scheduled_tasks
      -- Not updated_at: toggles, runs and edits rewrite it, and clients render
      -- this order as-is, so rows would move under the pointer.
      ORDER BY created_at DESC, task_id ASC
    `.pipe(NodeSqliteClient.readOnly);

    const listRows = Effect.fn("ScheduledTaskService.listRows")(function* () {
      const rows = yield* selectAllRows();
      return yield* Effect.forEach(
        rows,
        (row) => decodeRow(row, origin).pipe(Effect.map(withPolicy)),
        { concurrency: 1 },
      );
    });

    const getRows = (id: ScheduledTaskId) =>
      sql<ScheduledTaskRow>`
      SELECT
        task_id,
        title,
        prompt,
        enabled,
        schedule_json,
        project_id,
        thread_id,
        thread_mode,
        send_mode,
        background,
        last_run_thread_id,
        workspace_strategy_json,
        model_selection_json,
        runtime_mode,
        interaction_mode,
        created_by,
        creation_source,
        owner_subject,
        created_at,
        updated_at,
        next_run_at,
        last_run_at,
        last_run_status,
        last_run_error,
        last_run_queued,
        pending_outcome_message_id,
        run_count,
        gate_script,
        webhook_token,
        webhook_secret
      FROM scheduled_tasks
      WHERE task_id = ${id}
    `.pipe(NodeSqliteClient.readOnly);

    const findTaskWithOutcome = Effect.fn("ScheduledTaskService.findTask")(function* (
      id: ScheduledTaskId,
    ) {
      const rows = yield* getRows(id).pipe(
        Effect.mapError((cause) =>
          taskError("Could not load schedule task.", { taskId: id, cause }),
        ),
      );
      const row = rows[0];
      if (row === undefined) return null;
      return {
        task: withPolicy(yield* decodeRow(row, origin)),
        pendingMessageId: row.pending_outcome_message_id,
      };
    });

    const findTask = (id: ScheduledTaskId) =>
      findTaskWithOutcome(id).pipe(Effect.map((found) => found?.task ?? null));

    // A run's turn can finish before runTask records it, so wait for the completion write.
    const findSettled = Effect.fn("ScheduledTaskService.findSettled")(function* (
      id: ScheduledTaskId,
    ) {
      // Subscribe before reading so a write between the read and the wait still wakes it.
      const subscription = yield* PubSub.subscribe(changesPubSub);
      while (true) {
        const task = yield* findTask(id);
        if (task?.lastRunStatus !== "running") return task;
        yield* PubSub.take(subscription);
      }
    }, Effect.scoped);

    const findWebhookCredentials = (id: ScheduledTaskId) =>
      getRows(id).pipe(
        Effect.map((rows) =>
          rows[0] === undefined
            ? null
            : { token: rows[0].webhook_token, secret: rows[0].webhook_secret },
        ),
        Effect.mapError((cause) =>
          taskError("Could not load schedule task.", { taskId: id, cause }),
        ),
      );

    const newWebhookToken = random.randomBytes(32).pipe(
      Effect.map((bytes) => Buffer.from(bytes).toString("base64url")),
      Effect.mapError((cause) => taskError("Could not generate webhook token.", { cause })),
    );

    const loadTask = Effect.fn("ScheduledTaskService.loadTask")(function* (id: ScheduledTaskId) {
      const task = yield* findTask(id);
      if (task === null) {
        return yield* taskError("Schedule task not found.", { taskId: id });
      }
      return task;
    });

    // Run transitions own run-state columns; settings saves must not overwrite them.
    // Check existence in the write so edits cannot undo concurrent deletion.
    const saveTask = (
      task: ScheduledTask,
      requireExisting: boolean,
      /** As given in the save: an omitted setting keeps the stored one. */
      input: Pick<ScheduledTaskUpsertInput, "sendMode" | "background">,
      /** The schedule this save read, when it left the schedule unchanged. */
      keptSchedule: ScheduledTask["schedule"] | null,
      /** The thread this save unbinds; any other stored thread is kept. */
      unboundThreadId: ThreadId | null,
      webhook: {
        readonly token: string | null;
        readonly secret: string | null;
        readonly secretChanged: boolean;
      },
    ) =>
      sql<{ task_id: string }>`
        INSERT INTO scheduled_tasks (
          task_id,
          title,
          prompt,
          enabled,
          schedule_json,
          project_id,
          thread_id,
          thread_mode,
          send_mode,
          background,
          workspace_strategy_json,
          model_selection_json,
          runtime_mode,
          interaction_mode,
          created_by,
          creation_source,
          owner_subject,
          created_at,
          updated_at,
          next_run_at,
          last_run_at,
          last_run_status,
          last_run_error,
          run_count,
          gate_script,
          webhook_token,
          webhook_secret
        )
        SELECT
          ${task.id},
          ${task.title},
          ${task.prompt},
          ${task.enabled ? 1 : 0},
          ${JSON.stringify(task.schedule)},
          ${task.projectId},
          ${task.threadId},
          ${scheduledTaskMode(task)},
          ${task.sendMode},
          ${task.background === true ? 1 : 0},
          ${JSON.stringify(task.workspaceStrategy)},
          ${JSON.stringify(task.modelSelection)},
          ${task.runtimeMode},
          ${task.interactionMode},
          ${task.createdBy},
          ${task.creationSource},
          ${task.ownerSubject ?? null},
          ${task.createdAt},
          ${task.updatedAt},
          ${task.nextRunAt},
          ${task.lastRunAt},
          ${task.lastRunStatus},
          ${task.lastRunError},
          ${task.runCount},
          ${task.gateScript ?? null},
          ${webhook.token},
          ${webhook.secret}
        WHERE ${requireExisting ? 0 : 1} = 1
           OR EXISTS (SELECT 1 FROM scheduled_tasks WHERE task_id = ${task.id})
        ON CONFLICT (task_id)
        DO UPDATE SET
          title = excluded.title,
          prompt = excluded.prompt,
          enabled = excluded.enabled,
          schedule_json = excluded.schedule_json,
          project_id = excluded.project_id,
          -- A first run may bind the thread while this save is in flight, so a save
          -- without a thread keeps any thread but the one it unbinds.
          thread_id = CASE
            WHEN excluded.thread_mode IN ('new_thread', 'signal') THEN NULL
            WHEN excluded.project_id IS NOT scheduled_tasks.project_id THEN excluded.thread_id
            ELSE COALESCE(excluded.thread_id, NULLIF(scheduled_tasks.thread_id, ${unboundThreadId}))
          END,
          thread_mode = excluded.thread_mode,
          send_mode = COALESCE(${input.sendMode ?? null}, scheduled_tasks.send_mode),
          background = COALESCE(
            ${input.background === undefined ? null : input.background ? 1 : 0},
            scheduled_tasks.background
          ),
          workspace_strategy_json = excluded.workspace_strategy_json,
          model_selection_json = excluded.model_selection_json,
          runtime_mode = excluded.runtime_mode,
          interaction_mode = excluded.interaction_mode,
          gate_script = excluded.gate_script,
          updated_at = excluded.updated_at,
          -- Keep a next_run_at that a finishing run moved during this save, unless
          -- another edit changed the schedule or enabled state meanwhile.
          next_run_at = CASE
            WHEN ${keptSchedule === null ? 0 : 1} = 1
              AND scheduled_tasks.schedule_json IN (
                excluded.schedule_json,
                ${keptSchedule === null ? null : JSON.stringify(keptSchedule)}
              )
              AND scheduled_tasks.enabled = excluded.enabled
            THEN scheduled_tasks.next_run_at
            ELSE excluded.next_run_at
          END,
          -- Only rotate changes a live token, so a save racing a rotation
          -- cannot bring the old URL back.
          webhook_token = CASE
            WHEN excluded.webhook_token IS NULL THEN NULL
            ELSE COALESCE(scheduled_tasks.webhook_token, excluded.webhook_token)
          END,
          webhook_secret = CASE
            WHEN ${webhook.secretChanged ? 1 : 0} = 1 THEN excluded.webhook_secret
            ELSE scheduled_tasks.webhook_secret
          END
        RETURNING task_id
      `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not save schedule task.", { taskId: task.id, cause }),
        ),
        Effect.flatMap((rows) =>
          rows.length > 0
            ? Effect.void
            : taskError("Schedule task not found.", { taskId: task.id }),
        ),
      );

    const deleteRow = (id: ScheduledTaskId) =>
      sql
        .withTransaction(
          sql`DELETE FROM scheduled_task_webhook_deliveries WHERE task_id = ${id}`.pipe(
            Effect.andThen(sql`DELETE FROM scheduled_tasks WHERE task_id = ${id}`),
          ),
        )
        .pipe(
          Effect.mapError((cause) =>
            taskError("Could not delete schedule task.", { taskId: id, cause }),
          ),
        );

    const markRunning = (id: ScheduledTaskId, startedAtIso: string, webhookDeliveryId?: string) =>
      sql<{ task_id: string }>`
        UPDATE scheduled_tasks
        SET updated_at = ${startedAtIso},
            last_run_at = ${startedAtIso},
            last_run_webhook_delivery_id = ${webhookDeliveryId ?? null},
            last_run_status = 'running',
            last_run_error = NULL,
            last_run_queued = 0,
            pending_outcome_thread_id = NULL,
            pending_outcome_message_id = NULL
        WHERE task_id = ${id}
        RETURNING task_id
      `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not mark schedule task as running.", { taskId: id, cause }),
        ),
        Effect.flatMap((rows) =>
          rows.length > 0 ? Effect.void : taskError("Schedule task not found.", { taskId: id }),
        ),
      );

    const markCompleted = (input: {
      readonly id: ScheduledTaskId;
      readonly completedAtIso: string;
      readonly nextRunAtIso: string | null;
      readonly status: "succeeded" | "failed";
      readonly error: string | null;
      /** The thread accepted the message but its turn has not taken it yet. */
      readonly queued: boolean;
      readonly startedAtIso: string;
      readonly disable: boolean;
      readonly pendingOutcome: {
        readonly threadId: ThreadId;
        readonly messageId: MessageId;
      } | null;
    }) =>
      sql`
        UPDATE scheduled_tasks
        SET updated_at = ${input.completedAtIso},
            ${input.disable ? sql`enabled = 0,` : sql``}
            next_run_at = ${input.nextRunAtIso},
            last_run_status = ${input.status},
            last_run_error = ${input.error},
            last_run_queued = ${input.queued ? 1 : 0},
            last_run_thread_id = CASE WHEN background = 1 AND thread_mode = 'new_thread'
              THEN COALESCE(${input.pendingOutcome?.threadId ?? null}, last_run_thread_id) END,
            pending_outcome_thread_id = ${input.pendingOutcome?.threadId ?? null},
            pending_outcome_message_id = ${input.pendingOutcome?.messageId ?? null},
            run_count = run_count + 1
        WHERE task_id = ${input.id}
          AND last_run_status = 'running'
          AND last_run_at = ${input.startedAtIso}
        RETURNING task_id
      `.pipe(
        Effect.map((rows) => rows.length > 0),
        Effect.mapError((cause) =>
          taskError("Could not record schedule task run.", { taskId: input.id, cause }),
        ),
      );

    // Opened with the run, so a crash leaves it behind and an edit during the run can disown it.
    // A webhook delivery that is sent again keeps its row.
    const openOccurrence = (task: ScheduledTask, messageId: MessageId, startedAtIso: string) =>
      scheduledTaskMode(task) === "signal"
        ? Effect.void
        : sql`
            INSERT INTO scheduled_task_occurrences (task_id, occurrence_id, at, reports)
            SELECT task_id, ${messageId}, ${startedAtIso},
              background = 1 AND prompt = ${task.prompt} AND thread_id IS ${task.threadId}
            FROM scheduled_tasks WHERE task_id = ${task.id}
            ON CONFLICT (task_id, occurrence_id) DO UPDATE SET
              at = excluded.at, thread_id = NULL, failure = NULL,
              reports = MIN(reports, excluded.reports)
          `.pipe(Effect.andThen(pruneOccurrences(task.id)));

    const pruneOccurrences = Effect.fnUntraced(function* (taskId: ScheduledTaskId) {
      const removed = yield* sql<{ occurrence_id: MessageId }>`
        DELETE FROM scheduled_task_occurrences
        WHERE task_id = ${taskId} AND occurrence_id IN (
          SELECT occurrence_id FROM (
            SELECT occurrence_id, ROW_NUMBER() OVER (
              PARTITION BY failure IS NULL ORDER BY at DESC, rowid DESC
            ) AS position
            FROM scheduled_task_occurrences WHERE task_id = ${taskId}
          ) WHERE position > ${OCCURRENCE_RETENTION}
        )
        RETURNING occurrence_id
      `;
      yield* Effect.forEach(
        removed,
        ({ occurrence_id }) => FiberMap.remove(outcomeWatches, occurrence_id),
        { discard: true },
      );
    });

    /** Ends an open occurrence: recorded if it failed and reports, gone otherwise. */
    const settleOccurrence = Effect.fn("ScheduledTaskService.settleOccurrence")(function* (
      taskId: ScheduledTaskId,
      messageId: MessageId,
      failure: ScheduledTaskFailure["kind"] | null,
    ) {
      const recorded =
        failure === null
          ? []
          : yield* sql`
              UPDATE scheduled_task_occurrences SET failure = ${failure}
              WHERE task_id = ${taskId} AND occurrence_id = ${messageId}
                AND failure IS NULL AND reports = 1
              RETURNING task_id
            `;
      if (recorded.length > 0) return yield* pruneOccurrences(taskId);
      yield* sql`
        DELETE FROM scheduled_task_occurrences
        WHERE task_id = ${taskId} AND occurrence_id = ${messageId} AND failure IS NULL
      `;
    });

    const setOccurrenceThread = (
      taskId: ScheduledTaskId,
      messageId: MessageId,
      threadId: ThreadId,
    ) => sql`
      UPDATE scheduled_task_occurrences SET thread_id = ${threadId}
      WHERE task_id = ${taskId} AND occurrence_id = ${messageId} AND failure IS NULL
    `;

    /** The task now does other work or reports elsewhere, so its earlier failures are not its own. */
    const disownOccurrences = (taskId: ScheduledTaskId) =>
      sql`DELETE FROM scheduled_task_occurrences WHERE task_id = ${taskId} AND failure IS NOT NULL`.pipe(
        Effect.andThen(
          sql`UPDATE scheduled_task_occurrences SET reports = 0 WHERE task_id = ${taskId}`,
        ),
      );

    /**
     * Settles runs whose dispatch was cut before it was recorded. An accepted receipt proves that
     * the thread has the prompt, so that run's outcome is still open and gets its thread.
     */
    const settleCutDispatches = Effect.fn("ScheduledTaskService.settleCutDispatches")(function* (
      taskId: ScheduledTaskId | null,
    ) {
      const rows = yield* sql<{
        task_id: ScheduledTaskId;
        occurrence_id: MessageId;
        at: string;
        thread_id: ThreadId | null;
      }>`
        SELECT occurrence.task_id, occurrence.occurrence_id, occurrence.at,
          receipt.aggregate_id AS thread_id
        FROM scheduled_task_occurrences occurrence
        LEFT JOIN orchestration_command_receipts receipt ON receipt.status = 'accepted'
          AND receipt.command_id =
            ${RUN_COMMAND_PREFIX} || substr(occurrence.occurrence_id, ${RUN_MESSAGE_PREFIX.length + 1})
        WHERE occurrence.failure IS NULL AND occurrence.thread_id IS NULL
          AND (${taskId} IS NULL OR occurrence.task_id = ${taskId})
      `;
      for (const row of rows) {
        if (row.thread_id === null)
          yield* settleOccurrence(row.task_id, row.occurrence_id, "dispatch");
        else {
          yield* setOccurrenceThread(row.task_id, row.occurrence_id, row.thread_id);
          yield* watchRunOutcome(row.task_id, row.at, row.thread_id, row.occurrence_id);
        }
      }
    });

    // A failure between markRunning and markCompleted must still write a terminal record:
    // runDueTasks skips 'running' rows forever, and the dispatch may already have gone out,
    // so next_run_at must advance. Pending webhook attempts count only with their completion.
    const releaseStuckRun = Effect.fn("ScheduledTaskService.releaseStuckRun")(
      function* (
        task: ScheduledTask,
        startedAtIso: string,
        message: string,
        keepCadence: boolean,
        pendingDeliveryId?: string,
      ) {
        const now = yield* localNow;
        const reread = yield* Effect.result(findTask(task.id));
        if (Result.isSuccess(reread) && reread.success === null) return;
        const source = Result.isSuccess(reread) && reread.success !== null ? reread.success : task;
        yield* sql`
          UPDATE scheduled_tasks
          SET last_run_status = 'failed',
              last_run_error = ${message},
              next_run_at = ${nextRunAfterRun({ ...source, lastRunAt: startedAtIso }, now, keepCadence ? source.nextRunAt : null)},
              updated_at = ${iso(now)},
              run_count = run_count + CASE WHEN EXISTS (
                SELECT 1 FROM scheduled_task_webhook_pending
                WHERE delivery_id = ${pendingDeliveryId ?? null} AND state = 'running'
              ) THEN 0 ELSE 1 END
          WHERE task_id = ${task.id} AND last_run_status = 'running'
        `;
        yield* settleCutDispatches(task.id);
        yield* notifyChanged;
      },
      (effect, task, _startedAtIso, _message, _keepCadence, _pendingDeliveryId) =>
        effect.pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not release stuck schedule task run", {
              taskId: task.id,
              cause,
            }),
          ),
        ),
    );

    // Reads only queued runs (and, for fresh-session tasks, any runs awaiting background work)
    // plus their messages, so the cost per due interval stays bounded regardless of run history.
    const unfinishedOccurrence = Effect.fn("ScheduledTaskService.unfinishedOccurrence")(function* (
      taskId: ScheduledTaskId,
      threadId: ThreadId,
      freshSession: boolean,
    ) {
      const { runs: queuedRuns, providerThreads } = freshSession
        ? yield* threadManagement.getThreadRecords(threadId, ["runs", "providerThreads"], {
            runStatuses: ["queued"],
            providerThreadsWithPendingBackgroundTasksOnly: true,
          })
        : {
            ...(yield* threadManagement.getThreadRecords(threadId, ["runs"], {
              runStatuses: ["queued"],
            })),
            providerThreads: [],
          };
      const queued = queuedRuns.filter((run) => run.status === "queued");
      // A fresh session leaves the previous one alive, so an occurrence still waiting on its
      // background work would resume beside the next one.
      const awaitingRunIds = new Set(
        freshSession
          ? providerThreads.flatMap((providerThread) =>
              (providerThread.pendingBackgroundTasks ?? []).flatMap((task) =>
                task.runId !== undefined && backgroundWorkHoldsCompletion([task])
                  ? [task.runId]
                  : [],
              ),
            )
          : [],
      );
      const awaiting =
        awaitingRunIds.size === 0
          ? []
          : (yield* threadManagement.getThreadRecords(threadId, ["runs"], {
              runIds: [...awaitingRunIds],
            })).runs.filter((run) => awaitingRunIds.has(run.id));
      if (queued.length === 0 && awaiting.length === 0) return null;
      const candidateMessageIds = new Set([...queued, ...awaiting].map((run) => run.userMessageId));
      const { messages } = yield* threadManagement.getThreadRecords(threadId, ["messages"], {
        messageIds: [...candidateMessageIds],
      });
      const taskMessages = new Map(
        messages
          .filter((message) => message.scheduledTaskId === taskId)
          .map((message) => [message.id, message] as const),
      );
      const occurrences = queued
        .filter((run) => taskMessages.has(run.userMessageId))
        .toSorted((left, right) => left.ordinal - right.ordinal);
      const [firstQueued] = occurrences;
      const message = firstQueued && taskMessages.get(firstQueued.userMessageId);
      return occurrences.some((run) => run.queueHeld === true)
        ? { state: "held" as const }
        : firstQueued !== undefined && message !== undefined
          ? { state: "queued" as const, runId: firstQueued.id, message }
          : awaiting.some((run) => taskMessages.has(run.userMessageId))
            ? { state: "awaiting" as const }
            : null;
    });

    // The run already started the thread, so a failed write only costs the binding.
    // A thread deleted before the binding landed already ran its task cleanup, so apply that
    // cleanup here; a later deletion finds the binding. An unconfirmed lookup keeps the binding.
    const bindThread = Effect.fn("ScheduledTaskService.bindThread")(
      function* (task: ScheduledTask, threadId: ThreadId) {
        yield* sql`
          UPDATE scheduled_tasks SET thread_id = ${threadId}
          WHERE task_id = ${task.id} AND created_at = ${task.createdAt}
            AND project_id IS ${task.projectId}
            AND thread_id IS NULL AND thread_mode NOT IN ('new_thread', 'signal')
        `;
        const shell = yield* threadManagement.getThreadShell(threadId);
        if (shell === null || shell.deletedAt != null) yield* deleteForThread(threadId);
      },
      Effect.catchCause((cause) =>
        Effect.logWarning("Could not bind a scheduled task to its first thread.", cause),
      ),
    );

    // A dispatch is recorded once accepted; the turn can still fail, so follow it (from its open
    // occurrence again after a restart). A one-time task whose turn completed at
    // or after its runAt is spent, so it is removed; its thread stays. A paused task always
    // has a NULL next_run_at, so that alone proves nothing. Returns whether the work failed for
    // good, which a run that waits for an automatic resume has not.
    const recordRunOutcome = Effect.fn("ScheduledTaskService.recordRunOutcome")(function* (
      taskId: ScheduledTaskId,
      startedAtIso: string,
      threadId: ThreadId,
      messageId: MessageId,
    ) {
      const finished = sql`
        UPDATE scheduled_tasks
        SET pending_outcome_thread_id = NULL, pending_outcome_message_id = NULL
        WHERE task_id = ${taskId} AND pending_outcome_message_id = ${messageId}
        RETURNING task_id
      `.pipe(Effect.flatMap((rows) => (rows.length > 0 ? notifyChanged : Effect.void)));
      const shell = yield* threadManagement.getThreadShell(threadId);
      if (shell === null) {
        yield* finished;
        return false;
      }
      const thread = { scope: ThreadManagementService.threadAccessScope(shell), threadId };
      const readMessageRunId = threadManagement
        .getScopedThreadRecords(thread, ["messages"], { messageIds: [messageId] })
        .pipe(
          Effect.map(({ messages }) => messages.find((message) => message.id === messageId)?.runId),
        );
      const clearHeldWarning = Effect.gen(function* () {
        const cleared = yield* sql`
          UPDATE scheduled_tasks
          SET last_run_status = 'succeeded', last_run_error = NULL
          WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
            AND pending_outcome_message_id = ${messageId}
            AND last_run_status = 'failed' AND last_run_error = ${HELD_OCCURRENCE_ERROR}
          RETURNING task_id
        `;
        return cleared.length > 0;
      });
      // The task reads as queued while its message waits in a queued run, whichever run that is.
      const markQueued = (queued: boolean) =>
        sql`
          UPDATE scheduled_tasks SET last_run_queued = ${queued ? 1 : 0}
          WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
            AND pending_outcome_message_id = ${messageId}
            AND last_run_queued != ${queued ? 1 : 0}
          RETURNING task_id
        `.pipe(Effect.map((rows) => rows.length > 0));
      // Each wait is bounded, so a message can wait in the queue or a turn for any length of
      // time. Writes to the task name this run, so they stop once a newer one starts. A deleted
      // task ends the watch.
      while (true) {
        const [open] = yield* sql<{ reports: number }>`
          SELECT reports FROM scheduled_task_occurrences
          WHERE task_id = ${taskId} AND occurrence_id = ${messageId} AND failure IS NULL
        `;
        if (open === undefined) return false;
        const afterSequence = yield* threadManagement.getThreadEventSequence(threadId);
        const runId = yield* readMessageRunId;
        if (runId == null) {
          if (yield* markQueued(false)) yield* notifyChanged;
          yield* finished;
          return false;
        }
        const {
          runs: [current],
        } = yield* threadManagement.getScopedThreadRecords(thread, ["runs"], { runIds: [runId] });
        if (current === undefined) {
          yield* finished;
          return false;
        }
        // A declined steer, or one the turn ended without reading, requeues the message as its
        // own run; Send now moves it into the running turn.
        const movedToNewRun = Stream.merge(
          threadManagement.streamStoredEventsFrom({
            threadId,
            afterSequence,
            eventType: "run.created",
          }),
          threadManagement.streamStoredEventsFrom({
            threadId,
            afterSequence,
            eventType: "run.updated",
          }),
        ).pipe(
          Stream.filter(
            ({ event }) =>
              (event.type === "run.created" || event.type === "run.updated") &&
              event.payload.userMessageId === messageId &&
              event.payload.id !== runId,
          ),
          Stream.runHead,
          Effect.as(null),
        );
        const queued = current.status === "queued";
        // A run that already ended is recorded below in one write, so it never reads as
        // succeeded with Queued cleared in between.
        if (!ThreadManagementService.isTerminalRunStatus(current.status)) {
          const changed = yield* markQueued(queued);
          if ((!queued && (yield* clearHeldWarning)) || changed) yield* notifyChanged;
        }
        // waitForThread returns a held run at once, so wait for it to change instead.
        if (queued && current.queueHeld === true) {
          yield* Effect.raceFirst(
            movedToNewRun,
            threadManagement
              .streamStoredEventsFrom({ threadId, afterSequence, eventType: "run.updated" })
              .pipe(
                Stream.filter(
                  ({ event }) => event.type === "run.updated" && event.payload.id === runId,
                ),
                Stream.runHead,
                Effect.as(null),
              ),
          );
          continue;
        }
        const run = yield* Effect.raceFirst(
          threadManagement
            .waitForThread({
              ...thread,
              runId,
              timeoutMs: RUN_OUTCOME_WAIT_MS,
              untilStarted: queued,
            })
            .pipe(Effect.map(({ run }) => run)),
          movedToNewRun,
        );
        if (run === null || queued || !ThreadManagementService.isTerminalRunStatus(run.status)) {
          continue;
        }
        if ((yield* readMessageRunId) !== runId) continue;
        // A message steered into another run's turn is settled only once its delivery is. A
        // late fallback moves it to its own run, which this watch then follows.
        let undelivered = false;
        if (current.userMessageId !== messageId) {
          yield* threadManagement.awaitActiveSteerDelivery(threadId, { messageId, runId });
          const beforeRead = yield* threadManagement.getThreadEventSequence(threadId);
          // The steer's item stays on the run it was sent to, even after a restart continues it.
          const { turnItems: unread } = yield* threadManagement.getScopedThreadRecords(
            thread,
            ["turnItems"],
            {
              turnItemRunIds: [...new Set([runId, run.id])],
              turnItemTypes: ["user_message"],
              turnItemStatuses: ["pending"],
            },
          );
          // Checked after the read: a requeue that lands during it has already moved the message.
          if ((yield* readMessageRunId) !== runId) continue;
          if (unread.some((item) => item.type === "user_message" && item.messageId === messageId)) {
            const unreadSettled = threadManagement
              .streamStoredEventsFrom({
                threadId,
                afterSequence: beforeRead,
                eventType: "turn-item.updated",
              })
              .pipe(
                Stream.filter(
                  ({ event }) =>
                    event.type === "turn-item.updated" &&
                    event.payload.type === "user_message" &&
                    event.payload.messageId === messageId &&
                    event.payload.status !== "pending",
                ),
                Stream.runHead,
                Effect.as(null),
              );
            // The delivery and checkpoint have settled. Allow the terminal reaction to commit
            // a follow-up without watching an orphaned pending item forever.
            const settled = yield* Effect.raceFirst(movedToNewRun, unreadSettled).pipe(
              Effect.timeoutOption("30 seconds"),
            );
            if (Option.isSome(settled) || (yield* readMessageRunId) !== runId) continue;
            undelivered = true;
          }
        }
        if (run.status === "completed" && !undelivered) {
          const cleared = yield* clearHeldWarning;
          const unqueued = yield* markQueued(false);
          const removed = yield* sql`
            DELETE FROM scheduled_tasks
            WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
              AND pending_outcome_message_id = ${messageId}
              AND last_run_status = 'succeeded' AND next_run_at IS NULL
              AND json_extract(schedule_json, '$.type') = 'once'
              AND julianday(last_run_at) >= julianday(json_extract(schedule_json, '$.runAt'))
            RETURNING task_id
          `;
          if (cleared || unqueued || removed.length > 0) yield* notifyChanged;
          yield* finished;
          return false;
        }
        // A cancelled queued run never delivered its message, so it fails like any other end.
        // Only the run's failed errors feed latestRootProviderFailure; a long-lived task
        // thread holds tens of thousands of items.
        const { turnItems } = yield* threadManagement.getScopedThreadRecords(
          thread,
          ["turnItems"],
          { turnItemRunId: run.id, turnItemTypes: ["error"], turnItemStatuses: ["failed"] },
        );
        const error =
          latestRootProviderFailure(run, turnItems)?.message ??
          (run.status === "completed"
            ? "The turn ended without reading this prompt."
            : UNSUCCESSFUL_RUN_ERRORS[run.status]);
        // Clears Queued in the same write, so no read sees the run as succeeded meanwhile.
        const updated = yield* sql`
          UPDATE scheduled_tasks
          SET last_run_status = 'failed', last_run_error = ${error}, last_run_queued = 0
          WHERE task_id = ${taskId} AND last_run_at = ${startedAtIso}
            AND pending_outcome_message_id = ${messageId}
            AND (last_run_status = 'succeeded'
              OR (last_run_status = 'failed' AND last_run_error = ${HELD_OCCURRENCE_ERROR}))
          RETURNING task_id
        `;
        if (updated.length > 0 || (yield* markQueued(false))) yield* notifyChanged;
        yield* finished;
        return (
          open.reports === 1 &&
          (run.status === "completed" || (yield* awaitRunFailure(thread, run)))
        );
      }
    });

    const watchRunOutcome = (
      taskId: ScheduledTaskId,
      startedAtIso: string,
      threadId: ThreadId,
      messageId: MessageId,
    ) =>
      recordRunOutcome(taskId, startedAtIso, threadId, messageId).pipe(
        Effect.flatMap((failed) =>
          settleOccurrence(taskId, messageId, failed ? "failed" : null).pipe(
            Effect.andThen(failed ? notifyChanged : Effect.void),
          ),
        ),
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not record scheduled run outcome", { taskId, cause }),
        ),
        FiberMap.run(outcomeWatches, messageId),
        Effect.asVoid,
      );

    // Passed: exit 0. Skipped: any other exit. A string: the command could not finish.
    const checkGate = Effect.fn("ScheduledTaskService.checkGate")(function* (
      task: ScheduledTask,
      script: string,
    ) {
      if (Option.isNone(processRunner)) return "Gate scripts cannot run on this server.";
      // A bound run works in its thread's folder, whatever strategy the task saved.
      const thread =
        task.threadId === null
          ? null
          : yield* threadManagement
              .getThreadShell(ThreadId.make(task.threadId))
              .pipe(Effect.orElseSucceed(() => null));
      if (task.threadId !== null && thread === null) {
        return "Could not find the thread for the gate script.";
      }
      const [project] = yield* sql<{ readonly workspace_root: string }>`
        SELECT workspace_root FROM projection_projects
        WHERE project_id = ${thread?.projectId ?? task.projectId} AND deleted_at IS NULL
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => []),
      );
      const root = project?.workspace_root;
      const worktreePath =
        thread !== null
          ? thread.worktreePath
          : task.workspaceStrategy.type === "existing_worktree"
            ? task.workspaceStrategy.worktreePath
            : null;
      const cwd = worktreePath ?? thread?.workspaceRoot ?? root;
      if (cwd === undefined) return "Could not find the project folder for the gate script.";
      const shell = (yield* HostProcess.isWindows) ? "cmd.exe" : "/bin/sh";
      const runIn = (folder: string) =>
        processRunner.value.run({
          command: shell,
          args: [script],
          shell: true,
          cwd: folder,
          timeout: GATE_TIMEOUT,
          timeoutBehavior: "timedOutResult",
          maxOutputBytes: 4096,
          outputMode: "truncate",
        });
      const result = yield* runIn(cwd).pipe(
        // Storage cleanup removes a thread's worktree but keeps its path; only the run recreates it.
        Effect.catchTags({
          ProcessSpawnError: (error) =>
            thread !== null && root !== undefined && root !== cwd
              ? runIn(root)
              : Effect.fail(error),
        }),
        Effect.result,
      );
      if (Result.isFailure(result)) return `Gate script could not run: ${result.failure.message}`;
      if (result.success.timedOut) return `Gate script timed out after ${GATE_TIMEOUT}.`;
      return result.success.code === 0 ? "passed" : "skipped";
    });

    const runTask = Effect.fn("ScheduledTaskService.runTask")(function* (
      task: ScheduledTask,
      trigger: "scheduled" | "manual" | "webhook",
      webhook?: {
        readonly deliveryId: string;
        readonly prompt: string;
        readonly dispatched: Ref.Ref<boolean>;
      },
      slot?: DateTime.DateTime,
    ) {
      // Read before reserving: nothing between the reservation and its release may fail.
      const startedAt = yield* localNow;
      const startedAtIso = iso(startedAt);
      const run = Effect.gen(function* () {
        // Re-read stale poll snapshots so deleted, paused or postponed tasks cannot fire.
        const found = yield* findTaskWithOutcome(task.id);
        if (found === null) {
          if (webhook !== undefined) {
            return yield* new WebhookDeliverySkipped({
              reason: "The task was deleted before this delivery ran.",
            });
          }
          if (trigger !== "scheduled") {
            return yield* taskError("Schedule task not found.", { taskId: task.id });
          }
          return { task, threadId: null, dispatchFailed: false };
        }
        const { task: active, pendingMessageId } = found;
        if (
          webhook !== undefined &&
          (yield* sql`SELECT 1 FROM scheduled_task_webhook_pending WHERE delivery_id = ${webhook.deliveryId} AND state = 'completed'`.pipe(
            NodeSqliteClient.readOnly,
          )).length > 0
        )
          return {
            task: { ...active, lastRunStatus: "succeeded" as const },
            threadId: null,
            dispatchFailed: false,
          };
        const parsedNextRunAt =
          active.nextRunAt === null ? Option.none() : DateTime.make(active.nextRunAt);
        if (
          trigger === "scheduled" &&
          (!active.enabled ||
            Option.isNone(parsedNextRunAt) ||
            DateTime.toEpochMillis(parsedNextRunAt.value) > DateTime.toEpochMillis(startedAt) ||
            // The clock can step back after the poll picked a later slot for a missed one.
            (slot !== undefined &&
              DateTime.toEpochMillis(slot) > DateTime.toEpochMillis(startedAt)))
        ) {
          return { task: active, threadId: null, dispatchFailed: false };
        }
        // A thread that stays busy would otherwise collect one copy of the
        // prompt per interval. A failed read falls through to the normal send.
        const checksQueuedRun =
          trigger === "scheduled" && active.schedule.type !== "once" && active.threadId !== null;
        if (checksQueuedRun && active.threadId !== null) {
          const threadId = ThreadId.make(active.threadId);
          // A promoted message has left the queue. Check delivery first so a declined steer
          // that moves back to the queue is covered by the lookup below.
          if (
            pendingMessageId !== null &&
            scheduledTaskEffectiveSendMode(active) === "auto" &&
            (yield* threadManagement.hasUnreadSteer(threadId, pendingMessageId).pipe(
              Effect.mapError((cause) =>
                taskError("Could not check scheduled steer delivery.", {
                  taskId: active.id,
                  cause,
                }),
              ),
            ))
          ) {
            yield* rescheduleMissedRun(active, startedAt, "previous steer still unread");
            return { task: active, threadId: null, dispatchFailed: false };
          }
          const occurrence = yield* unfinishedOccurrence(
            active.id,
            threadId,
            scheduledTaskMode(active) === "fresh_session",
          ).pipe(Effect.orElseSucceed(() => null));
          if (occurrence !== null) {
            const promotes =
              occurrence.state === "queued" &&
              scheduledTaskThreadMode(active) === "continue" &&
              active.sendMode === "auto" &&
              !isSlashCommand(occurrence.message);
            // A pause or edit during the lookup wins over promoting the waiting copy.
            if (promotes && (yield* findTask(active.id))?.updatedAt !== active.updatedAt) {
              return { task: active, threadId: null, dispatchFailed: false };
            }
            // A steering task sends the waiting copy now instead of adding a second one.
            const steered =
              promotes &&
              (yield* threadManagement
                .steerQueuedRun({
                  threadId,
                  commandId: CommandId.make(
                    `scheduled-task-steer-queued:${occurrence.runId}:${startedAtIso}`,
                  ),
                  queuedRunId: occurrence.runId,
                })
                .pipe(
                  Effect.catch((error) =>
                    Effect.logWarning("Could not steer queued scheduled task", {
                      taskId: active.id,
                      queuedRunId: occurrence.runId,
                      reason: error._tag,
                    }).pipe(Effect.as(false)),
                  ),
                ));
            yield* rescheduleMissedRun(
              active,
              startedAt,
              steered
                ? "previous occurrence steered into the running turn"
                : occurrence.state === "awaiting"
                  ? "previous occurrence still awaiting background work"
                  : "previous occurrence still queued",
              occurrence.state === "held" ? HELD_OCCURRENCE_ERROR : undefined,
            );
            return { task: active, threadId: null, dispatchFailed: false };
          }
        }
        // Run now and webhook deliveries are explicit requests, so only timed runs check first.
        if (trigger === "scheduled" && active.gateScript !== undefined) {
          const gate = yield* checkGate(active, active.gateScript);
          if (gate !== "passed") {
            yield* rescheduleMissedRun(
              active,
              // A clock step back during the gate must not offer the skipped slot again.
              DateTime.max(startedAt, yield* localNow),
              "gate script did not pass",
              gate === "skipped" ? undefined : gate,
              gate === "skipped" ? undefined : "dispatch",
            );
            return { task: active, threadId: null, dispatchFailed: false };
          }
        }
        // A pause or edit while the checks above awaited wins; the next poll reads the saved task.
        if (
          (checksQueuedRun || (trigger === "scheduled" && active.gateScript !== undefined)) &&
          (yield* findTask(active.id))?.updatedAt !== active.updatedAt
        ) {
          return { task: active, threadId: null, dispatchFailed: false };
        }
        // Reject queued deliveries after pause, same-id recreation or trigger changes.
        if (webhook !== undefined) {
          const reason =
            active.createdAt !== task.createdAt
              ? "The task was replaced before this delivery ran."
              : active.schedule.type !== "webhook"
                ? "The task's trigger changed before this delivery ran."
                : webhookPolicyBlock !== undefined
                  ? webhookPolicyBlock
                  : !active.enabled
                    ? "The task was paused before this delivery ran."
                    : null;
          if (reason !== null) return yield* new WebhookDeliverySkipped({ reason });
        }

        const fireKey =
          webhook === undefined
            ? directRunFireKey(active.id, startedAt, trigger)
            : `${active.id}:webhook:${webhook.deliveryId}`;
        const commandId = CommandId.make(`${RUN_COMMAND_PREFIX}${fireKey}`);
        const messageId = MessageId.make(`${RUN_MESSAGE_PREFIX}${fireKey}`);

        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              yield* markRunning(active.id, startedAtIso, webhook?.deliveryId);
              yield* openOccurrence(active, messageId, startedAtIso);
              // Recovery must distinguish this delivery from other windows waiting on the same task.
              if (webhook !== undefined)
                yield* sql`UPDATE scheduled_task_webhook_pending SET state = 'running' WHERE delivery_id = ${webhook.deliveryId}`;
            }),
          )
          .pipe(
            Effect.mapError((cause) =>
              isScheduledTaskError(cause)
                ? cause
                : taskError("Could not start schedule task run.", { taskId: task.id, cause }),
            ),
          );

        yield* notifyChanged;

        const prompt = webhook?.prompt ?? active.prompt;
        const threadMode = scheduledTaskMode(active);

        const boundThreadId = active.threadId === null ? null : ThreadId.make(active.threadId);

        const sendBound = (threadId: ThreadId) =>
          threadManagement.sendToThread({
            scope: { person: active.ownerSubject ?? null, purpose: "control" },
            commandId,
            threadId,
            messageId,
            scheduledTaskId: active.id,
            text: prompt,
            attachments: [],
            // The orchestrator queues a steer-or-start prompt that would not join the running turn as is.
            mode: scheduledTaskEffectiveSendMode(active),
            ...(threadMode === "fresh_session" ? { freshContext: true } : {}),
            ...(active.background ? { background: true } : {}),
            createdBy: active.createdBy,
            creationSource: active.creationSource,
            ...(active.ownerSubject == null ? {} : { personSubject: active.ownerSubject }),
          });

        // Capture defects and interrupts too so dispatch failures still reach markCompleted.
        const result =
          threadMode === "signal"
            ? Exit.succeed({ threadId: null, queued: false })
            : boundThreadId === null
              ? yield* Effect.exit(
                  resolveWorkspaceStrategy(active.projectId, active.workspaceStrategy).pipe(
                    Effect.flatMap((workspaceStrategy) =>
                      threadLaunch.launch({
                        commandId,
                        projectId: active.projectId,
                        title: active.title,
                        titleRenamed: true,
                        modelSelection:
                          "complexity" in active.modelSelection
                            ? { complexity: active.modelSelection.complexity }
                            : active.modelSelection,
                        admission: "scheduled",
                        ...(active.background ? { background: true } : {}),
                        runtimeMode: active.runtimeMode,
                        interactionMode: active.interactionMode,
                        workspaceStrategy,
                        initialMessage: {
                          messageId,
                          scheduledTaskId: active.id,
                          text: prompt,
                          attachments: [],
                        },
                        createdBy: active.createdBy,
                        creationSource: active.creationSource,
                        ...(active.ownerSubject == null
                          ? {}
                          : { personSubject: active.ownerSubject }),
                      }),
                    ),
                    Effect.map((launched) => launched.threadId),
                    Effect.tap((threadId) =>
                      threadMode === "new_thread" ? Effect.void : bindThread(active, threadId),
                    ),
                    Effect.map((threadId) => ({ threadId, queued: false })),
                  ),
                )
              : yield* Effect.exit(
                  // The stored selection only seeds fresh threads. A bound run
                  // follows the thread's current provider, so it passes none.
                  sendBound(boundThreadId).pipe(
                    Effect.map((sent) => ({
                      threadId: boundThreadId,
                      queued: sent.delivery === "queued",
                    })),
                  ),
                );

        const runSucceeded = result._tag === "Success";
        if (webhook !== undefined && runSucceeded) yield* Ref.set(webhook.dispatched, true);
        const completedAt = yield* localNow;
        const lastRunStatus = runSucceeded ? ("succeeded" as const) : ("failed" as const);
        const lastRunError = runSucceeded ? null : dispatchErrorMessage(result.cause);
        const threadId = runSucceeded ? result.value.threadId : null;
        const lastRunQueued = runSucceeded && result.value.queued;
        const moved = result._tag === "Failure" && threadMovedAway(result.cause);
        // One transaction, so an edit cannot land between reading the schedule and
        // writing the next run computed from it.
        const record = Effect.gen(function* () {
          const [row] = yield* getRows(task.id);
          const current = row === undefined ? null : yield* decodeRow(row, origin);
          const scheduleSource = current ?? task;
          // An unscheduled run starts a fresh interval, unless an edit during dispatch saved a new slot.
          const keepIntervalSlot =
            trigger === "scheduled" || !isSameSchedule(active.schedule, scheduleSource.schedule);
          // A save that pointed the task at another thread mid-run is not refused by this move.
          const movedOff = moved && scheduleSource.threadId === active.threadId;
          const completed: ScheduledTask = {
            ...scheduleSource,
            enabled: scheduleSource.enabled && !movedOff,
            updatedAt: iso(completedAt),
            lastRunAt: startedAtIso,
            nextRunAt: movedOff
              ? null
              : nextRunAfterRun(
                  { ...scheduleSource, lastRunAt: startedAtIso },
                  completedAt,
                  keepIntervalSlot ? scheduleSource.nextRunAt : null,
                ),
            lastRunStatus,
            lastRunError,
            lastRunQueued,
            lastRunInProgress: threadId !== null,
            runCount: scheduleSource.runCount + 1,
          };
          if (current === null) return { recorded: completed, written: false };
          // startedAtIso in the guard ensures this writes only to the row this
          // run marked as running — a task deleted mid-run and recreated with
          // the same id (idempotent commandId replay) must not be stamped.
          const completion = markCompleted({
            id: task.id,
            completedAtIso: completed.updatedAt,
            nextRunAtIso: completed.nextRunAt,
            status: lastRunStatus,
            error: lastRunError,
            queued: lastRunQueued,
            startedAtIso,
            disable: movedOff,
            pendingOutcome: threadId === null ? null : { threadId, messageId },
          });
          let written = false;
          if (webhook === undefined) written = yield* completion;
          else {
            const pending =
              yield* sql`SELECT 1 FROM scheduled_task_webhook_pending WHERE delivery_id = ${webhook.deliveryId}`;
            if (pending.length === 0) written = yield* completion;
            else {
              const counted =
                yield* sql`UPDATE scheduled_task_webhook_pending SET state = ${runSucceeded ? "completed" : "failed"}
                WHERE delivery_id = ${webhook.deliveryId} AND state NOT IN ('completed', 'failed') RETURNING delivery_id`;
              if (counted.length > 0) written = yield* completion;
            }
          }
          if (written && threadId !== null)
            yield* setOccurrenceThread(task.id, messageId, threadId);
          else if (written && !runSucceeded)
            yield* settleOccurrence(task.id, messageId, "dispatch");
          // A row recreated mid-run is not this run's, so report what is stored.
          return { recorded: written ? completed : current, written };
        });
        const { recorded, written } = yield* sql
          .withTransaction(record)
          .pipe(
            Effect.mapError((cause) =>
              isScheduledTaskError(cause)
                ? cause
                : taskError(
                    webhook === undefined
                      ? "Could not record schedule task run."
                      : "Could not record webhook completion.",
                    { taskId: task.id, cause },
                  ),
            ),
          );
        if (written) yield* notifyChanged;
        if (written && threadId !== null) {
          yield* watchRunOutcome(active.id, startedAtIso, threadId, messageId);
        }
        // The stored row can belong to a replacement, so report this dispatch separately.
        return { task: recorded, threadId, dispatchFailed: !runSucceeded };
      }).pipe(
        Effect.onError((cause) =>
          releaseStuckRun(
            task,
            startedAtIso,
            errorMessage(cause),
            trigger === "scheduled",
            webhook?.deliveryId,
          ),
        ),
      );

      // Reserve and release as one bracket so an interrupt cannot leave the task marked busy.
      return yield* Effect.acquireUseRelease(
        Ref.modify(activeRuns, (active) => {
          if (active.has(task.id)) return [false, active] as const;
          const next = new Set(active);
          next.add(task.id);
          return [true, next] as const;
        }),
        (reserved) =>
          reserved
            ? run
            : trigger !== "scheduled"
              ? Effect.fail(taskError("Schedule task is already running.", { taskId: task.id }))
              : Effect.succeed({ task, threadId: null, dispatchFailed: false }),
        (reserved) =>
          reserved
            ? Ref.update(activeRuns, (active) => {
                const next = new Set(active);
                next.delete(task.id);
                return next;
              })
            : Effect.void,
      );
    });

    const rescheduleMissedRun = Effect.fn("ScheduledTaskService.rescheduleMissedRun")(function* (
      task: ScheduledTask,
      now: DateTime.DateTime,
      reason = "missed",
      runError?: string,
      failure?: ScheduledTaskFailure["kind"],
    ) {
      const next = nextRunAt(task, now, task.nextRunAt);
      yield* Effect.logInfo("Skipping schedule task run", {
        taskId: task.id,
        reason,
        missedRunAt: task.nextRunAt,
        rescheduledTo: next,
      });
      // `task` can be a stale batch snapshot; a run or edit since then already moved the row on.
      const reschedule = sql`
        UPDATE scheduled_tasks
        SET next_run_at = ${next},
            updated_at = ${iso(now)}
            ${
              runError === undefined
                ? sql``
                : sql`, last_run_status = CASE
                    WHEN last_run_status IS ${task.lastRunStatus} AND last_run_error IS ${task.lastRunError}
                    THEN 'failed' ELSE last_run_status END,
                  last_run_error = CASE
                    WHEN last_run_status IS ${task.lastRunStatus} AND last_run_error IS ${task.lastRunError}
                    THEN ${runError} ELSE last_run_error END`
            }
        WHERE task_id = ${task.id}
          AND next_run_at IS ${task.nextRunAt}
          AND last_run_at IS ${task.lastRunAt}
          AND updated_at = ${task.updatedAt}
        RETURNING task_id
      `;
      const updated = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const rows = yield* reschedule;
            if (rows.length > 0 && failure !== undefined) yield* trackSlotFailure(task, failure);
            return rows;
          }),
        )
        .pipe(
          Effect.mapError((cause) =>
            taskError("Could not reschedule missed schedule task run.", { taskId: task.id, cause }),
          ),
        );
      if (updated.length > 0) yield* notifyChanged;
    });

    /** The slot `task` was due for never started. */
    const trackSlotFailure = (task: ScheduledTask, failure: ScheduledTaskFailure["kind"]) =>
      sql`
        INSERT INTO scheduled_task_occurrences (task_id, occurrence_id, at, reports, failure)
        SELECT task_id, ${`slot:${task.nextRunAt}`}, ${task.nextRunAt}, 1, ${failure}
        FROM scheduled_tasks WHERE task_id = ${task.id} AND background = 1
        ON CONFLICT DO NOTHING
      `.pipe(Effect.andThen(pruneOccurrences(task.id)));

    /** A slot missed just before one the server is back in time for, which then runs as usual. */
    const trackOvertakenSlot = Effect.fn("ScheduledTaskService.trackOvertakenSlot")(function* (
      task: ScheduledTask,
    ) {
      // `task` can be a stale batch snapshot; a pause or edit since then wins.
      const current = yield* findTask(task.id);
      if (current?.updatedAt === task.updatedAt && current.nextRunAt === task.nextRunAt)
        yield* trackSlotFailure(task, "missed");
    });

    const runDueTasks = Effect.fn("ScheduledTaskService.runDueTasks", { attributes: routineSpan })(
      function* () {
        const nowMs = yield* Clock.currentTimeMillis;
        if (yield* dueTasks.isIdle(nowMs)) return;
        const now = DateTime.setZone(DateTime.makeUnsafe(nowMs), DateTime.zoneMakeLocal());
        const readVersion = yield* dueTasks.version;
        const [next] = yield* sql<{ next_run_at: string | null }>`
        SELECT MIN(next_run_at) AS next_run_at FROM scheduled_tasks
        WHERE enabled = 1 AND next_run_at IS NOT NULL AND last_run_status <> 'running'
      `.pipe(
          NodeSqliteClient.readOnly,
          Effect.mapError((cause) => taskError("Could not list schedule tasks.", { cause })),
        );
        // Compare as text like listDueTasks: expanded years (`+011533-…`) sort first but parse far ahead.
        const nextRunAt = next?.next_run_at ?? null;
        if (nextRunAt === null || nextRunAt > iso(now)) {
          const nextDueAt =
            nextRunAt === null
              ? Option.some(Infinity)
              : DateTime.make(nextRunAt).pipe(Option.map(DateTime.toEpochMillis));
          if (Option.isSome(nextDueAt) && nextDueAt.value > nowMs) {
            yield* dueTasks.record(readVersion, nextDueAt.value, nowMs);
          }
          return;
        }
        const tasks = yield* listDueTasks(now).pipe(
          Effect.mapError((cause) => taskError("Could not list schedule tasks.", { cause })),
        );
        const storageReason = yield* admission.blockedReason;
        if (storageReason !== null) {
          let changed = false;
          for (const task of tasks) {
            const rows =
              yield* sql`UPDATE scheduled_tasks SET last_run_error = ${storageReason} WHERE task_id = ${task.id} AND last_run_error IS NOT ${storageReason} RETURNING task_id`;
            changed ||= rows.length > 0;
          }
          if (changed) yield* notifyChanged;
          return;
        }
        const due = tasks.flatMap((task) =>
          task.nextRunAt === null ? [] : [{ task, dueAt: DateTime.makeUnsafe(task.nextRunAt) }],
        );
        yield* Effect.forEach(
          due,
          ({ task, dueAt }) =>
            Effect.suspend(() => {
              // A missed slot does not skip a later one the server is back in time for.
              const missed =
                isMissedFixedTimeRun(task.schedule, dueAt, now) &&
                !task.lastRunError?.startsWith("Automatic work is waiting");
              const slot = missed ? currentFixedTimeSlot(task.schedule, now) : dueAt;
              if (slot === null)
                return rescheduleMissedRun(
                  task,
                  now,
                  "missed",
                  "Missed a scheduled run because the server was not running at that time.",
                  "missed",
                );
              const run = runTask(task, "scheduled", undefined, slot);
              return missed ? trackOvertakenSlot(task).pipe(Effect.andThen(run)) : run;
            }).pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Scheduled task run failed", { taskId: task.id, cause }),
              ),
              // Not awaited: a dispatch that never returns would hold the scheduler's
              // permit and stop every other task. activeRuns keeps a task to one run.
              Effect.forkIn(serviceScope, { startImmediately: true }),
            ),
          { discard: true },
        );
      },
    );

    // Recover crash-left running rows that the due-task filter would otherwise skip forever.
    yield* Effect.gen(function* () {
      const rows = yield* selectAllRows();
      const stuck = rows.filter((row) => row.last_run_status === "running");
      if (stuck.length === 0) return;
      const now = yield* localNow;
      yield* Effect.forEach(
        stuck,
        (row) =>
          Effect.gen(function* () {
            const decoded = yield* Effect.result(decodeRow(row));
            if (Result.isSuccess(decoded)) {
              const task = decoded.success;
              const startedAt =
                task.lastRunAt === null ? Option.none() : DateTime.make(task.lastRunAt);
              // A clock step back across the interrupted slot must not hide it from the receipt check.
              const recoveryTime = Option.isSome(startedAt)
                ? DateTime.max(DateTime.setZone(startedAt.value, now.zone), now)
                : now;
              const slot = task.enabled ? currentFixedTimeSlot(task.schedule, recoveryTime) : null;
              const scheduledNext =
                task.nextRunAt === null ? Option.none() : DateTime.make(task.nextRunAt);
              // A slot still on time that came after the interrupted run started was never sent,
              // unless an edit or re-enable during the run already saved a later occurrence. A
              // stored time between the two (another host zone's today) still means today's slot.
              const laterOccurrence =
                slot === null ? null : nextScheduledRunAt(task.schedule, slot);
              const next =
                slot !== null &&
                Option.isSome(startedAt) &&
                DateTime.toEpochMillis(startedAt.value) < DateTime.toEpochMillis(slot) &&
                !(
                  laterOccurrence !== null &&
                  Option.isSome(scheduledNext) &&
                  DateTime.toEpochMillis(scheduledNext.value) >=
                    DateTime.toEpochMillis(laterOccurrence)
                )
                  ? iso(slot)
                  : nextRunAfterRun(task, now);
              const hasIntervalSlot =
                task.enabled && task.schedule.type === "interval" && Option.isSome(scheduledNext);
              // A one-time run, a still-due fixed-time slot inside its grace period, or an interval
              // run that was due when it started (not a Run now ahead of it) commits its dispatch
              // with an accepted receipt; without one, run it again.
              const retryAt =
                next === null && task.enabled && task.schedule.type === "once"
                  ? DateTime.make(task.schedule.runAt)
                  : slot !== null &&
                      Option.isSome(startedAt) &&
                      DateTime.toEpochMillis(startedAt.value) >= DateTime.toEpochMillis(slot) &&
                      Option.isSome(scheduledNext) &&
                      DateTime.toEpochMillis(scheduledNext.value) <= DateTime.toEpochMillis(slot)
                    ? Option.some(slot)
                    : hasIntervalSlot &&
                        Option.isSome(startedAt) &&
                        DateTime.toEpochMillis(scheduledNext.value) <=
                          DateTime.toEpochMillis(startedAt.value)
                      ? scheduledNext
                      : Option.none();
              // An edit during dispatch can move the interval slot into the future. Its receipt
              // still determines cadence even though that slot cannot be retried.
              const accepted =
                (Option.isSome(retryAt) || hasIntervalSlot) &&
                Option.isSome(startedAt) &&
                (yield* sql<{ readonly command_id: string }>`
                  SELECT command_id FROM orchestration_command_receipts
                  WHERE status = 'accepted' AND command_id IN ${sql.in(
                    ["scheduled", "manual"].map(
                      (trigger) =>
                        `scheduled-task:${directRunFireKey(task.id, startedAt.value, trigger)}`,
                    ),
                  )}
                `.pipe(
                  NodeSqliteClient.readOnly,
                  Effect.map((rows) => rows.map((row) => row.command_id)),
                  Effect.orElseSucceed(() => false as const),
                ));
              const retry = Option.isSome(retryAt) && accepted !== false && accepted.length === 0;
              // A dispatched scheduled run keeps the cadence of its slot, as when it finishes.
              const keepCadence =
                accepted !== false && accepted.some((id) => id.endsWith(":scheduled"));
              yield* sql`
                UPDATE scheduled_tasks
                SET last_run_status = 'failed',
                    last_run_error = 'Run was interrupted by a server restart.',
                    next_run_at = ${retry ? iso(retryAt.value) : keepCadence ? nextRunAfterRun(task, now, task.nextRunAt) : next},
                    updated_at = ${iso(now)},
                    run_count = run_count + CASE WHEN ${retry ? 1 : 0} = 1 THEN 0 WHEN EXISTS (
                      SELECT 1 FROM scheduled_task_webhook_pending
                      WHERE task_id IS ${row.task_id} AND state = 'running'
                        AND delivery_id = scheduled_tasks.last_run_webhook_delivery_id
                    ) THEN 0 ELSE 1 END
                WHERE task_id IS ${row.task_id} AND last_run_status = 'running'
              `;
              // It was never sent and runs again as a new occurrence.
              if (retry)
                yield* sql`
                  DELETE FROM scheduled_task_occurrences
                  WHERE task_id = ${row.task_id} AND failure IS NULL AND thread_id IS NULL
                `;
              return;
            }
            yield* Effect.logWarning(
              "Recovering undecodable schedule task row without rescheduling",
              { taskId: row.task_id, cause: decoded.failure },
            );
            yield* sql`
              UPDATE scheduled_tasks
              SET last_run_status = 'failed',
                  last_run_error = 'Run was interrupted by a server restart.',
                  updated_at = ${iso(now)},
                  run_count = run_count + CASE WHEN EXISTS (
                    SELECT 1 FROM scheduled_task_webhook_pending
                    WHERE task_id IS ${row.task_id} AND state = 'running'
                        AND delivery_id = scheduled_tasks.last_run_webhook_delivery_id
                  ) THEN 0 ELSE 1 END
              WHERE task_id IS ${row.task_id} AND last_run_status = 'running'
            `;
          }),
        { concurrency: 1, discard: true },
      );
      yield* notifyChanged;
    }).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not reset interrupted schedule task runs", { cause }),
      ),
    );

    // Resume outcome watches for turns a restart left unfinished.
    yield* sql<{
      task_id: ScheduledTaskId;
      at: string;
      thread_id: ThreadId;
      occurrence_id: MessageId;
    }>`
      SELECT task_id, at, thread_id, occurrence_id FROM scheduled_task_occurrences
      WHERE failure IS NULL AND thread_id IS NOT NULL
    `.pipe(
      Effect.flatMap((rows) =>
        Effect.forEach(
          rows,
          (row) => watchRunOutcome(row.task_id, row.at, row.thread_id, row.occurrence_id),
          { discard: true },
        ),
      ),
      Effect.catch((cause) =>
        Effect.logWarning("Could not resume scheduled run outcome watches", { cause }),
      ),
    );

    // A claimed webhook delivery is sent again under the same message, so its occurrence reopens.
    yield* sql`
      DELETE FROM scheduled_task_occurrences
      WHERE failure IS NULL AND thread_id IS NULL AND occurrence_id IN (
        SELECT ${RUN_MESSAGE_PREFIX} || task_id || ':webhook:' || delivery_id
        FROM scheduled_task_webhook_pending WHERE state = 'running'
      )
    `.pipe(
      Effect.andThen(settleCutDispatches(null)),
      Effect.catch((cause) =>
        Effect.logWarning("Could not settle interrupted schedule task dispatches", { cause }),
      ),
    );

    yield* scheduler.register("scheduled-tasks", runDueTasks());

    const withFailures = Effect.fnUntraced(function* (tasks: ReadonlyArray<ScheduledTask>) {
      const rows = yield* sql<{
        task_id: string;
        at: string;
        thread_id: ThreadId | null;
        failure: ScheduledTaskFailure["kind"];
      }>`
        SELECT task_id, at, thread_id, failure FROM scheduled_task_occurrences
        WHERE failure IS NOT NULL ORDER BY at DESC, rowid DESC
      `.pipe(NodeSqliteClient.readOnly);
      const byTask = Map.groupBy(rows, (row) => row.task_id);
      return tasks.map((task) => ({
        ...task,
        failures: (byTask.get(task.id) ?? []).map(({ at, thread_id, failure }) => ({
          at,
          threadId: thread_id,
          kind: failure,
        })),
      }));
    });

    const list: ScheduledTaskService["Service"]["list"] = (options) =>
      listRows().pipe(
        Effect.flatMap((tasks) =>
          options?.includeFailures === true ? withFailures(tasks) : Effect.succeed(tasks),
        ),
        Effect.map((tasks) => ({
          tasks: options?.includeSignals
            ? tasks
            : tasks.filter((task) => task.threadMode !== "signal"),
          timeZone: DateTime.zoneToString(DateTime.zoneMakeLocal()),
        })),
        Effect.mapError((cause) => taskError("Could not list schedule tasks.", { cause })),
      );

    const subscribeList: ScheduledTaskService["Service"]["subscribeList"] = (options) =>
      Stream.unwrap(
        Effect.gen(function* () {
          // Subscribe before reading to buffer concurrent changes.
          const subscription = yield* PubSub.subscribe(changesPubSub);
          return Stream.concat(
            Stream.fromEffect(list(options)),
            Stream.fromSubscription(subscription).pipe(Stream.mapEffect(() => list(options))),
          );
        }),
      );

    const requireDestinationThread = Effect.fn("ScheduledTaskService.requireDestinationThread")(
      function* (threadId: ThreadId, person: string | null, taskId: ScheduledTaskId) {
        const thread = yield* threadManagement
          .getThreadShell(threadId)
          .pipe(
            Effect.mapError((cause) =>
              taskError("Could not read the destination thread.", { taskId, cause }),
            ),
          );
        if (thread === null || thread.deletedAt !== null || !threadDrivenBy(thread, person)) {
          return yield* taskError("That thread no longer exists.", { taskId });
        }
        if (thread.archivedAt !== null) {
          return yield* taskError(
            "That thread is archived. Unarchive it or pick another destination.",
            { taskId },
          );
        }
        return thread.projectId;
      },
    );

    const upsert: ScheduledTaskService["Service"]["upsert"] = Effect.fn(
      "ScheduledTaskService.upsert",
    )(function* (input, personSubject) {
      // A webhook task the policy blocks can still be edited while it is off.
      if (input.enabled && input.schedule.type === "webhook" && webhookPolicyBlock !== undefined) {
        return yield* taskError(
          webhookPolicyBlock,
          input.id === undefined ? {} : { taskId: input.id },
        );
      }
      const now = yield* localNow;
      const uuid =
        input.commandId === undefined
          ? yield* random
              .uuidV4()
              .pipe(
                Effect.mapError((cause) =>
                  taskError("Could not generate schedule task id.", { cause }),
                ),
              )
          : null;
      const id =
        input.id ??
        (input.commandId
          ? scheduledTaskIdForCommand(input.commandId)
          : ScheduledTaskId.make(`scheduled-task:${uuid}`));
      // Look up by the *resolved* id so idempotent creates (commandId replays)
      // keep their run history, and so real load failures propagate instead
      // of silently resetting an existing row.
      const existingTask = yield* findTask(id);
      const threadMode = resolveThreadMode(input, existingTask);
      const keptThreadId =
        input.threadId ?? (input.unbindThread === true ? null : (existingTask?.threadId ?? null));
      if (
        existingTask !== null &&
        personSubject !== undefined &&
        existingTask.ownerSubject !== personSubject
      ) {
        return yield* taskError("Scheduled task not found.", { taskId: id });
      }
      if (
        threadMode === "signal" &&
        (keptThreadId !== null ||
          input.projectId !== null ||
          input.gateScript != null ||
          existingTask?.gateScript != null ||
          input.schedule.type === "webhook")
      ) {
        return yield* taskError(
          "A signal requires a time schedule without a thread, project or gate.",
        );
      }
      if (
        existingTask &&
        (scheduledTaskMode(existingTask) === "signal") !== (threadMode === "signal")
      ) {
        return yield* taskError("A signal cannot be converted to or from a conversation task.");
      }
      const threadId = threadMode === "new_thread" ? null : keptThreadId;
      const projectId =
        threadId !== null && threadId !== existingTask?.threadId
          ? yield* requireDestinationThread(
              threadId,
              personSubject ?? existingTask?.ownerSubject ?? null,
              id,
            )
          : threadId !== null
            ? (existingTask?.projectId ?? null)
            : input.projectId;
      // Refused on save rather than at run time; a disabled task can still be saved, so one
      // stored above the ceiling can be turned off before its mode is lowered. A task bound to a
      // thread runs in that thread's mode, which the orchestrator checks instead. Checked before
      // the save consumes a webhook secret.
      const modeDenial =
        input.enabled && threadId === null
          ? managedRuntimeModeDenial(managedPolicy.summary, input.runtimeMode)
          : undefined;
      if (modeDenial !== undefined) return yield* taskError(modeDenial, { taskId: id });
      // Keep the existing next_run_at when the schedule itself is untouched:
      // editing a title or prompt must not postpone (or resurrect) a due
      // run — only schedule/enabled changes restart the clock.
      const schedule: ScheduledTask["schedule"] =
        input.schedule.type === "webhook"
          ? {
              type: "webhook",
              signature:
                input.schedule.signature == null
                  ? null
                  : {
                      header: input.schedule.signature.header.toLowerCase(),
                      encoding: input.schedule.signature.encoding,
                      prefix: input.schedule.signature.prefix,
                    },
              ...(input.schedule.dedupe === undefined
                ? existingTask?.schedule.type === "webhook" &&
                  existingTask.schedule.dedupe !== undefined
                  ? { dedupe: existingTask.schedule.dedupe }
                  : {}
                : { dedupe: input.schedule.dedupe }),
              ...webhookFilters(
                // Omitted keeps the stored filters, so a client that predates
                // them can re-save a task without clearing them.
                input.schedule.filters ??
                  (existingTask?.schedule.type === "webhook"
                    ? existingTask.schedule.filters
                    : undefined),
              ),
            }
          : input.schedule.type === "once"
            ? { type: "once", runAt: iso(DateTime.makeUnsafe(input.schedule.runAt)) }
            : input.schedule;
      let webhook;
      if (input.schedule.type === "webhook") {
        const existing = existingTask === null ? null : yield* findWebhookCredentials(id);
        const token = existing?.token ?? (yield* newWebhookToken);
        const signature = input.schedule.type === "webhook" ? input.schedule.signature : null;
        // A secretRef is a value the user entered for an agent; this
        // save consumes it, so it cannot be used again. A replay of a
        // save that already used it keeps the secret that save stored.
        const replay = input.commandId !== undefined && existing?.secret != null;
        const fromRef =
          signature?.secretRef === undefined
            ? undefined
            : yield* secretRequests
                .consume({ ref: signature.secretRef, projectId })
                .pipe(
                  Effect.catch((error) =>
                    replay ? Effect.void : Effect.fail(taskError(error.message, { taskId: id })),
                  ),
                );
        // A ref, when given, is the only source: a plain secret sent
        // alongside it must not replace what a replayed save stored.
        const provided = signature?.secretRef === undefined ? signature?.secret : fromRef;
        const secret = signature == null ? null : (provided ?? existing?.secret ?? null);
        const secretChanged = signature == null || provided !== undefined || existing === null;
        if (signature != null && secret === null) {
          return yield* taskError("A webhook signature check needs a signing secret.", {
            taskId: id,
          });
        }
        webhook = { token, secret, secretChanged };
      } else {
        webhook = { token: null, secret: null, secretChanged: true };
      }
      const workspaceStrategy =
        projectId === null
          ? { type: "root" as const }
          : yield* resolveWorkspaceStrategy(projectId, input.workspaceStrategy);
      const scheduleUnchanged =
        existingTask !== null &&
        existingTask.enabled === input.enabled &&
        isSameSchedule(existingTask.schedule, schedule);
      if (!scheduleUnchanged)
        yield* requireFutureOnce({ enabled: input.enabled, schedule }, now, id);
      const gateScript =
        input.gateScript === undefined ? existingTask?.gateScript : input.gateScript;
      const task: ScheduledTask = {
        id,
        title: input.title,
        prompt: input.prompt,
        enabled: input.enabled,
        schedule,
        projectId,
        threadId,
        threadMode,
        // Omitted keeps the stored mode, so clients and tools that predate it keep it on re-save.
        sendMode: input.sendMode ?? existingTask?.sendMode ?? "queue",
        background: input.background ?? existingTask?.background ?? false,
        workspaceStrategy,
        modelSelection: input.modelSelection,
        runtimeMode: input.runtimeMode,
        interactionMode: input.interactionMode,
        createdBy: existingTask?.createdBy ?? input.createdBy ?? "user",
        creationSource: input.creationSource ?? "web",
        ownerSubject:
          existingTask === null ? (personSubject ?? null) : (existingTask.ownerSubject ?? null),
        createdAt: existingTask?.createdAt ?? iso(now),
        updatedAt: iso(now),
        nextRunAt: scheduleUnchanged
          ? existingTask.nextRunAt
          : nextRunAt({ enabled: input.enabled, schedule }, now),
        lastRunAt: existingTask?.lastRunAt ?? null,
        lastRunStatus: existingTask?.lastRunStatus ?? "never",
        lastRunError: existingTask?.lastRunError ?? null,
        ...(existingTask?.lastRunQueued === true ? { lastRunQueued: true } : {}),
        ...(existingTask?.lastRunInProgress === true ? { lastRunInProgress: true } : {}),
        runCount: existingTask?.runCount ?? 0,
        ...(gateScript == null ? {} : { gateScript }),
      };
      const readWork = sql<{
        prompt: string;
        background: number;
        thread_id: string | null;
        project_id: string | null;
      }>`SELECT prompt, background, thread_id, project_id FROM scheduled_tasks WHERE task_id = ${id}`;
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const [before] = yield* readWork;
            yield* saveTask(
              task,
              input.requireExisting === true,
              input,
              scheduleUnchanged ? existingTask.schedule : null,
              threadId === null && input.unbindThread === true
                ? (existingTask?.threadId ?? null)
                : null,
              webhook,
            );
            const [after] = yield* readWork;
            if (
              before !== undefined &&
              (before.prompt !== after?.prompt ||
                before.background !== after.background ||
                before.thread_id !== after.thread_id ||
                before.project_id !== after.project_id)
            )
              yield* disownOccurrences(id);
          }),
        )
        .pipe(
          Effect.mapError((cause) =>
            isScheduledTaskError(cause)
              ? cause
              : taskError("Could not save schedule task.", { taskId: id, cause }),
          ),
        );
      yield* notifyChanged;
      return { task: (yield* findTask(id)) ?? task };
    });

    const setEnabled: ScheduledTaskService["Service"]["setEnabled"] = Effect.fn(
      "ScheduledTaskService.setEnabled",
    )(function* (input) {
      const existing = yield* loadTask(input.id);
      if (existing.enabled === input.enabled) return { task: existing };
      if (
        input.enabled &&
        existing.schedule.type === "webhook" &&
        webhookPolicyBlock !== undefined
      ) {
        return yield* taskError(webhookPolicyBlock, { taskId: input.id });
      }
      const modeDenial =
        input.enabled && existing.threadId === null
          ? managedRuntimeModeDenial(managedPolicy.summary, existing.runtimeMode)
          : undefined;
      if (modeDenial !== undefined) {
        return yield* taskError(modeDenial, { taskId: input.id });
      }
      const now = yield* localNow;
      yield* requireFutureOnce(
        { enabled: input.enabled, schedule: existing.schedule },
        now,
        input.id,
      );
      const next = nextRunAt({ enabled: input.enabled, schedule: existing.schedule }, now);
      // RETURNING so a task deleted between the load and this UPDATE is a
      // visible not-found error, not a false success.
      const updated = yield* sql<{ task_id: string }>`
          UPDATE scheduled_tasks
          SET enabled = ${input.enabled ? 1 : 0},
              next_run_at = ${next},
              updated_at = ${iso(now)}
          WHERE task_id = ${input.id}
          RETURNING task_id
        `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not update schedule task.", { taskId: input.id, cause }),
        ),
      );
      if (updated.length === 0) {
        return yield* taskError("Schedule task not found.", { taskId: input.id });
      }
      yield* notifyChanged;
      return {
        task: { ...existing, enabled: input.enabled, nextRunAt: next, updatedAt: iso(now) },
      };
    });

    const forgetWebhookTask = (id: ScheduledTaskId) =>
      Effect.all(
        [
          Ref.update(webhookRateWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookRejectedRateWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookDedupeLogWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookFilteredLogWindows, (windows) => {
            const next = new Map(windows);
            next.delete(id);
            return next;
          }),
          Ref.update(webhookPermits, (permits) => {
            const next = new Map(permits);
            next.delete(id);
            return next;
          }),
        ],
        { discard: true },
      );

    const deleteTask: ScheduledTaskService["Service"]["delete"] = (input) =>
      deleteRow(input.id).pipe(
        Effect.andThen(forgetWebhookTask(input.id)),
        Effect.andThen(notifyChanged),
        Effect.as({ id: input.id }),
      );

    const deleteForThread = Effect.fn("ScheduledTaskService.deleteForThread")(function* (
      threadId: ThreadId,
    ) {
      // Check the current binding in the transaction: an automation may have
      // been unbound or moved since thread deletion queued this cleanup.
      const removed = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* sql`
            DELETE FROM scheduled_task_webhook_deliveries
            WHERE task_id IN (SELECT task_id FROM scheduled_tasks WHERE thread_id = ${threadId})
          `;
            return yield* sql<{ task_id: ScheduledTaskId }>`
            DELETE FROM scheduled_tasks WHERE thread_id = ${threadId} RETURNING task_id
          `;
          }),
        )
        .pipe(
          Effect.mapError((cause) =>
            taskError("Could not delete thread's schedule tasks.", { cause }),
          ),
        );
      yield* Effect.forEach(removed, ({ task_id }) => forgetWebhookTask(task_id), {
        discard: true,
      });
      if (removed.length > 0) yield* notifyChanged;
    });

    const moveThreadTasks: ScheduledTaskService["Service"]["moveThreadTasks"] = Effect.fn(
      "ScheduledTaskService.moveThreadTasks",
    )(function* (input) {
      if (input.threadIds.length === 0) return;
      const moved = yield* sql<{ task_id: ScheduledTaskId }>`
        UPDATE scheduled_tasks SET project_id = ${input.projectId}
        WHERE project_id IS NOT ${input.projectId} AND thread_id IN ${sql.in(input.threadIds)}
        RETURNING task_id
      `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not move the thread's schedule tasks.", { cause }),
        ),
      );
      if (moved.length > 0) yield* notifyChanged;
    });

    const runNow: ScheduledTaskService["Service"]["runNow"] = Effect.fn(
      "ScheduledTaskService.runNow",
    )(function* (input: ScheduledTaskRunNowInput) {
      const task = yield* loadTask(input.id);
      if (task.schedule.type === "webhook") {
        return yield* taskError("Webhook tasks run when their URL receives a request.", {
          taskId: input.id,
        });
      }
      return yield* runTask(task, "manual").pipe(
        Effect.mapError((cause) =>
          isScheduledTaskError(cause)
            ? cause
            : taskError("Could not run schedule task.", { taskId: input.id, cause }),
        ),
      );
    });

    const rotateWebhookToken: ScheduledTaskService["Service"]["rotateWebhookToken"] = Effect.fn(
      "ScheduledTaskService.rotateWebhookToken",
    )(function* (input) {
      const task = yield* loadTask(input.id);
      if (task.schedule.type !== "webhook") {
        return yield* taskError("Only webhook tasks have a URL token.", { taskId: input.id });
      }
      const token = yield* newWebhookToken;
      const now = yield* localNow;
      // Matching created_at keeps a rotation from landing on a task deleted
      // and recreated under the same id since it was loaded.
      const updated = yield* sql<{ task_id: string }>`
          UPDATE scheduled_tasks
          SET webhook_token = ${token}, updated_at = ${iso(now)}
          WHERE task_id = ${input.id} AND created_at = ${task.createdAt}
          RETURNING task_id
        `.pipe(
        Effect.mapError((cause) =>
          taskError("Could not rotate webhook token.", { taskId: input.id, cause }),
        ),
      );
      if (updated.length === 0) {
        return yield* taskError("Schedule task was deleted or replaced.", { taskId: input.id });
      }
      yield* notifyChanged;
      return { task: yield* loadTask(input.id) };
    });

    const deliveryHeaders = (row: WebhookDeliveryRow): Readonly<Record<string, string>> =>
      Option.getOrElse(decodeHeadersJson(row.headers_json), () => ({}));
    const decodeDeliverySummary = (row: WebhookDeliveryRow) => ({
      id: ScheduledTaskWebhookDeliveryId.make(row.delivery_id),
      taskId: ScheduledTaskId.make(row.task_id),
      receivedAt: row.received_at,
      method: row.method,
      contentType: deliveryHeaders(row)["content-type"] ?? null,
      bodyBytes: row.body_bytes,
      outcome: row.outcome as ScheduledTaskWebhookDeliveryOutcome,
      signatureVerified: row.signature_verified === 1,
      pendingWindow: row.outcome === "accepted" && row.pending_window === 1,
      missingFields: Option.getOrElse(decodeMissingFieldsJson(row.missing_fields_json), () => []),
      error: row.error,
    });

    const listWebhookDeliveries: ScheduledTaskService["Service"]["listWebhookDeliveries"] = (
      input,
    ) =>
      sql<WebhookDeliveryRow>`
        SELECT d.*, EXISTS (SELECT 1 FROM scheduled_task_webhook_pending p
          WHERE p.delivery_id = d.delivery_id AND p.state IN ('pending', 'dispatching')) AS pending_window
        FROM scheduled_task_webhook_deliveries d WHERE task_id = ${input.id}
        ORDER BY received_at DESC, rowid DESC
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.map((rows) => ({
          deliveries: rows
            .filter(
              (row) => input.acceptAnyOutcome === true || LEGACY_DELIVERY_OUTCOMES.has(row.outcome),
            )
            .map(decodeDeliverySummary),
        })),
        Effect.mapError((cause) =>
          taskError("Could not list webhook deliveries.", { taskId: input.id, cause }),
        ),
      );

    const getWebhookDelivery: ScheduledTaskService["Service"]["getWebhookDelivery"] = Effect.fn(
      "ScheduledTaskService.getWebhookDelivery",
    )(function* (input) {
      const rows = yield* sql<WebhookDeliveryRow>`
          SELECT d.*, EXISTS (SELECT 1 FROM scheduled_task_webhook_pending p
            WHERE p.delivery_id = d.delivery_id AND p.state IN ('pending', 'dispatching')) AS pending_window
          FROM scheduled_task_webhook_deliveries d WHERE task_id = ${input.id} AND delivery_id = ${input.deliveryId}
        `.pipe(
        NodeSqliteClient.readOnly,
        Effect.mapError((cause) =>
          taskError("Could not load webhook delivery.", { taskId: input.id, cause }),
        ),
      );
      const row = rows[0];
      if (
        row === undefined ||
        (input.acceptAnyOutcome !== true && !LEGACY_DELIVERY_OUTCOMES.has(row.outcome))
      ) {
        return yield* taskError("Webhook delivery not found.", { taskId: input.id });
      }
      return {
        delivery: {
          ...decodeDeliverySummary(row),
          query: row.query,
          headers: deliveryHeaders(row),
          body: row.body,
          bodyTruncated: row.body_truncated === 1,
          renderedPrompt: row.rendered_prompt,
        },
      };
    });

    const deliveryRequestBody = (request: WebhookTriggerRequest) => {
      const truncated = request.body.byteLength > WEBHOOK_DELIVERY_LOG_BODY_LIMIT;
      return {
        truncated,
        // Streaming decode drops a character the byte limit split, instead of ending in U+FFFD.
        body: truncated
          ? new TextDecoder().decode(request.body.subarray(0, WEBHOOK_DELIVERY_LOG_BODY_LIMIT), {
              stream: true,
            })
          : request.bodyText,
      };
    };
    const replaceDeliveryRequest = (deliveryId: string, request: WebhookTriggerRequest) => {
      const logged = deliveryRequestBody(request);
      return sql`UPDATE scheduled_task_webhook_deliveries SET
        method = ${request.method}, query = ${redactQuery(request.query)},
        headers_json = ${encodeHeadersJson(redactHeaders(request.headers))}, body = ${logged.body},
        body_bytes = ${request.body.byteLength}, body_truncated = ${logged.truncated ? 1 : 0}
        WHERE delivery_id = ${deliveryId}`.pipe(Effect.asVoid, Effect.mapError(dedupeError));
    };

    // Each suppression bucket retains its own rows, never real run history.
    const deliveryBucket = (outcome: string, error: string | undefined) =>
      outcome === "filtered"
        ? "filtered"
        : outcome === "duplicate" ||
            outcome === "coalesced" ||
            outcome === "rate_limited" ||
            error === PROMPT_TOO_LONG
          ? "dedupe"
          : "main";
    const pruneDeliveries = (
      taskId: string,
      retentionBucket: ReturnType<typeof deliveryBucket>,
    ) => {
      const rowBucket = sql.literal(`CASE WHEN outcome = 'filtered' THEN 'filtered'
        WHEN outcome IN ('duplicate', 'coalesced', 'rate_limited') OR error = 'The filled-in prompt is too long.' THEN 'dedupe'
        ELSE 'main' END`);
      return sql`
        DELETE FROM scheduled_task_webhook_deliveries
        WHERE task_id = ${taskId} AND ${rowBucket} = ${retentionBucket}
          AND delivery_id NOT IN (
            SELECT delivery_id FROM scheduled_task_webhook_deliveries
            WHERE task_id = ${taskId} AND ${rowBucket} = ${retentionBucket}
            ORDER BY received_at DESC, rowid DESC
            LIMIT ${retentionBucket === "main" ? WEBHOOK_DELIVERY_RETENTION : retentionBucket === "filtered" ? WEBHOOK_FILTERED_DELIVERY_RETENTION : WEBHOOK_DEDUPE_DELIVERY_RETENTION}
          )
      `;
    };

    const recordDelivery = (input: {
      readonly id: string;
      readonly taskId: ScheduledTaskId;
      readonly receivedAt: string;
      readonly request: WebhookTriggerRequest;
      readonly outcome: ScheduledTaskWebhookDeliveryOutcome;
      readonly signatureVerified: boolean;
      readonly missing: ReadonlyArray<string>;
      readonly renderedPrompt: string | null;
      readonly error?: string;
    }) => {
      const { truncated, body: loggedBody } = deliveryRequestBody(input.request);
      return sql
        .withTransaction(
          Effect.gen(function* () {
            // Require the task to exist so deletes cannot leave deliveries for a recreated task.
            yield* sql`
              INSERT INTO scheduled_task_webhook_deliveries (
                delivery_id, task_id, received_at, method, query, headers_json, body,
                body_bytes, body_truncated, outcome, signature_verified,
                missing_fields_json, rendered_prompt, error
              )
              SELECT
                ${input.id}, ${input.taskId}, ${input.receivedAt}, ${input.request.method},
                ${redactQuery(input.request.query)},
                ${encodeHeadersJson(redactHeaders(input.request.headers))},
                ${loggedBody},
                ${input.request.body.byteLength}, ${truncated ? 1 : 0}, ${input.outcome},
                ${input.signatureVerified ? 1 : 0}, ${encodeMissingFieldsJson(input.missing)},
                ${input.renderedPrompt === null ? null : loggedWebhookPrompt(input.renderedPrompt)},
                ${input.error ?? null}
              WHERE EXISTS (SELECT 1 FROM scheduled_tasks WHERE task_id = ${input.taskId})
            `;
            yield* pruneDeliveries(input.taskId, deliveryBucket(input.outcome, input.error));
          }),
        )
        .pipe(
          Effect.mapError((cause) =>
            taskError("Could not record webhook delivery.", { taskId: input.taskId, cause }),
          ),
        );
    };

    const markDeliveryFailed = (deliveryId: string, message: string) =>
      sql
        .withTransaction(
          Effect.gen(function* () {
            const [updated] = yield* sql<{ task_id: string }>`
              UPDATE scheduled_task_webhook_deliveries
              SET outcome = 'dispatch_failed', error = ${message}
              WHERE delivery_id = ${deliveryId}
              RETURNING task_id
            `;
            // An oversized prompt moves the row into the suppression bucket.
            if (updated !== undefined)
              yield* pruneDeliveries(updated.task_id, deliveryBucket("dispatch_failed", message));
          }),
        )
        .pipe(Effect.ignore);

    /** Sliding one-minute window for deliveries that can start work. */
    const takeRateSlot = (
      id: ScheduledTaskId,
      nowMs: number,
      rateWindows = webhookRateWindows,
      reservation = { at: nowMs },
    ) =>
      Ref.modify(
        rateWindows,
        (
          windows,
        ): readonly [
          "allowed" | "first_rejected" | "rejected",
          ReadonlyMap<ScheduledTaskId, RateWindow>,
        ] => {
          const current = windows.get(id);
          const recent = (current?.accepted ?? []).filter((entry) => nowMs - entry.at < 60_000);
          if (recent.length >= WEBHOOK_RATE_LIMIT_PER_MINUTE) {
            const first = current?.rejectedLogged !== true;
            return [
              first ? "first_rejected" : "rejected",
              new Map(windows).set(id, { accepted: recent, rejectedLogged: true }),
            ];
          }
          return [
            "allowed",
            new Map(windows).set(id, { accepted: [...recent, reservation], rejectedLogged: false }),
          ];
        },
      );

    const takeDedupeLogSlot = (id: ScheduledTaskId, nowMs: number) =>
      Ref.modify(webhookDedupeLogWindows, (windows) => {
        const recent = (windows.get(id) ?? []).filter((at) => nowMs - at < 60_000);
        return recent.length >= WEBHOOK_DEDUPE_LOG_PER_MINUTE
          ? ([false, windows] as const)
          : ([true, new Map(windows).set(id, [...recent, nowMs])] as const);
      });
    const releaseReplay = (deliveryId: string) =>
      releaseWebhookReplay(deliveryId).pipe(
        Effect.provideService(SqlClient.SqlClient, sql),
        Effect.mapError(dedupeError),
      );
    /** Sliding one-minute window of filtered requests written to the delivery log. */
    const takeFilteredLogSlot = (id: ScheduledTaskId, nowMs: number) =>
      Ref.modify(
        webhookFilteredLogWindows,
        (windows): readonly [boolean, ReadonlyMap<ScheduledTaskId, ReadonlyArray<number>>] => {
          const recent = (windows.get(id) ?? []).filter((at) => nowMs - at < 60_000);
          return recent.length >= WEBHOOK_FILTERED_LOG_PER_MINUTE
            ? [false, windows]
            : [true, new Map(windows).set(id, [...recent, nowMs])];
        },
      );

    const webhookPermit = Effect.fn("ScheduledTaskService.webhookPermit")(function* (
      id: ScheduledTaskId,
    ) {
      const existing = (yield* Ref.get(webhookPermits)).get(id);
      if (existing !== undefined) return existing;
      const created = yield* Semaphore.make(1);
      return yield* Ref.modify(webhookPermits, (permits) => {
        const raced = permits.get(id);
        return raced === undefined
          ? [created, new Map(permits).set(id, created)]
          : [raced, permits];
      });
    });

    const releaseFailedDelivery = Effect.fn("ScheduledTaskService.releaseFailedDelivery")(
      function* (deliveryId: string) {
        yield* releaseReplay(deliveryId);
      },
      (effect) => sql.withTransaction(effect).pipe(Effect.mapError(dedupeError)),
    );

    const runWebhookDelivery = Effect.fn("ScheduledTaskService.runWebhookDelivery")(function* (
      task: ScheduledTask,
      deliveryId: string,
      prompt: string,
    ) {
      const runOutcome = (outcome: "started" | "skipped" | "failed") =>
        Effect.all([
          Effect.annotateCurrentSpan({ "scheduled_task.webhook.run_outcome": outcome }),
          Metrics.increment(Metrics.webhookRunsTotal, { outcome }),
        ]);
      const dispatched = yield* Ref.make(false);
      return yield* runTask(task, "webhook", { deliveryId, prompt, dispatched }).pipe(
        Effect.flatMap(({ dispatchFailed }) =>
          dispatchFailed
            ? runOutcome("failed").pipe(
                Effect.andThen(markDeliveryFailed(deliveryId, "The run failed to start.")),
                Effect.andThen(releaseFailedDelivery(deliveryId)),
              )
            : runOutcome("started"),
        ),
        Effect.catchTags({
          WebhookDeliverySkipped: (skipped) =>
            runOutcome("skipped").pipe(
              Effect.andThen(markDeliveryFailed(deliveryId, skipped.reason)),
              Effect.andThen(releaseFailedDelivery(deliveryId)),
            ),
        }),
        Effect.as(true),
        // Dispatch success owns the replay key even if later bookkeeping fails.
        Effect.catchCause((cause) =>
          Effect.gen(function* () {
            const started = yield* Ref.get(dispatched);
            yield* Effect.logWarning("Webhook dispatch failed", { taskId: task.id, cause });
            yield* runOutcome(started ? "started" : "failed");
            yield* markDeliveryFailed(
              deliveryId,
              started
                ? "The run started, but completion could not be recorded."
                : "The run failed to start.",
            );
            if (!started) {
              yield* sql
                .withTransaction(
                  Effect.gen(function* () {
                    const counted =
                      yield* sql`UPDATE scheduled_task_webhook_pending SET state = 'failed'
                WHERE delivery_id = ${deliveryId} AND state = 'running' RETURNING delivery_id`;
                    if (counted.length > 0)
                      yield* sql`UPDATE scheduled_tasks SET run_count = run_count + 1
                WHERE task_id = ${task.id} AND created_at = ${task.createdAt}`;
                  }),
                )
                .pipe(Effect.mapError(dedupeError));
              yield* releaseFailedDelivery(deliveryId);
            }
            // Pending windows retry the same command id to finish bookkeeping.
            return !started;
          }),
        ),
      );
    });

    // Delivery attributes belong to the enclosing triggerWebhook span.
    const observe = Effect.fnUntraced(function* (outcome: WebhookDeliveryOutcome) {
      yield* Effect.annotateCurrentSpan({ "scheduled_task.webhook.outcome": outcome });
      yield* Metrics.increment(Metrics.webhookDeliveriesTotal, { outcome, source: "direct" });
    });

    const triggerWebhook: ScheduledTaskService["Service"]["triggerWebhook"] = (request) =>
      triggerWebhookUnobserved(request).pipe(
        // Accepted deliveries may have queued a coalescing window.
        Effect.ensuring(pendingWebhooks.invalidate),
        Effect.tapError(() => observe("error")),
        Metrics.withMetrics({ timer: Metrics.webhookDeliveryDuration }),
        Effect.withSpan("ScheduledTaskService.triggerWebhook", {
          attributes: {
            "scheduled_task.webhook.method": request.method,
            "scheduled_task.webhook.body_bytes": request.body.byteLength,
          },
        }),
      );

    // triggerWebhook owns the operation span and its task-id annotation.
    const triggerWebhookUnobserved = Effect.fnUntraced(function* (request: WebhookTriggerRequest) {
      // Refused before any lookup or log, so a blocked hook neither runs nor records a delivery.
      if (webhookPolicyBlock !== undefined) {
        return yield* observe("blocked_by_policy").pipe(
          Effect.as({ _tag: "blocked_by_policy" as const }),
        );
      }
      const taskId = decodeTaskId(request.hookId);
      const notFound = observe("not_found").pipe(Effect.as({ _tag: "not_found" as const }));
      if (Option.isNone(taskId)) return yield* notFound;
      const rows = yield* getRows(taskId.value).pipe(
        Effect.mapError((cause) =>
          taskError("Could not load schedule task.", { taskId: taskId.value, cause }),
        ),
      );
      const row = rows[0];
      // A wrong token is indistinguishable from an unknown hook, so the URL
      // does not reveal which hooks exist.
      if (
        row === undefined ||
        row.webhook_token === null ||
        !(yield* constantTimeEquals(request.token, row.webhook_token).pipe(
          Effect.provideService(Digest.Digest, digest),
        ))
      ) {
        return yield* notFound;
      }
      const task = yield* decodeRow(row);
      yield* Effect.annotateCurrentSpan({ "scheduled_task.id": task.id });
      const schedule = task.schedule;
      if (schedule.type !== "webhook") return yield* notFound;

      const now = yield* localNow;
      const deliveryId = ScheduledTaskWebhookDeliveryId.make(
        `delivery:${yield* random
          .uuidV4()
          .pipe(
            Effect.mapError((cause) => taskError("Could not generate delivery id.", { cause })),
          )}`,
      );
      // Once admitted, a disconnected sender must not leave the delivery without a worker.
      return yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const log = (
            outcome: ScheduledTaskWebhookDeliveryOutcome,
            details: {
              readonly signatureVerified?: boolean;
              readonly missing?: ReadonlyArray<string>;
              readonly renderedPrompt?: string;
              readonly error?: string;
            } = {},
          ) =>
            recordDelivery({
              id: deliveryId,
              taskId: task.id,
              receivedAt: iso(now),
              request,
              outcome,
              signatureVerified: details.signatureVerified ?? false,
              missing: details.missing ?? [],
              renderedPrompt: details.renderedPrompt ?? null,
              ...(details.error === undefined ? {} : { error: details.error }),
            });

          // Reject floods before signature work or rejection-log writes; valid
          // deliveries give this reservation back once validation succeeds.
          const rejectionReservation = { at: DateTime.toEpochMillis(now) };
          const rejectionSlot = yield* takeRateSlot(
            task.id,
            DateTime.toEpochMillis(now),
            webhookRejectedRateWindows,
            rejectionReservation,
          );
          if (rejectionSlot !== "allowed") {
            if (rejectionSlot === "first_rejected") yield* log("rate_limited");
            yield* observe("rate_limited");
            return { _tag: "rate_limited", outcome: "rate_limited" } as const;
          }
          if (!task.enabled) {
            yield* log("disabled");
            yield* observe("disabled");
            return { _tag: "disabled" as const };
          }
          const signature = schedule.signature;
          if (signature !== null) {
            const verified =
              row.webhook_secret !== null &&
              (yield* verifyWebhookSignature({
                signature,
                secret: row.webhook_secret,
                headers: request.headers,
                body: request.body,
              }).pipe(Effect.provideService(Mac.Mac, mac)));
            if (!verified) {
              yield* log("rejected_signature");
              yield* observe("rejected_signature");
              return { _tag: "rejected_signature" as const };
            }
          }
          const refundRejectionSlot = Ref.update(webhookRejectedRateWindows, (windows) => {
            const current = windows.get(task.id);
            if (current === undefined) return windows;
            return new Map(windows).set(task.id, {
              ...current,
              accepted: current.accepted.filter((entry) => entry !== rejectionReservation),
            });
          });

          const failedFilter = findFailedWebhookFilter(schedule.filters ?? [], request);
          if (failedFilter !== null) {
            if (yield* takeFilteredLogSlot(task.id, DateTime.toEpochMillis(now))) {
              yield* log("filtered", {
                signatureVerified: signature !== null,
                error: describeFailedWebhookFilter(failedFilter),
              });
            }
            yield* refundRejectionSlot;
            yield* observe("filtered");
            return {
              _tag: "accepted" as const,
              deliveryId,
              outcome: "filtered" as const,
            };
          }

          const runWindow = (yield* Ref.get(webhookRateWindows)).get(task.id);
          if (
            schedule.dedupe === undefined &&
            (runWindow?.accepted.filter((entry) => DateTime.toEpochMillis(now) - entry.at < 60_000)
              .length ?? 0) >= WEBHOOK_RATE_LIMIT_PER_MINUTE
          ) {
            if ((yield* takeRateSlot(task.id, DateTime.toEpochMillis(now))) === "first_rejected")
              yield* log("rate_limited");
            yield* observe("rate_limited");
            return { _tag: "rate_limited", outcome: "rate_limited" } as const;
          }
          const reserve = takeRateSlot(task.id, DateTime.toEpochMillis(now)).pipe(
            Effect.flatMap((slot) => (slot === "allowed" ? Effect.void : Effect.fail(slot))),
          );
          const queueKey = `${task.id}\u0000${task.createdAt}`;
          const checkCapacity = Effect.gen(function* () {
            const [row] = yield* sql<{
              count: number;
            }>`SELECT COUNT(*) AS count FROM scheduled_task_webhook_pending
              WHERE task_id = ${task.id} AND state IN ('pending', 'dispatching', 'running')`;
            if (
              (row?.count ?? 0) + ((yield* Ref.get(webhookQueued)).get(queueKey) ?? 0) >=
              WEBHOOK_MAX_QUEUED_PER_TASK
            )
              return yield* Effect.fail("queue_full" as const);
          }).pipe(
            Effect.mapError((cause) => (cause === "queue_full" ? cause : dedupeError(cause))),
          );
          const admit = <A, E>(effect: Effect.Effect<A, E>) =>
            sql.withTransaction(effect).pipe(
              Effect.catch((cause) =>
                cause === "first_rejected" || cause === "rejected" || cause === "queue_full"
                  ? Effect.succeed({
                      outcome:
                        cause === "queue_full"
                          ? ("queue_full" as const)
                          : ("rate_limited" as const),
                      log: cause === "first_rejected",
                    })
                  : Effect.fail(isScheduledTaskError(cause) ? cause : dedupeError(cause)),
              ),
            );
          const deduped =
            schedule.dedupe === undefined
              ? "run"
              : yield* admit(
                  Effect.gen(function* () {
                    const outcome = yield* acceptWebhookDedupe(
                      task,
                      request,
                      deliveryId,
                      DateTime.toEpochMillis(now),
                      reserve,
                      takeDedupeLogSlot(task.id, DateTime.toEpochMillis(now)),
                      checkCapacity,
                      (ownerId) => replaceDeliveryRequest(ownerId, request),
                    ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
                    if (
                      outcome === "pending" ||
                      outcome === "coalesced" ||
                      (outcome === "duplicate" &&
                        (yield* takeDedupeLogSlot(task.id, DateTime.toEpochMillis(now))))
                    )
                      yield* log(outcome === "pending" ? "accepted" : outcome, {
                        signatureVerified: signature !== null,
                      });
                    return outcome;
                  }),
                );
          if (typeof deduped !== "string") {
            yield* refundRejectionSlot;
            if (deduped.log) yield* log("rate_limited");
            yield* observe(deduped.outcome);
            return { _tag: "rate_limited", outcome: deduped.outcome } as const;
          }
          if (deduped !== "run") {
            if (deduped !== "coalesced" && deduped !== "coalesced_unlogged")
              yield* refundRejectionSlot;
            const outcome =
              deduped === "pending"
                ? "accepted"
                : deduped === "coalesced_unlogged"
                  ? "coalesced"
                  : deduped;
            yield* observe(outcome);
            return { _tag: "accepted", deliveryId, outcome } as const;
          }
          const frameId = yield* random.randomBytes(6).pipe(
            Effect.map((bytes) => Buffer.from(bytes).toString("hex")),
            Effect.mapError((cause) => taskError("Could not generate frame id.", { cause })),
          );
          const rendered = renderWebhookPrompt(task.prompt, request, frameId);
          // Providers trim the prompt before checking, so whitespace around
          // it is free.
          if (rendered.prompt.trim().length > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) {
            yield* log("dispatch_failed", {
              signatureVerified: signature !== null,
              missing: rendered.missing,
              renderedPrompt: rendered.prompt,
              error: PROMPT_TOO_LONG,
            });
            yield* releaseReplay(deliveryId);
            yield* observe("prompt_too_long");
            return {
              _tag: "accepted" as const,
              deliveryId,
              outcome: "prompt_too_long" as const,
            };
          }
          // Bound the deliveries one task holds, so steady traffic to a stuck
          // task cannot pile up parked fibers.
          yield* refundRejectionSlot;
          let queueReserved = false;
          const release = Effect.suspend(() => {
            if (!queueReserved) return Effect.void;
            queueReserved = false;
            return Ref.update(webhookQueued, (counts) => {
              const next = new Map(counts);
              const count = (next.get(queueKey) ?? 1) - 1;
              if (count <= 0) next.delete(queueKey);
              else next.set(queueKey, count);
              return next;
            });
          });
          // Serialize immediate reservations with persisted window admission.
          const reserveImmediate = Effect.gen(function* () {
            yield* checkCapacity;
            yield* reserve;
            yield* Ref.update(webhookQueued, (counts) =>
              new Map(counts).set(queueKey, (counts.get(queueKey) ?? 0) + 1),
            );
            queueReserved = true;
          });
          const admitted = yield* admit(
            Effect.gen(function* () {
              const outcome = yield* acceptImmediateWebhookDedupe(
                task,
                request,
                deliveryId,
                DateTime.toEpochMillis(now),
                reserveImmediate,
              ).pipe(Effect.provideService(SqlClient.SqlClient, sql));
              if (outcome === "duplicate") {
                if (yield* takeDedupeLogSlot(task.id, DateTime.toEpochMillis(now)))
                  yield* log("duplicate", { signatureVerified: signature !== null });
              } else
                yield* log("accepted", {
                  signatureVerified: signature !== null,
                  missing: rendered.missing,
                  renderedPrompt: rendered.prompt,
                });
              return outcome;
            }),
          ).pipe(Effect.onError(() => release));
          if (typeof admitted !== "string") {
            yield* release;
            if (admitted.log) yield* log("rate_limited");
            yield* observe(admitted.outcome);
            return {
              _tag: "rate_limited",
              outcome: admitted.outcome,
            } as const;
          }
          if (admitted === "duplicate") {
            yield* release;
            yield* observe("duplicate");
            return {
              _tag: "accepted",
              deliveryId,
              outcome: "duplicate",
            } as const;
          }
          yield* observe("accepted");
          const permit = yield* webhookPermit(task.id);
          yield* runWebhookDelivery(task, deliveryId, rendered.prompt).pipe(
            permit.withPermits(1),
            Effect.ensuring(release),
            Effect.forkIn(serviceScope),
          );
          return { _tag: "accepted" as const, deliveryId, outcome: "accepted" as const };
        }).pipe(Effect.onError(() => releaseReplay(deliveryId).pipe(Effect.ignore))),
      );
    });

    const dispatchPending = Effect.fn("ScheduledTaskService.dispatchPendingWebhooks", {
      attributes: routineSpan,
    })(function* () {
      const now = yield* Clock.currentTimeMillis;
      if (yield* pendingWebhooks.isIdle(now)) return;
      const storageReason = yield* admission.blockedReason;
      if (storageReason !== null) {
        const rows = yield* sql`UPDATE scheduled_tasks SET last_run_error = ${storageReason}
          WHERE task_id IN (SELECT task_id FROM scheduled_task_webhook_pending WHERE state IN ('pending', 'dispatching'))
            AND last_run_error IS NOT ${storageReason} RETURNING task_id`;
        if (rows.length > 0) yield* notifyChanged;
        return;
      }
      const readVersion = yield* pendingWebhooks.version;
      yield* sql`UPDATE scheduled_task_webhook_pending SET state = 'dispatching' WHERE state = 'pending' AND due_at <= ${now}`;
      const tasks = yield* sql<{ task_id: ScheduledTaskId }>`
        SELECT DISTINCT task_id FROM scheduled_task_webhook_pending WHERE state IN ('dispatching', 'running', 'completed', 'failed')
      `.pipe(NodeSqliteClient.readOnly);
      // Workers can leave rows behind to retry, so keep polling while any are claimed.
      if (tasks.length === 0) {
        const [next] = yield* sql<{ due_at: number | null }>`
          SELECT MIN(due_at) AS due_at FROM scheduled_task_webhook_pending WHERE state = 'pending'
        `.pipe(NodeSqliteClient.readOnly);
        yield* pendingWebhooks.record(readVersion, next?.due_at ?? Infinity, now);
      }
      yield* Effect.forEach(
        tasks,
        ({ task_id: taskId }) => {
          // One worker per task waits on its permit, then drains persisted rows in order.
          // Other tasks remain independent and ticks never reload an active task's payloads.
          const dispatch = Effect.gen(function* () {
            while (true) {
              const [entry] = yield* sql<{
                delivery_id: string;
                task_json: string;
                request_json: string;
                state: string;
              }>`
              SELECT delivery_id, task_json, request_json, state FROM scheduled_task_webhook_pending
              WHERE task_id = ${taskId} AND state IN ('dispatching', 'running', 'completed', 'failed') ORDER BY due_at, rowid LIMIT 1
            `.pipe(NodeSqliteClient.readOnly);
              if (entry === undefined) return;
              const remove = sql`DELETE FROM scheduled_task_webhook_pending WHERE delivery_id = ${entry.delivery_id}`;
              if (entry.state === "completed" || entry.state === "failed") {
                if (entry.state === "failed") {
                  yield* markDeliveryFailed(entry.delivery_id, "The run failed to start.");
                  yield* releaseFailedDelivery(entry.delivery_id);
                }
                yield* remove;
                continue;
              }
              const prepared = yield* Effect.gen(function* () {
                // A running row was already sent, so recovery keeps the prompt it was sent with.
                const current = entry.state === "dispatching" ? yield* findTask(taskId) : null;
                const snapshot = yield* decodePendingTask(entry.task_json);
                // The snapshot keeps the identity runTask checks; the prompt is the one saved now.
                const task =
                  current?.createdAt === snapshot.createdAt && current.prompt !== snapshot.prompt
                    ? { ...snapshot, prompt: current.prompt }
                    : snapshot;
                const request = yield* decodePendingRequest(entry.request_json);
                const frameId = Buffer.from(yield* random.randomBytes(6)).toString("hex");
                return {
                  task,
                  taskJson: task === snapshot ? null : yield* encodePendingTask(task),
                  rendered: renderWebhookPrompt(task.prompt, request, frameId),
                };
              }).pipe(Effect.exit);
              if (Exit.isFailure(prepared)) {
                if (Cause.hasInterruptsOnly(prepared.cause))
                  return yield* Effect.failCause(prepared.cause);
                yield* markDeliveryFailed(
                  entry.delivery_id,
                  "The pending webhook payload could not be prepared.",
                );
                yield* releaseFailedDelivery(entry.delivery_id);
                yield* remove;
                continue;
              }
              const { task, taskJson, rendered } = prepared.value;
              if (rendered.prompt.trim().length > PROVIDER_SEND_TURN_MAX_INPUT_CHARS) {
                yield* markDeliveryFailed(entry.delivery_id, PROMPT_TOO_LONG);
                yield* releaseFailedDelivery(entry.delivery_id);
              } else {
                if (taskJson !== null)
                  yield* sql`UPDATE scheduled_task_webhook_pending SET task_json = ${taskJson} WHERE delivery_id = ${entry.delivery_id}`;
                yield* sql`UPDATE scheduled_task_webhook_deliveries SET outcome = 'accepted', error = NULL, rendered_prompt = ${loggedWebhookPrompt(rendered.prompt)}, missing_fields_json = ${encodeMissingFieldsJson(rendered.missing)} WHERE delivery_id = ${entry.delivery_id}`;
                if (!(yield* runWebhookDelivery(task, entry.delivery_id, rendered.prompt))) return;
              }
              yield* remove;
            }
          });
          // The worker owns its reservation, so an interrupt anywhere still releases it.
          return Effect.acquireUseRelease(
            Ref.modify(pendingInFlight, (active) =>
              active.has(taskId)
                ? ([false, active] as const)
                : ([true, new Set(active).add(taskId)] as const),
            ),
            (reserved) =>
              reserved
                ? webhookPermit(taskId).pipe(
                    Effect.flatMap((permit) => dispatch.pipe(permit.withPermits(1))),
                    Effect.catch((cause) =>
                      Effect.logWarning("Pending webhook dispatch failed", { cause }),
                    ),
                    Effect.withSpan("ScheduledTaskService.dispatchPendingWebhook", {
                      root: true,
                    }),
                  )
                : Effect.void,
            (reserved) =>
              reserved
                ? Ref.update(pendingInFlight, (active) => {
                    const next = new Set(active);
                    next.delete(taskId);
                    return next;
                  })
                : Effect.void,
          ).pipe(Effect.forkIn(serviceScope));
        },
        { discard: true },
      );
    });
    yield* scheduler.register("webhook-coalescing", dispatchPending());

    return ScheduledTaskService.of({
      list,
      find: findTask,
      findSettled,
      subscribeList,
      upsert,
      setEnabled,
      delete: deleteTask,
      deleteForThread,
      moveThreadTasks,
      runNow,
      rotateWebhookToken,
      listWebhookDeliveries,
      getWebhookDelivery,
      triggerWebhook,
    });
  }),
);
