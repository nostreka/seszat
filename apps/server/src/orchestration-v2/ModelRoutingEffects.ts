import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import { AutomaticWorkAdmission } from "../maintenance/AutomaticWorkAdmission.ts";
import { WorkspaceStorageReservations } from "../maintenance/WorkspaceStorageReservations.ts";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Effect's Crypto has no incremental digest.
import * as NodeCrypto from "node:crypto";
import {
  CommandId,
  type DelegationRouting,
  type LocationId,
  type ModelSelection,
  type OrchestrationV2PreparedWorkspace,
  type ProjectId,
  ProviderInstanceId,
  type RunId,
  type ThreadId,
} from "@seszat/contracts";
import { modelSelectionsEqual } from "@seszat/shared/model";
import {
  latestRootProviderFailure,
  usageLimitBlockedRun,
} from "@seszat/shared/orchestrationV2ThreadError";
import { resolveProjectSettings } from "@seszat/shared/projectSettings";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import {
  OrchestrationEffectExecutorV2,
  OrchestrationEffectExecutionError,
} from "./EffectWorker.ts";
import {
  ModelRoutingService,
  REMOTE_DELEGATE_PREFIX,
  ModelRoutingError,
  isModelRoutingWaiting,
  isModelRoutingError,
} from "./ModelRoutingService.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";
import { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { ProviderTurnStartServiceV2 } from "./ProviderTurnStartService.ts";
import { EffectOutboxV2, type OrchestrationEffectV2 } from "./EffectOutbox.ts";
import { limitedModels, modelSwitchBlocked, modelSwitchMessage } from "./limitModelSwitch.ts";
import { restartStopRequested } from "./RestartContinuation.ts";
import { ServerSettingsService } from "../serverSettings.ts";

const isExecutionError = Schema.is(OrchestrationEffectExecutionError);
const digest = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");
// Past this, waiting is a decision for the parent (relax families, wait, ask), not for routing.
const MAX_SILENT_MODEL_WAIT_MS = 30 * 60_000;
// A quota can refill before the reset it reported.
const MAX_SWITCH_RETRY_MS = 5 * 60_000;

interface SwitchDecision {
  readonly selection: ModelSelection;
  readonly reason: string;
  /** Set for a delegated child, whose allocation moved. */
  readonly allocationId?: string;
  readonly modelFamily?: string;
}

/** Allocating is an outbox operation; provider execution starts only after its durable decision. */
export const layer = Layer.effect(
  OrchestrationEffectExecutorV2,
  Effect.gen(function* () {
    const admission = yield* AutomaticWorkAdmission;
    const reservations = yield* WorkspaceStorageReservations;
    const base = yield* OrchestrationEffectExecutorV2;
    const routing = yield* ModelRoutingService;
    const threads = yield* ThreadManagementService;
    const providers = yield* ProviderRegistry;
    const conversationLocations = yield* ConversationLocationStore;
    const locationService = yield* ConversationLocationService;
    const starts = yield* ProviderTurnStartServiceV2;
    const settings = yield* ServerSettingsService;
    const outbox = yield* EffectOutboxV2;

    /**
     * What the child will hand its adapter once it starts, read the same way
     * child creation reads it. An adapter that cannot accept this must lose the
     * allocation rather than the child: a committed child with an unusable
     * provider can only fail at start, after it already holds the allocation.
     */
    const childContext = Effect.fn("ModelRoutingEffects.childContext")(function* (input: {
      readonly parentThreadId: ThreadId;
      readonly parentProjectId: ProjectId | null;
      readonly locationIds: ReadonlyArray<LocationId> | undefined;
      readonly contextRevision: number | null | undefined;
      readonly preparedWorkspace: OrchestrationV2PreparedWorkspace | undefined;
      readonly preparedWorkspaceProjectId?: ProjectId | null | undefined;
    }) {
      // A separately prepared worktree replaces inherited context entirely:
      // the child owns that one location, under whichever project its
      // repository belongs to rather than the parent's. The parent's project
      // and snapshot describe a workspace this child never sees.
      if (input.preparedWorkspace !== undefined)
        return {
          repositoryFree: input.preparedWorkspace.projectId === null,
          locationContext: true,
        };
      if (input.preparedWorkspaceProjectId !== undefined)
        return {
          repositoryFree: input.preparedWorkspaceProjectId === null,
          locationContext: true,
        };
      // Judge the provider against the revision the delegation was decided
      // against, so the child cannot start on a context this never checked.
      // An absent revision predates that record and reads the parent's
      // current context, as it always did.
      const snapshot =
        input.contextRevision === undefined
          ? yield* conversationLocations.current(input.parentThreadId)
          : input.contextRevision === null
            ? null
            : yield* conversationLocations.snapshot(input.parentThreadId, input.contextRevision);
      // An explicit selection — including the empty one — publishes a neutral
      // child context, so both requirements hold even without a parent snapshot.
      const emptySelection = input.locationIds !== undefined && input.locationIds.length === 0;
      return {
        repositoryFree: input.parentProjectId === null || emptySelection,
        locationContext: snapshot !== null || input.locationIds !== undefined,
      };
    });

    const allocate = Effect.fn("ModelRoutingEffects.allocate")(function* (
      effect: OrchestrationEffectV2 & {
        readonly request: Extract<
          OrchestrationEffectV2["request"],
          { type: "model-routing.allocate" }
        >;
      },
      terminalAutomaticAttempt: boolean,
    ) {
      const request = effect.request;
      const parent = yield* threads.getThreadRecords(effect.threadId, ["subagents", "runs"], {
        subagentIds: [request.taskId, ...request.requirements.differentFromTaskIds],
        runIds: [request.parentRunId],
      });
      const task = parent.subagents.find((candidate) => candidate.id === request.taskId);
      const workspaceOperationId = CommandId.make(`delegate-workspace:${request.taskId}`);
      const cleanupPreparedWorkspace = () =>
        task !== undefined && task.workspaceRequest === undefined
          ? Effect.void
          : locationService
              .cleanupDelegatedWorkspace({
                operationId: workspaceOperationId,
                parentThreadId: effect.threadId,
              })
              .pipe(Effect.ignore({ log: true }));
      const completePreparedWorkspace = () =>
        task?.workspaceRequest === undefined
          ? Effect.void
          : locationService
              .completeDelegatedWorkspace({ operationId: workspaceOperationId })
              .pipe(Effect.ignore({ log: true }));
      if (task === undefined || task.closedAt !== undefined || task.status === "cancelled") {
        yield* cleanupPreparedWorkspace();
        yield* routing.releaseExecution(request.taskId);
        return;
      }
      if (task.childThreadId !== null) {
        yield* completePreparedWorkspace();
        return;
      }
      if (task.status === "failed") {
        yield* cleanupPreparedWorkspace();
        return;
      }
      const changeStatus = (state: "pending" | "unavailable", reason: string) =>
        threads.dispatch({
          type: "delegated_task.routing.update",
          parentThreadId: effect.threadId,
          taskId: request.taskId,
          commandId: CommandId.make(
            `command:routing-status:${request.taskId}:${digest(state + reason)}`,
          ),
          state,
          reason,
        });
      yield* Effect.gen(function* () {
        const storageReason = yield* admission.blockedReason;
        if (storageReason !== null)
          return yield* new ModelRoutingError({ message: storageReason, retryable: true });
        // Reserved before a model is allocated, so a task waiting for space holds no model.
        // Preparation asks again under the same identity and shares this reservation.
        if (task.workspaceRequest !== undefined && task.preparedWorkspace === undefined)
          yield* reservations
            .reserve({ operationId: workspaceOperationId })
            .pipe(
              Effect.mapError(
                (error) => new ModelRoutingError({ message: error.message, retryable: true }),
              ),
            );
        const excluded = new Set(request.requirements.excludeFamilies);
        const snapshots = yield* providers.getProviders;
        for (const reference of request.requirements.differentFromTaskIds) {
          const source = parent.subagents.find((candidate) => candidate.id === reference);
          if (source === undefined || reference === task.id)
            return yield* new ModelRoutingError({
              message: `Unknown or self-referencing delegated task ${reference}.`,
              retryable: false,
            });
          if (source.model === null)
            return yield* new ModelRoutingError({
              message: `The referenced task ${reference} has no selected model.`,
              retryable:
                source.closedAt === undefined &&
                !["failed", "cancelled", "completed", "interrupted"].includes(source.status),
            });
          const family =
            source.routing?.modelFamily ??
            (source.remoteChild === undefined
              ? snapshots
                  .find((provider) => provider.instanceId === source.providerInstanceId)
                  ?.models.find((model) => model.slug === source.model)?.capabilities?.modelFamily
              : undefined);
          if (family === undefined || family === "unknown")
            return yield* new ModelRoutingError({
              message: `The model family of ${reference} is unavailable.`,
              retryable: false,
            });
          for (const worked of [family, ...(source.routing?.earlierFamilies ?? [])])
            excluded.add(worked);
        }
        const workspace = task.workspaceRequest;
        // Validate workspace eligibility and resolve its project from SQLite metadata
        // before model allocation, so unavailable/excluded allocations never touch Git or setup.
        const workspaceMetadata =
          workspace === undefined || task.preparedWorkspace !== undefined
            ? undefined
            : yield* locationService
                .resolveDelegatedWorkspaceMetadata({
                  parentThreadId: effect.threadId,
                  sourceLocationId: workspace.locationId,
                  contextRevision: task.contextRevision,
                })
                .pipe(
                  Effect.mapError(
                    (error) => new ModelRoutingError({ message: error.message, retryable: false }),
                  ),
                );
        const context = yield* childContext({
          parentThreadId: effect.threadId,
          parentProjectId: parent.thread.projectId,
          locationIds: task.locationIds,
          contextRevision: task.contextRevision,
          preparedWorkspace: task.preparedWorkspace,
          preparedWorkspaceProjectId: workspaceMetadata?.projectId,
        }).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("Reading the parent's location context failed", { cause }),
          ),
          Effect.mapError(
            () =>
              new ModelRoutingError({
                message: "The parent's attached location context is unreadable; retrying.",
                retryable: true,
              }),
          ),
        );
        const decision = yield* routing.allocate({
          executionId: request.taskId,
          parentSelection:
            parent.runs.find((run) => run.id === request.parentRunId)?.modelSelection ??
            parent.thread.modelSelection,
          complexity: request.requirements.complexity,
          role: request.requirements.role ?? "implementer",
          context,
          // Capabilities advertise family exclusions as hard constraints, so
          // an unsatisfiable set is reported rather than quietly honoured by
          // running on the very family the parent excluded.
          excludeFamilies: [...excluded],
        });
        yield* routing.bind(decision.allocationId, task.id, effect.threadId);
        const preparedWorkspace =
          workspace === undefined || task.preparedWorkspace !== undefined
            ? task.preparedWorkspace
            : yield* locationService
                .prepareDelegatedWorkspace({
                  operationId: workspaceOperationId,
                  parentThreadId: effect.threadId,
                  sourceLocationId: workspace.locationId,
                  contextRevision: task.contextRevision,
                  ...(workspace.branch === undefined ? {} : { branch: workspace.branch }),
                  ...(workspace.baseRef === undefined ? {} : { baseRef: workspace.baseRef }),
                })
                .pipe(
                  Effect.mapError(
                    (error) => new ModelRoutingError({ message: error.message, retryable: false }),
                  ),
                );
        if (workspace !== undefined) {
          const latest = (yield* threads.getThreadRecords(effect.threadId, ["subagents"], {
            subagentIds: [task.id],
          })).subagents.find((candidate) => candidate.id === task.id);
          if (
            latest === undefined ||
            latest.closedAt !== undefined ||
            latest.status === "cancelled"
          ) {
            yield* cleanupPreparedWorkspace();
            yield* routing.releaseExecution(task.id);
            return;
          }
          if (latest.childThreadId !== null) {
            yield* completePreparedWorkspace();
            return;
          }
        }
        const evidence: DelegationRouting = {
          requirements: request.requirements,
          state: "selected",
          modelFamily: decision.modelFamily,
          allocationId: decision.allocationId,
          selection: decision.selection,
          reason: decision.reason,
        };
        yield* threads.dispatch({
          type: "delegated_task.request",
          ...(preparedWorkspace === undefined ? {} : { preparedWorkspace }),
          ...(task.completionWake === undefined ? {} : { completionWake: task.completionWake }),
          commandId: CommandId.make(`command:routing-start:${request.taskId}`),
          parentThreadId: effect.threadId,
          parentRunId: request.parentRunId,
          parentNodeId: request.parentNodeId,
          createdBy: "agent",
          creationSource: "mcp",
          task: task.prompt,
          ...(task.title === null ? {} : { title: task.title }),
          modelSelection: decision.selection,
          runtimeMode: request.runtimeMode,
          interactionMode: request.interactionMode,
          allocation: { sourceCommandId: request.sourceCommandId, routing: evidence },
        });
        const current = yield* threads.getThreadRecords(effect.threadId, ["subagents"], {
          subagentIds: [task.id],
        });
        const created = current.subagents.find((candidate) => candidate.id === task.id);
        if (!created?.childThreadId) {
          yield* routing.release(decision.allocationId);
          if (
            created === undefined ||
            created.closedAt !== undefined ||
            created.status === "cancelled" ||
            created.status === "failed"
          ) {
            yield* cleanupPreparedWorkspace();
          }
        } else {
          yield* completePreparedWorkspace();
        }
      }).pipe(
        Effect.catch((error) =>
          Effect.gen(function* () {
            if (!isModelRoutingError(error) && !terminalAutomaticAttempt) return yield* error;
            const current = yield* threads.getThreadRecords(effect.threadId, ["subagents"], {
              subagentIds: [task.id],
            });
            const settledTask = current.subagents.find((candidate) => candidate.id === task.id);
            // A lost dispatch reply must never release a child that was committed.
            if (settledTask?.childThreadId != null) {
              yield* completePreparedWorkspace();
              return;
            }
            if (
              settledTask === undefined ||
              settledTask.closedAt !== undefined ||
              settledTask.status === "cancelled"
            ) {
              yield* cleanupPreparedWorkspace();
              yield* routing.releaseExecution(task.id);
              return;
            }
            const failure = isModelRoutingError(error)
              ? error
              : new ModelRoutingError({
                  message:
                    "The delegated task could not be started after repeated dispatch failures.",
                  retryable: false,
                });
            const waitsTooLong =
              failure.availableAt !== undefined &&
              (failure.availableAt === null ||
                Date.parse(failure.availableAt) - (yield* Clock.currentTimeMillis) >
                  MAX_SILENT_MODEL_WAIT_MS);
            if (failure.retryable && !waitsTooLong) {
              yield* changeStatus("pending", failure.message);
              return yield* failure;
            }
            const message = waitsTooLong
              ? [
                  failure.message,
                  failure.availableAt === null
                    ? "No eligible model is known to free up."
                    : `No eligible model frees up before ${failure.availableAt}.`,
                  request.requirements.excludeFamilies.length > 0
                    ? `Excluded families: ${request.requirements.excludeFamilies.join(", ")}.`
                    : "",
                ]
                  .filter((part) => part !== "")
                  .join(" ")
              : failure.message;
            // Remote settlement can fail for the same reason the child cannot start;
            // the local release is durable and reconciliation settles it later, so
            // recording the failure must not depend on the coordinator.
            yield* cleanupPreparedWorkspace();
            yield* routing
              .releaseExecution(task.id, "startFailed")
              .pipe(Effect.ignore({ log: true }));
            yield* changeStatus("unavailable", message);
          }),
        ),
        Effect.scoped,
      );
    });

    /** Continues a limited run on another model, unless a person or the task's end decided otherwise. */
    const switchModel = Effect.fn("ModelRoutingEffects.switchModel")(function* (
      threadId: ThreadId,
      sourceRunId: RunId,
    ) {
      const skip = (reason: string) =>
        Effect.logInfo("orchestration-v2.model-switch.skipped", { threadId, sourceRunId, reason });
      const now = yield* DateTime.now;
      const nowMs = DateTime.toEpochMillis(now);
      const records = yield* threads.getThreadRecords(
        threadId,
        ["runs", "turnItems", "runtimeRequests"],
        { turnItemTypes: ["error"] },
      );
      const { thread } = records;
      const source = usageLimitBlockedRun(records.runs, records.turnItems, null);
      if (source?.id !== sourceRunId) return yield* skip("newer-run");
      if (modelSwitchBlocked(records, source, now)) return yield* skip("not-automatic");
      if (!modelSelectionsEqual(thread.modelSelection, source.modelSelection))
        return yield* skip("model-changed");
      if (
        yield* restartStopRequested(
          threads.getThreadRecords,
          outbox.hasUndeliveredStop,
          thread,
          source,
        )
      )
        return yield* skip("stop-requested");
      const { parentThreadId } = thread.lineage;
      const parent =
        thread.lineage.relationshipToParent === "subagent" && parentThreadId !== null
          ? parentThreadId
          : undefined;
      // The allocation belongs to the task that created the child, not to its follow-ups.
      const task =
        parent === undefined
          ? undefined
          : (yield* threads.getThreadRecords(parent, ["subagents"], {
              subagentChildThreadIds: [threadId],
            })).subagents.find(
              ({ id }) => thread.forkedFrom?.type === "node" && id === thread.forkedFrom.nodeId,
            );
      if (parent !== undefined && (task?.routing === undefined || task.closedAt !== undefined))
        return yield* skip("no-open-allocation");
      const executionId = task?.id ?? (thread.delegatedFrom === undefined ? undefined : threadId);
      const limited = limitedModels(records.runs, records.turnItems, nowMs);
      const requirements = {
        limited: limited.map(({ selection }) => selection),
        context: {
          repositoryFree: thread.projectId === null,
          locationContext: (yield* conversationLocations.current(threadId)) !== null,
        },
      };
      const current = yield* settings.getSettings;
      const choose: Effect.Effect<SwitchDecision | null, ModelRoutingError> =
        executionId === undefined
          ? routing
              .independent({
                ...requirements,
                settings: resolveProjectSettings(current, thread.projectId).settings,
                projectId: thread.projectId,
                runtimeMode: thread.runtimeMode,
                complexity: thread.autoModelTier!,
              })
              .pipe(Effect.scoped)
          : routing.reallocate({
              ...requirements,
              executionId,
              parentSelection: source.modelSelection,
            });
      const decision = yield* choose.pipe(
        Effect.catch((error) =>
          Effect.gen(function* () {
            const resets = [
              ...limited.flatMap(({ resetAtMs }) => (resetAtMs === null ? [] : [resetAtMs])),
              ...(error.availableAt == null ? [] : [Date.parse(error.availableAt)]),
            ].filter((at) => at > nowMs);
            const nextMs = resets.length === 0 ? undefined : Math.min(...resets);
            // As when a task is first allocated, a long wait is for the parent to decide.
            if (
              executionId !== undefined &&
              error.exhausted === true &&
              (nextMs === undefined
                ? error.availableAt === null
                : nextMs - nowMs > MAX_SILENT_MODEL_WAIT_MS)
            ) {
              yield* skip("long-wait");
              return null;
            }
            // Shows when the thread goes on, and still resumes it if no other model frees up first.
            const own = limited.find(
              ({ selection, resetAtMs }) =>
                resetAtMs !== null && modelSelectionsEqual(selection, source.modelSelection),
            );
            if (executionId === undefined && own && thread.limitRecovery?.runId !== source.id) {
              const resetAt = latestRootProviderFailure(source, records.turnItems)!.resetAt!;
              yield* threads.dispatch({
                type: "thread.metadata.update",
                commandId: CommandId.make(`limit-arm-auto:${source.id}:${resetAt}`),
                threadId,
                limitRecovery: { runId: source.id, resetAt, autoResume: true },
              });
            }
            if (!error.retryable) {
              yield* Effect.logWarning("orchestration-v2.model-switch.unavailable", {
                threadId,
                sourceRunId,
                error: error.message,
              });
              return null;
            }
            const waits = [error.retryAfterMs, nextMs === undefined ? undefined : nextMs - nowMs];
            return yield* new ModelRoutingError({
              message: error.message,
              retryable: true,
              retryAfterMs: Math.min(...waits.filter((ms) => ms !== undefined), MAX_SWITCH_RETRY_MS),
            });
          }),
        ),
      );
      if (decision === null) return;
      if (parent !== undefined && decision.allocationId !== undefined)
        yield* threads.dispatch({
          type: "delegated_task.routing.switch",
          commandId: CommandId.make(`command:model-switch-task:${decision.allocationId}`),
          parentThreadId: parent,
          childThreadId: threadId,
          allocationId: decision.allocationId,
          selection: decision.selection,
          modelFamily: decision.modelFamily ?? "unknown",
          reason: decision.reason,
        });
      const model = (yield* providers.getProviders)
        .find(({ instanceId }) => instanceId === decision.selection.instanceId)
        ?.models.find(({ slug }) => slug === decision.selection.model);
      yield* threads.dispatch({
        ...modelSwitchMessage(sourceRunId, model?.name ?? decision.selection.model),
        threadId,
        modelSelection: decision.selection,
      });
      yield* Effect.logInfo("orchestration-v2.model-switch.dispatched", {
        threadId,
        sourceRunId,
        from: source.modelSelection.model,
        to: decision.selection.model,
      });
    });

    return OrchestrationEffectExecutorV2.of({
      execute: Effect.fn("ModelRoutingEffects.execute")(
        function* (effect, execution) {
          if (effect.request.type === "model-routing.switch") {
            const { sourceRunId } = effect.request;
            // Without a continuation, the parent still waits for this run's result.
            const settle = threads.recoverDelegatedTask(effect.threadId, {
              settledSwitchOf: sourceRunId,
            });
            return yield* switchModel(effect.threadId, sourceRunId).pipe(
              Effect.tapError((error) =>
                execution?.willRetry === false && !isModelRoutingWaiting(error)
                  ? settle
                  : Effect.void,
              ),
              Effect.andThen(settle),
            );
          }
          if (effect.request.type === "model-routing.allocate") {
            return yield* allocate(
              { ...effect, request: effect.request },
              execution?.willRetry === false,
            );
          }
          if (
            effect.request.type === "provider-turn.start" ||
            effect.request.type === "provider-turn.restart"
          ) {
            const runId = effect.request.runId;
            const child = yield* threads.getThreadRecords(effect.threadId, ["runs"], {
              runIds: [runId],
            });
            const run = child.runs.find((candidate) => candidate.id === runId);
            if (run?.status !== "starting") return yield* base.execute(effect, execution);
            const message =
              child.thread.lineage.relationshipToParent === "subagent" || run.userMessageId === null
                ? undefined
                : (yield* threads.getThreadRecords(effect.threadId, ["messages"], {
                    messageIds: [run.userMessageId],
                  })).messages.find((candidate) => candidate.id === run.userMessageId);
            const automatic =
              child.thread.lineage.relationshipToParent === "subagent" ||
              message?.createdBy !== "user" ||
              message?.creationSource === "server" ||
              message?.scheduledTaskId !== undefined;
            if (automatic) {
              const reason = yield* admission.blockedReason;
              if ((run?.resourceWaitReason ?? null) !== reason)
                yield* threads.dispatch({
                  type: "run.resources.update",
                  commandId: CommandId.make(`resources:${effect.id}:${digest(reason ?? "ready")}`),
                  threadId: effect.threadId,
                  runId,
                  reason,
                });
              if (reason !== null)
                return yield* new ModelRoutingError({ message: reason, retryable: true });
            }
            let allocationId: string | undefined;
            if (
              child.thread.delegatedFrom != null &&
              effect.threadId.startsWith(REMOTE_DELEGATE_PREFIX)
            ) {
              const allocation = yield* routing.remoteAllocation(effect.threadId);
              if (
                allocation?.localTargetRef == null ||
                run === undefined ||
                !modelSelectionsEqual(run.modelSelection, {
                  instanceId: ProviderInstanceId.make(allocation.localTargetRef),
                  model: allocation.model,
                  options: allocation.options,
                })
              ) {
                const cause = new ModelRoutingError({
                  message:
                    "The remote child's allocated model is no longer available for this run.",
                  retryable: false,
                });
                yield* starts.failStart({ threadId: effect.threadId, runId, cause });
                return;
              }
              allocationId = allocation.allocationId;
            } else if (
              child.thread.lineage.relationshipToParent === "subagent" &&
              child.thread.lineage.parentThreadId !== null
            ) {
              const parent = yield* threads.getThreadRecords(
                child.thread.lineage.parentThreadId,
                ["subagents"],
                { subagentChildThreadIds: [effect.threadId] },
              );
              const task = parent.subagents.find(
                (candidate) => candidate.childThreadId === effect.threadId,
              );
              if (task?.routing?.allocationId !== undefined) {
                allocationId = task.routing.allocationId;
                yield* routing.bind(allocationId, task.id, parent.thread.id);
              }
            }
            if (allocationId !== undefined) {
              // A start that fails ends its run, not the task: the child keeps its model for the next
              // restart attempt or a follow-up, until its task is closed.
              yield* routing.beforeStart({ allocationId, threadId: effect.threadId, runId }).pipe(
                Effect.tapError((error) =>
                  execution?.willRetry === false && !isModelRoutingWaiting(error)
                    ? starts.failStart({ threadId: effect.threadId, runId, cause: error })
                    : Effect.void,
                ),
              );
            }
          }
          return yield* base.execute(effect, execution);
        },
        (run, effect) =>
          run.pipe(
            Effect.mapError((cause) =>
              isExecutionError(cause)
                ? cause
                : new OrchestrationEffectExecutionError({
                    effectId: effect.id,
                    effectType: effect.request.type,
                    cause,
                  }),
            ),
          ),
      ),
    });
  }),
);
