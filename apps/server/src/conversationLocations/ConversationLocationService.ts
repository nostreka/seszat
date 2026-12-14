import {
  supportsConversationLocations,
  CommandId,
  RunId,
  ConversationLocationError,
  type ConversationLocationAttachment,
  type ConversationLocationChangeInput,
  type ConversationLocationOperation,
  type ConversationLocationsResult,
  type SourceLocation,
  type LocationId,
  type OrchestrationV2PreparedWorkspace,
  type ProviderInstanceId,
  type ThreadId,
} from "@seszat/contracts";
import { formatConversationContext } from "@seszat/shared/conversationContext";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { ManagedProjectFolders } from "../project/ManagedProjectFolders.ts";
import { EffectOutboxV2 } from "../orchestration-v2/EffectOutbox.ts";
import { ProviderAdapterRegistryV2 } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { SourceLocationRegistry } from "../sourceRecording/SourceLocationRegistry.ts";
import { SourceLocationStore } from "../sourceRecording/SourceLocationStore.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import {
  WorkingLocationPreparation,
  type WorkingLocationPreparationInput,
} from "../workspace/WorkingLocationPreparation.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { RepositoryIdentityResolver } from "../project/RepositoryIdentityResolver.ts";
import { continueAsRepository } from "./ConversationContextService.ts";
import { ConversationLocationStore } from "./ConversationLocationStore.ts";
import { LocationInstructions } from "./LocationInstructions.ts";

const isLocationError = Schema.is(ConversationLocationError);

export class ConversationLocationService extends Context.Service<
  ConversationLocationService,
  {
    readonly requireProviderSupport: (
      instanceId: ProviderInstanceId,
    ) => Effect.Effect<void, ConversationLocationError>;
    readonly change: (
      input: ConversationLocationChangeInput,
    ) => Effect.Effect<
      ConversationLocationOperation & { readonly context: string },
      ConversationLocationError
    >;
    readonly request: (
      input: ConversationLocationChangeInput,
    ) => Effect.Effect<ConversationLocationOperation, ConversationLocationError>;
    readonly retry: (input: {
      readonly threadId: ThreadId;
      readonly commandId: CommandId;
    }) => Effect.Effect<ConversationLocationOperation, ConversationLocationError>;
    readonly read: (
      threadId: ThreadId,
    ) => Effect.Effect<ConversationLocationsResult, ConversationLocationError>;
    /**
     * Prepare a child-owned worktree without attaching it to the parent; siblings
     * must not share a Git index. `operationId` makes retries reuse verified preparation.
     */
    readonly prepareDelegatedWorkspace: (input: {
      readonly operationId: CommandId;
      readonly parentThreadId: ThreadId;
      readonly sourceLocationId: LocationId;
      readonly branch?: string | undefined;
      readonly baseRef?: string | undefined;
    }) => Effect.Effect<OrchestrationV2PreparedWorkspace, ConversationLocationError>;
    readonly execute: (operationId: CommandId) => Effect.Effect<void, ConversationLocationError>;
    readonly awaitResult: (
      operationId: CommandId,
    ) => Effect.Effect<ConversationLocationOperation, ConversationLocationError>;
  }
>()("@seszat/server/conversationLocations/ConversationLocationService") {}

const fail = (message: string) => new ConversationLocationError({ message });
const errorText = (error: unknown) => userFacingDispatchErrorMessage(error) ?? String(error);
const wrap = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.mapError((error) => (isLocationError(error) ? error : fail(errorText(error)))),
  );

export const layer = Layer.effect(
  ConversationLocationService,
  Effect.gen(function* () {
    const store = yield* ConversationLocationStore;
    const sourceStore = yield* SourceLocationStore;
    const recording = yield* SourceRecordingService;
    const registry = yield* SourceLocationRegistry;
    const preparation = yield* WorkingLocationPreparation;
    const instructions = yield* LocationInstructions;
    const threads = yield* ThreadManagementService;
    const providers = yield* ProviderAdapterRegistryV2;
    const outbox = yield* EffectOutboxV2;
    const sql = yield* SqlClient.SqlClient;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const scratch = yield* ManagedProjectFolders;
    const git = yield* GitVcsDriver;
    const repositories = yield* RepositoryIdentityResolver;
    const waiters = new Map<CommandId, Deferred.Deferred<void>>();
    const settled = Effect.fn("ConversationLocationService.settled")(function* (id: CommandId) {
      const waiter = waiters.get(id);
      waiters.delete(id);
      if (waiter) yield* Deferred.succeed(waiter, undefined);
    });

    const loadThread = Effect.fn("ConversationLocationService.loadThread")(function* (
      threadId: ThreadId,
    ) {
      const projection = yield* threads.getThreadProjection(threadId);
      if (projection.thread.deletedAt !== null || projection.thread.archivedAt !== null)
        return yield* fail("Reopen this conversation before changing its locations.");
      return projection;
    });
    const locationById = Effect.fn("ConversationLocationService.locationById")(function* (
      id: SourceLocation["id"],
    ) {
      const row = yield* sourceStore.get(id);
      if (row === null || row.releasePending)
        return yield* fail(`Location '${id}' is unavailable.`);
      yield* registry.validate(row.location);
      return row.location;
    });
    const requireProviderSupport = Effect.fn("ConversationLocationService.requireProviderSupport")(
      (instanceId: ProviderInstanceId) =>
        wrap(
          Effect.gen(function* () {
            const adapter = yield* providers.get(instanceId);
            if (!supportsConversationLocations(adapter.driver))
              return yield* fail(
                "The selected provider does not support attached working locations. Choose Codex, Claude, or Antigravity.",
              );
          }),
        ),
    );
    const requireSupported = Effect.fn("ConversationLocationService.requireSupported")(function* (
      threadId: ThreadId,
    ) {
      const { thread } = yield* loadThread(threadId);
      yield* requireProviderSupport(thread.modelSelection.instanceId);
    });
    // The outbox processes location changes in order on the conversation's effect lane.
    const enqueue = (operation: ConversationLocationOperation, suffix: string) =>
      outbox.enqueue([
        {
          id: `effect:conversation-location:${operation.commandId}:${suffix}`,
          commandId: operation.commandId,
          threadId: operation.threadId,
          request: { type: "conversation.location.change", operationId: operation.commandId },
        },
      ]);

    const request = Effect.fn("ConversationLocationService.request")(
      (input: ConversationLocationChangeInput) =>
        wrap(
          Effect.gen(function* () {
            yield* requireSupported(input.threadId);
            const operation: ConversationLocationOperation = {
              ...input,
              requestedAt: DateTime.formatIso(yield* DateTime.now),
              status: "pending",
              preparation: null,
              revision: null,
              attachmentId: null,
              sourceRunId: null,
              continuationRunId: null,
              error: null,
            };
            yield* sql.withTransaction(
              Effect.gen(function* () {
                yield* store.createOperation(operation);
                if ((yield* store.operation(input.commandId))?.status === "pending")
                  yield* enqueue(operation, "initial");
              }),
            );
            yield* outbox.notifyAvailable();
            return (yield* store.operation(input.commandId))!;
          }),
        ),
    );

    const execute = Effect.fn("ConversationLocationService.execute")((operationId: CommandId) =>
      wrap(
        Effect.gen(function* () {
          let operation = yield* store.operation(operationId);
          if (operation === null)
            return yield* fail(`Location operation '${operationId}' was not found.`);
          if (operation.status === "ready") return;
          const threadId = operation.threadId;
          const update = (patch: Partial<ConversationLocationOperation>) => {
            operation = { ...operation!, ...patch };
            return store.updateOperation(operation);
          };
          const projection = yield* loadThread(threadId);
          yield* requireProviderSupport(projection.thread.modelSelection.instanceId);
          const now = DateTime.formatIso(yield* DateTime.now);
          let snapshot =
            operation.revision === null
              ? null
              : yield* store.snapshot(threadId, operation.revision);
          if (snapshot === null) {
            yield* update({ status: "preparing", error: null });
            const current = yield* store.current(threadId);
            let attachments = [...(yield* store.attachments(threadId))];
            const locations = new Map<SourceLocation["id"], SourceLocation>();
            for (const attachment of attachments) {
              // Detach refers to the durable link, including a directory that no
              // longer exists. Only the locations kept for future work need validation.
              if (
                operation.change.type === "detach" &&
                attachment.id === operation.change.attachmentId
              )
                continue;
              if (operation.change.type === "detach") {
                const recorded = current?.locations.find(
                  (entry) => entry.attachmentId === attachment.id,
                );
                if (recorded) {
                  locations.set(attachment.locationId, recorded.location);
                  continue;
                }
              }
              const row = yield* sourceStore.get(attachment.locationId);
              if (row === null || row.releasePending)
                return yield* fail(`Location '${attachment.locationId}' is unavailable.`);
              if (
                attachment.role === "working" &&
                (yield* registry.isRetainedMissing(row.location))
              ) {
                attachments = attachments.map((entry) =>
                  entry.id === attachment.id ? { ...entry, detachedAt: now } : entry,
                );
                continue;
              }
              const location = yield* registry.resolveCurrent(row.location, attachment.role);
              if (location.id !== attachment.locationId) {
                const next = continueAsRepository(attachment, location, now);
                attachments = attachments.map((entry) =>
                  entry.id === attachment.id ? next.detached : entry,
                );
                attachments.push(next.attachment);
              }
              locations.set(location.id, location);
            }
            let executionCwd = current?.executionCwd ?? null;
            if (
              executionCwd === null &&
              projection.thread.projectId === null &&
              projection.thread.worktreePath === null
            ) {
              executionCwd = projection.thread.workspaceRoot;
            }
            if (executionCwd === null) {
              const { projectId } = yield* scratch.ensureScratchProject;
              const thread = projection.thread;
              // Historical projectless conversations and Scratch launches already
              // own their neutral folder. Attaching a location must not move their files.
              executionCwd =
                thread.worktreePath === null && thread.projectId === projectId
                  ? thread.workspaceRoot
                  : null;
              if (executionCwd === null) {
                const folder = yield* scratch.folderForThread({
                  projectId,
                  threadId,
                  text: thread.title,
                  ownerSubject: thread.ownerSubject,
                });
                if (Option.isNone(folder))
                  return yield* fail("Scratch is unavailable for this conversation.");
                executionCwd = folder.value;
              }
            }
            if (current === null) {
              // Preserve the old explicit binding on first conversion; the catalogue is
              // never evidence of where a historical conversation actually worked.
              const oldCwd = projection.thread.workspaceRoot;
              if (
                oldCwd !== null &&
                path.resolve(oldCwd) !== path.resolve(executionCwd) &&
                (yield* fs.exists(oldCwd))
              ) {
                const role = (yield* registry.isForgeMirror(oldCwd)) ? "reference" : "working";
                const location = yield* registry.adopt({ cwd: oldCwd, mode: role });
                if (
                  !attachments.some(
                    (entry) => entry.detachedAt === null && entry.locationId === location.id,
                  )
                ) {
                  const attachmentId = CommandId.make(`${operationId}:existing:${location.id}`);
                  // This directory already belongs to the running conversation. Preserve
                  // its baseline without rerunning setup alongside the existing runtime.
                  const baseline =
                    role === "reference"
                      ? null
                      : yield* recording.prepare({
                          threadId,
                          runId: null,
                          cwd: location.cwd,
                          baselineKey: `context:${attachmentId}`,
                        });
                  if (baseline && baseline.locationId !== location.id)
                    return yield* fail(
                      "The existing working directory changed while its context was being captured.",
                    );
                  const existing: ConversationLocationAttachment = {
                    id: attachmentId,
                    threadId,
                    locationId: location.id,
                    role,
                    projectId: projection.thread.projectId,
                    baselineId: baseline?.id ?? null,
                    worktreePath: projection.thread.worktreePath,
                    attachedAt: now,
                    detachedAt: null,
                  };
                  // The old binding is already active. Keep it detachable even if discovery
                  // fails; the requested locations and instruction context still publish atomically.
                  yield* store.preserveExistingBinding(existing);
                  attachments.push(existing);
                  locations.set(location.id, location);
                }
              }
              yield* fs.makeDirectory(executionCwd, { recursive: true });
              const probe = yield* git.execute({
                cwd: executionCwd,
                args: ["rev-parse", "--show-toplevel"],
                operation: "conversation.neutral-directory",
                allowNonZeroExit: true,
              });
              if (probe.exitCode === 0 || !probe.stderr.includes("not a git repository"))
                return yield* fail(
                  "Conversation context needs Seszat's data directory outside a Git repository.",
                );
            }

            const change = operation.change;
            if (change.type === "detach") {
              const target = attachments.find((entry) => entry.id === change.attachmentId);
              if (!target)
                return yield* fail("This attachment is not active in this conversation.");
              attachments = attachments.map((entry) =>
                entry.id === target.id ? { ...entry, detachedAt: now } : entry,
              );
            } else if (change.type === "attach" || change.type === "prepare") {
              let source: WorkingLocationPreparationInput["source"];
              let sourceLocation: SourceLocation;
              let projectId = change.type === "attach" ? (change.projectId ?? null) : null;
              const role = change.type === "prepare" ? "working" : change.role;
              if (change.type === "attach") {
                sourceLocation =
                  change.source.type === "location"
                    ? yield* locationById(change.source.locationId)
                    : yield* registry.adopt({ cwd: change.source.cwd, mode: change.role });
                source = {
                  type: role === "working" ? "directory" : "reference",
                  path: sourceLocation.cwd,
                };
              } else {
                if ("source" in change) {
                  sourceLocation = yield* registry.adopt({
                    cwd: change.source.cwd,
                    mode: "reference",
                  });
                  projectId =
                    attachments.find(
                      (entry) =>
                        entry.locationId === sourceLocation.id && entry.detachedAt === null,
                    )?.projectId ?? null;
                } else {
                  const reference = attachments.find(
                    (entry) => entry.locationId === change.sourceLocationId,
                  );
                  if (!reference)
                    return yield* fail("Select a repository attached to this conversation.");
                  projectId = reference.projectId;
                  sourceLocation = yield* locationById(change.sourceLocationId);
                }
                if (sourceLocation.gitDirectory === null)
                  return yield* fail(
                    "Ordinary folders can be attached directly for work; they do not have Git worktrees.",
                  );
                const remoteName = yield* git.resolvePrimaryRemoteName(sourceLocation.cwd);
                const baseRef =
                  change.baseRef ??
                  (yield* git.resolveDefaultBranchName(sourceLocation.cwd, remoteName));
                if (baseRef === null)
                  return yield* fail("Select the repository branch to prepare.");
                source = {
                  type: "worktree",
                  repositoryRoot: sourceLocation.cwd,
                  baseRef,
                  remoteName,
                  ...(change.branch === undefined ? {} : { branch: change.branch }),
                  ...(operation.preparation?.baseCommit
                    ? { pinnedCommit: operation.preparation.baseCommit }
                    : {}),
                  ...(operation.preparation
                    ? {
                        knownPath: operation.preparation.cwd,
                        ...(operation.preparation.branch
                          ? { branch: operation.preparation.branch }
                          : {}),
                      }
                    : {}),
                };
              }
              if (
                role === "working" &&
                sourceLocation.kind === "forge-mirror" &&
                change.type === "attach"
              )
                return yield* fail(
                  "Forge mirrors are reference-only. Prepare a separate worktree for changes.",
                );
              const prepared = yield* preparation.prepare({
                operationId,
                threadId,
                source,
                ...(change.type === "attach" && change.preparedWorktree ? { runSetup: false } : {}),
                ...(projectId === null ? {} : { projectId }),
                onResolved: (resolved) => update({ preparation: resolved }),
              });
              const location = yield* registry.adopt({ cwd: prepared.cwd, mode: role });
              if (prepared.baseline && prepared.baseline.locationId !== location.id)
                return yield* fail(
                  "The prepared location changed during setup. Retry after checking the directory.",
                );
              const existing = attachments.find(
                (entry) =>
                  entry.locationId === location.id &&
                  entry.role === role &&
                  entry.detachedAt === null,
              );
              // A location has one current role in this conversation. Preserve the old
              // link as history when the caller explicitly changes that role.
              attachments = attachments.map((entry) =>
                entry.locationId === location.id && entry.role !== role
                  ? { ...entry, detachedAt: now }
                  : entry,
              );
              const attachment: ConversationLocationAttachment = existing ?? {
                id: operationId,
                threadId,
                locationId: location.id,
                role,
                projectId,
                baselineId: prepared.baseline?.id ?? null,
                worktreePath:
                  prepared.worktreePath ??
                  (change.type === "attach" &&
                  change.preparedWorktree &&
                  location.gitDirectory !== location.gitCommonDirectory
                    ? location.cwd
                    : null),
                attachedAt: now,
                detachedAt: null,
              };
              if (!existing) attachments.push(attachment);
              locations.set(location.id, location);
              yield* update({ attachmentId: attachment.id });
            }
            snapshot = {
              threadId,
              revision: (current?.revision ?? 0) + 1,
              createdAt: now,
              executionCwd,
              locations: yield* Effect.forEach(
                attachments.filter((entry) => entry.detachedAt === null),
                (entry) =>
                  Effect.gen(function* () {
                    const location = locations.get(entry.locationId)!;
                    return {
                      attachmentId: entry.id,
                      location,
                      role: entry.role,
                      baselineId: entry.baselineId,
                      instructions:
                        (change.type === "detach"
                          ? current?.locations.find((item) => item.attachmentId === entry.id)
                              ?.instructions
                          : undefined) ?? (yield* instructions.read(location)),
                    };
                  }),
              ),
            };
            const active = yield* sql<{ run_id: string }>`
              SELECT run_id FROM orchestration_v2_projection_runs
              WHERE thread_id = ${threadId} AND status IN ('preparing', 'starting', 'running', 'waiting')
              ORDER BY ordinal DESC LIMIT 1`;
            const sourceRunId = active[0] ? RunId.make(active[0].run_id) : null;
            if (sourceRunId !== null) {
              const recorded = new Set(
                (yield* sourceStore.forRun(threadId, sourceRunId)).map(
                  (baseline) => baseline.locationId,
                ),
              );
              for (const entry of snapshot.locations) {
                if (entry.role !== "working" || recorded.has(entry.location.id)) continue;
                const baseline = yield* recording.prepare({
                  threadId,
                  runId: sourceRunId,
                  cwd: entry.location.cwd,
                  baselineKey: `context:${entry.attachmentId}:${sourceRunId}`,
                });
                if (baseline.locationId !== entry.location.id)
                  return yield* fail(
                    "The working location changed while its baseline was captured.",
                  );
              }
            }
            const published = snapshot;
            yield* sql.withTransaction(
              Effect.gen(function* () {
                operation = {
                  ...operation!,
                  sourceRunId,
                  revision: published.revision,
                  status: "applying",
                  error: null,
                };
                yield* store.publish({ operation, attachments, snapshot: published });
                if (sourceRunId !== null)
                  yield* store.bindRun({
                    threadId,
                    runId: sourceRunId,
                    revision: published.revision,
                  });
              }),
            );
          }

          if (
            projection.thread.workspaceRoot !== snapshot.executionCwd ||
            projection.thread.worktreePath !== null
          ) {
            yield* threads.dispatch({
              type: "thread.metadata.update",
              commandId: CommandId.make(`${operationId}:neutral`),
              threadId,
              workspaceRoot: snapshot.executionCwd,
              worktreePath: null,
              branch: null,
            });
          }
          if (operation.continuationRunId !== null) {
            const held = projection.runs.find(
              (run) =>
                run.id === operation!.continuationRunId &&
                run.status === "queued" &&
                run.preparationHeld === true,
            );
            if (held !== undefined) {
              yield* threads.dispatch({
                type: "queued-run.cancel",
                commandId: CommandId.make(`${operationId}:cancel-continuation`),
                threadId,
                runId: held.id,
              });
            }
          }
          yield* update({ status: "ready", error: null });
        }).pipe(
          Effect.tapError((error) =>
            Effect.gen(function* () {
              const operation = yield* store.operation(operationId);
              if (operation !== null && operation.status !== "ready")
                yield* store.updateOperation({
                  ...operation,
                  status: "failed",
                  error: errorText(error),
                });
            }),
          ),
          Effect.ensuring(settled(operationId)),
        ),
      ),
    );

    const prepareDelegatedWorkspace = Effect.fn(
      "ConversationLocationService.prepareDelegatedWorkspace",
    )(function* (input: {
      readonly operationId: CommandId;
      readonly parentThreadId: ThreadId;
      readonly sourceLocationId: LocationId;
      readonly branch?: string | undefined;
      readonly baseRef?: string | undefined;
    }) {
      // The parent can only hand out a repository it actually holds, so the
      // choice stays inside the context the parent can see.
      const context = yield* store.current(input.parentThreadId);
      const entry = context?.locations.find(
        (candidate) => candidate.location.id === input.sourceLocationId,
      );
      if (entry === undefined)
        return yield* fail("Select a location attached to this conversation to prepare.");
      const sourceLocation = yield* locationById(input.sourceLocationId);
      if (sourceLocation.gitDirectory === null)
        return yield* fail(
          "Ordinary folders have no Git worktrees; delegate them as a shared location instead.",
        );
      const attachment = (yield* store.attachments(input.parentThreadId)).find(
        (candidate) => candidate.id === entry.attachmentId,
      );
      const remoteName = yield* git.resolvePrimaryRemoteName(sourceLocation.cwd);
      const baseRef =
        input.baseRef ?? (yield* git.resolveDefaultBranchName(sourceLocation.cwd, remoteName));
      if (baseRef === null) return yield* fail("Select the repository branch to prepare.");
      const projectId = attachment?.projectId ?? null;
      const prepared = yield* preparation.prepare({
        operationId: input.operationId,
        threadId: input.parentThreadId,
        source: {
          type: "worktree",
          repositoryRoot: sourceLocation.cwd,
          baseRef,
          remoteName,
          ...(input.branch === undefined ? {} : { branch: input.branch }),
        },
        ...(projectId === null ? {} : { projectId }),
      });
      const location = yield* registry.adopt({ cwd: prepared.cwd, mode: "working" });
      if (prepared.baseline && prepared.baseline.locationId !== location.id)
        return yield* fail(
          "The prepared location changed during setup. Retry after checking the directory.",
        );
      return {
        location,
        executionCwd: prepared.cwd,
        projectId,
        baselineId: prepared.baseline?.id ?? null,
        worktreePath: prepared.worktreePath,
        branch: prepared.branch,
      } satisfies OrchestrationV2PreparedWorkspace;
    });

    const awaitResult = Effect.fn("ConversationLocationService.awaitResult")(
      (operationId: CommandId) =>
        wrap(
          Effect.gen(function* () {
            const waiter = waiters.get(operationId) ?? Deferred.makeUnsafe<void>();
            waiters.set(operationId, waiter);
            const before = yield* store.operation(operationId);
            if (before === null || before.status === "ready" || before.status === "failed") {
              yield* settled(operationId);
              return before ?? (yield* fail("Location operation was not found."));
            }
            yield* Deferred.await(waiter);
            const result = yield* store.operation(operationId);
            if (result === null)
              return yield* fail("Location operation disappeared before completion.");
            return result;
          }),
        ),
    );

    const retry = Effect.fn("ConversationLocationService.retry")(
      (input: Pick<ConversationLocationChangeInput, "threadId" | "commandId">) =>
        wrap(
          Effect.gen(function* () {
            yield* requireSupported(input.threadId);
            const next = yield* sql.withTransaction(
              Effect.gen(function* () {
                const operation = yield* store.operation(input.commandId);
                if (operation === null || operation.threadId !== input.threadId)
                  return yield* fail("Location operation not found in this conversation.");
                if (operation.status !== "failed") return operation;
                const requestedAt = DateTime.formatIso(yield* DateTime.now);
                const next = {
                  ...operation,
                  requestedAt,
                  status: "pending" as const,
                  error: null,
                };
                yield* store.updateOperation(next);
                yield* enqueue(next, requestedAt);
                return next;
              }),
            );
            yield* outbox.notifyAvailable();
            return next;
          }),
        ),
    );

    const change = Effect.fn("ConversationLocationService.change")(
      (input: ConversationLocationChangeInput) =>
        wrap(
          Effect.gen(function* () {
            const requested = yield* request(input);
            if (requested.status === "failed") yield* retry(input);
            const operation = yield* awaitResult(input.commandId);
            if (operation.status !== "ready" || operation.revision === null)
              return yield* fail(operation.error ?? "Location change failed.");
            const snapshot = yield* store.snapshot(input.threadId, operation.revision);
            if (snapshot === null)
              return yield* fail("The prepared location context is unavailable.");
            return { ...operation, context: formatConversationContext(snapshot) };
          }),
        ),
    );

    return ConversationLocationService.of({
      requireProviderSupport,
      request,
      change,
      execute,
      retry,
      awaitResult,
      prepareDelegatedWorkspace: Effect.fn("ConversationLocationService.prepareDelegatedWorkspace")(
        (input) => wrap(prepareDelegatedWorkspace(input)),
      ),
      read: Effect.fn("ConversationLocationService.read")((threadId) =>
        wrap(
          Effect.gen(function* () {
            yield* threads.getThreadProjection(threadId);
            // Read one revision before leaving SQLite to inspect the working directories.
            const { attachments, ...snapshot } = yield* sql.withTransaction(
              Effect.gen(function* () {
                const attachments = yield* Effect.forEach(
                  yield* store.attachments(threadId),
                  (attachment) =>
                    Effect.gen(function* () {
                      const row = yield* sourceStore.get(attachment.locationId);
                      if (!row)
                        return yield* fail(
                          `Recorded location '${attachment.locationId}' is missing.`,
                        );
                      return { attachment, location: row.location };
                    }),
                );
                return {
                  attachments,
                  desiredRevision: (yield* store.current(threadId))?.revision ?? null,
                  appliedRevision: yield* store.appliedRevision(threadId),
                  operations: yield* store.operations(threadId),
                };
              }),
            );
            const rows = yield* Effect.forEach(
              attachments,
              ({ attachment, location }) =>
                Effect.gen(function* () {
                  const inspectGit =
                    attachment.detachedAt === null && location.gitDirectory !== null;
                  const repository = inspectGit ? yield* repositories.resolve(location.cwd) : null;
                  const branch = !inspectGit
                    ? null
                    : yield* git
                        .execute({
                          operation: "workspace branch",
                          cwd: location.cwd,
                          args: ["symbolic-ref", "--quiet", "--short", "HEAD"],
                          allowNonZeroExit: true,
                        })
                        .pipe(
                          Effect.map((result) =>
                            result.exitCode === 0 ? result.stdout.trim() || null : null,
                          ),
                          Effect.orElseSucceed(() => null),
                        );
                  return { attachment, location, repository, branch };
                }),
              { concurrency: 4 },
            );
            return { threadId, attachments: rows, ...snapshot };
          }),
        ),
      ),
    });
  }),
);
