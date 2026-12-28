import {
  supportsConversationLocations,
  CommandId,
  RunId,
  ConversationLocationError,
  type ManagedReference,
  type ConversationContextSnapshot,
  type ConversationLocationAttachment,
  type ConversationLocationChangeInput,
  type ConversationLocationOperation,
  type ConversationLocationsResult,
  type SourceLocation,
  type LocationId,
  type OrchestrationV2PreparedWorkspace,
  type ProjectId,
  type ProviderInstanceId,
  type RepositoryIdentity,
  type ThreadId,
} from "@seszat/contracts";
import { formatConversationContext } from "@seszat/shared/conversationContext";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as NodeSqliteClient from "@seszat/shared/nodeSqliteClient";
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

import { ServerConfig } from "../config.ts";
import { ManagedProjectFolders } from "../project/ManagedProjectFolders.ts";
import { EffectOutboxV2 } from "../orchestration-v2/EffectOutbox.ts";
import { ProviderAdapterRegistryV2 } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { userFacingDispatchErrorMessage } from "../orchestration-v2/UserFacingErrors.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import {
  sameGitCommonDirectory,
  SourceLocationRegistry,
} from "../sourceRecording/SourceLocationRegistry.ts";
import { SourceLocationStore } from "../sourceRecording/SourceLocationStore.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import {
  WorkingLocationPreparation,
  type WorkingLocationPreparationInput,
} from "../workspace/WorkingLocationPreparation.ts";
import {
  cleanupUnfinishedDelegatedWorkspace,
  makeDelegatedWorkspacePreparationStore,
  type DelegatedWorkspacePreparationState,
} from "../workspace/WorkingLocationPreparationDelegatedState.ts";
import { RepositoryIdentityResolver } from "../project/RepositoryIdentityResolver.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { continueAsRepository, readOrExplain } from "./ConversationContextService.ts";
import { ConversationLocationStore } from "./ConversationLocationStore.ts";
import { LocationInstructions } from "./LocationInstructions.ts";
import { makeManagedReferences } from "./ManagedReferences.ts";
import { withManagedReferenceLock } from "./ManagedReferencePaths.ts";
import {
  RepositoryCheckouts,
  repositoryStorageKey,
  resolveCheckoutBase,
} from "./RepositoryCheckouts.ts";

const isLocationError = Schema.is(ConversationLocationError);

export class ConversationLocationService extends Context.Service<
  ConversationLocationService,
  {
    readonly requireProviderSupport: (
      instanceId: ProviderInstanceId,
    ) => Effect.Effect<void, ConversationLocationError>;
    /**
     * Applies the change and returns the conversation's current location context. The reply
     * is the delivery: `runId` names the run whose agent receives `contextRevision`.
     */
    readonly change: (
      input: ConversationLocationChangeInput,
      runId: RunId | null,
    ) => Effect.Effect<
      ConversationLocationOperation & {
        readonly context: string;
        readonly contextRevision: number;
      },
      ConversationLocationError
    >;
    readonly request: (
      input: ConversationLocationChangeInput,
    ) => Effect.Effect<ConversationLocationOperation, ConversationLocationError>;
    readonly retry: (input: {
      readonly threadId: ThreadId;
      readonly commandId: CommandId;
    }) => Effect.Effect<ConversationLocationOperation, ConversationLocationError>;
    readonly changes: ConversationLocationStore["Service"]["changes"];
    readonly attachedCwd: (
      threadId: ThreadId,
      locationId: LocationId,
    ) => Effect.Effect<string | null, ConversationLocationError>;
    readonly operation: (
      threadId: ThreadId,
      commandId: CommandId,
    ) => Effect.Effect<ConversationLocationOperation | null, ConversationLocationError>;
    readonly read: (
      threadId: ThreadId,
    ) => Effect.Effect<ConversationLocationsResult, ConversationLocationError>;
    /**
     * Whether `sourceLocationId` is an expired working location of `threadId` or an active
     * reference for the same repository, so re-preparing it stays within this conversation.
     */
    readonly isExpiredLocationPrepare: (
      threadId: ThreadId,
      sourceLocationId: LocationId,
    ) => Effect.Effect<boolean, ConversationLocationError>;
    /**
     * Validate a delegated worktree request from SQLite metadata before model allocation,
     * without fetching or creating a worktree on disk.
     */
    readonly resolveDelegatedWorkspaceMetadata: (input: {
      readonly parentThreadId: ThreadId;
      readonly sourceLocationId: LocationId;
      readonly contextRevision?: number | null | undefined;
    }) => Effect.Effect<{ readonly projectId: ProjectId | null }, ConversationLocationError>;
    /**
     * Prepare a child-owned worktree without attaching it to the parent; siblings
     * must not share a Git index. `operationId` makes retries reuse verified preparation
     * and resume from the last completed step without repeating confirmed setup.
     */
    readonly prepareDelegatedWorkspace: (input: {
      readonly operationId: CommandId;
      readonly parentThreadId: ThreadId;
      readonly sourceLocationId: LocationId;
      readonly contextRevision?: number | null | undefined;
      readonly branch?: string | undefined;
      readonly baseRef?: string | undefined;
    }) => Effect.Effect<OrchestrationV2PreparedWorkspace, ConversationLocationError>;
    /** Drop saved preparation progress once the created child thread owns the workspace. */
    readonly completeDelegatedWorkspace: (input: {
      readonly operationId: CommandId;
    }) => Effect.Effect<void, ConversationLocationError>;
    /**
     * Clean up an unfinished delegated workspace preparation after cancellation or permanent
     * failure, removing only a worktree created by this operation that remains unowned and unmodified.
     */
    readonly cleanupDelegatedWorkspace: (input: {
      readonly operationId: CommandId;
      readonly parentThreadId: ThreadId;
    }) => Effect.Effect<void, ConversationLocationError>;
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
    const config = yield* ServerConfig;
    const scratch = yield* ManagedProjectFolders;
    const git = yield* GitVcsDriver;
    const repositories = yield* RepositoryIdentityResolver;
    const checkouts = yield* RepositoryCheckouts;
    const platform = yield* HostProcess.Platform;
    const sameRepository = (
      a: { readonly location: SourceLocation; readonly repository?: RepositoryIdentity | null },
      b: { readonly location: SourceLocation; readonly repository?: RepositoryIdentity | null },
    ): boolean =>
      a.location.id === b.location.id ||
      sameGitCommonDirectory(platform, a.location, b.location) ||
      (a.repository?.canonicalKey !== undefined &&
        b.repository?.canonicalKey !== undefined &&
        a.repository.canonicalKey.toLowerCase() === b.repository.canonicalKey.toLowerCase());
    const delegatedState = makeDelegatedWorkspacePreparationStore({ config, fs, path });
    // A base the repository has locally (branch, tag or commit) is used as Git reads it, so a
    // parent's unpushed branch works. An omitted base, `<remote>/<branch>`, a name the repository
    // lacks and a default branch without commits of its own start from the fetched remote branch.
    const baseRemoteName = Effect.fn("ConversationLocationService.baseRemoteName")(function* (
      cwd: string,
      baseRef: string | undefined,
    ) {
      if (baseRef === undefined) return yield* git.resolvePrimaryRemoteName(cwd);
      const base = yield* resolveCheckoutBase(git, cwd, baseRef);
      return base ? base.remoteName : yield* git.resolvePrimaryRemoteName(cwd);
    });
    const managed = makeManagedReferences({ config, git, fs, path });
    // A reference names the source the caller can see. Writable worktrees and
    // recording hooks belong to a normal repository, never to the read store.
    const workingSource = Effect.fn("ConversationLocationService.workingSource")(function* (
      location: SourceLocation,
      attachment: ConversationLocationAttachment | undefined,
      base: string | undefined,
      savedRoot?: string,
    ) {
      const pin = attachment?.managedReference ?? (yield* managed.fromPath(location));
      if (!pin) return { location, selected: undefined };
      const identity =
        attachment?.referenceRepository ?? (yield* repositories.resolve(location.cwd));
      if (!identity) return yield* fail("Cannot identify the repository of the managed reference.");
      const remote = identity.locator.remoteUrl;
      const exact = base === pin.commitSha;
      const root = savedRoot ?? (yield* checkouts.locate(remote, exact ? undefined : base));
      const actual = yield* repositories.resolve(root);
      if (
        !actual ||
        repositoryStorageKey(actual.locator.remoteUrl) !== repositoryStorageKey(remote) ||
        (yield* registry.isForgeMirror(root))
      )
        return yield* fail("The selected working repository has changed.");
      const ordinary = yield* registry.adopt({ cwd: root, mode: "reference" });
      if (savedRoot) return { location: ordinary, selected: undefined };
      if (exact) {
        const common = location.gitCommonDirectory;
        if (!common || !(yield* fs.exists(common)))
          return yield* fail("The original reference store is unavailable.");
        const storeRoot = path.dirname(common);
        yield* registry.validateRepository(location);
        if (!(yield* registry.isForgeMirror(storeRoot)))
          return yield* fail("The reference store changed.");
        yield* managed.driver.ensureStore(storeRoot, remote);
        yield* managed.driver.transferCommit(storeRoot, ordinary.cwd, pin.commitSha);
      }
      if (base !== undefined) return { location: ordinary, selected: undefined };
      const remoteName = actual.locator.remoteName;
      const head = yield* managed.driver.fetchDefault(ordinary.cwd, remoteName);
      return {
        location: ordinary,
        selected: { baseCommit: head.commitSha, targetRef: remoteName + "/" + head.branch },
      };
    });
    const waiters = new Map<
      CommandId,
      { readonly deferred: Deferred.Deferred<void>; count: number }
    >();
    const settled = Effect.fn("ConversationLocationService.settled")(function* (id: CommandId) {
      const waiter = waiters.get(id);
      waiters.delete(id);
      if (waiter) yield* Deferred.succeed(waiter.deferred, undefined);
    });
    const resolvePreparedLocation = Effect.fn(
      "ConversationLocationService.resolvePreparedLocation",
    )(function* (
      prepared: {
        readonly cwd: string;
        readonly baseline: { readonly locationId: LocationId } | null;
        readonly setupScript: { readonly status: string } | null;
      },
      role: "working" | "reference",
      alreadyAdopted?: SourceLocation,
    ) {
      const setupRan =
        prepared.setupScript !== null &&
        (prepared.setupScript.status === "started" || prepared.setupScript.status === "completed");
      if (!setupRan) {
        if (prepared.baseline !== null) {
          const stored = yield* sourceStore.get(prepared.baseline.locationId);
          if (
            stored !== null &&
            !stored.releasePending &&
            stored.location.cwd === prepared.cwd &&
            (role === "reference" || stored.health.state !== "read-only")
          ) {
            return stored.location;
          }
        } else if (alreadyAdopted !== undefined && alreadyAdopted.cwd === prepared.cwd) {
          return alreadyAdopted;
        }
      }
      const location = yield* registry.adopt({ cwd: prepared.cwd, mode: role });
      if (prepared.baseline && prepared.baseline.locationId !== location.id)
        return yield* fail(
          "The prepared location changed during setup. Retry after checking the directory.",
        );
      return location;
    });

    const loadThread = Effect.fn("ConversationLocationService.loadThread")(function* (
      threadId: ThreadId,
    ) {
      const projection = yield* threads.getThreadRecords(threadId, []);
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

    // A run observes its own baseline of every working location it is given.
    const ensureRunBaselines = Effect.fn("ConversationLocationService.ensureRunBaselines")(
      function* (snapshot: ConversationContextSnapshot, runId: RunId) {
        const recorded = new Set(
          (yield* sourceStore.locationsForRun(snapshot.threadId, runId)).map(
            (location) => location.id,
          ),
        );
        yield* Effect.forEach(
          snapshot.locations,
          (entry) =>
            Effect.gen(function* () {
              if (entry.role !== "working" || recorded.has(entry.location.id)) return;
              const baseline = yield* recording.prepare({
                threadId: snapshot.threadId,
                runId,
                cwd: entry.location.cwd,
                location: entry.location,
                baselineKey: `context:${entry.attachmentId}:${runId}`,
              });
              if (baseline.locationId !== entry.location.id)
                return yield* fail("The working location changed while its baseline was captured.");
            }),
          { concurrency: 4, discard: true },
        );
      },
    );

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
            const created = yield* sql.withTransaction(
              Effect.gen(function* () {
                if (!(yield* store.createOperation(operation))) return false;
                yield* enqueue(operation, "initial");
                return true;
              }),
            );
            if (created) yield* store.notify(input.threadId);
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
            return store.updateOperation(operation).pipe(Effect.tap(() => store.notify(threadId)));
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
            const detachedMissingReferences: string[] = [];
            const invalidatedReferences: string[] = [];
            const expiredReads = new Map<
              LocationId,
              { attachment: ConversationLocationAttachment; location: SourceLocation }
            >();
            for (const attachment of attachments) {
              // Detach refers to the durable link, including a directory that no
              // longer exists. Only the locations kept for future work need validation.
              if (
                operation.change.type === "detach" &&
                attachment.id === operation.change.attachmentId
              )
                continue;
              if (operation.change.type === "detach" && !attachment.managedReference) {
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
              if (attachment.managedReference) {
                const state = yield* managed.inspect(row.location.cwd, attachment.managedReference);
                if (!state) {
                  const missing = yield* managed.missing(row.location.cwd);
                  if (missing) {
                    expiredReads.set(attachment.locationId, { attachment, location: row.location });
                    detachedMissingReferences.push(row.location.cwd);
                  } else {
                    invalidatedReferences.push(row.location.cwd);
                  }
                  attachments = attachments.map((entry) =>
                    entry.id === attachment.id ? { ...entry, detachedAt: now } : entry,
                  );
                  continue;
                }
                attachments = attachments.map((entry) =>
                  entry.id === attachment.id ? { ...entry, managedReference: state } : entry,
                );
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
                          location,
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
                    ...(role === "reference" && location.gitDirectory !== null
                      ? { referenceRepository: yield* repositories.resolve(location.cwd) }
                      : {}),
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
            const requestedAttachments = new Set<CommandId>();
            const newAttachments = new Set<CommandId>();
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
              let selectedReference: ManagedReference | undefined;
              let workingRepository: string | undefined;
              let sourceAttachment: ConversationLocationAttachment | undefined;
              let projectId = change.type === "attach" ? (change.projectId ?? null) : null;
              const role = change.type === "prepare" ? "working" : change.role;
              if (change.type === "attach") {
                if (
                  change.source.type === "path" &&
                  change.source.managedRepository !== undefined
                ) {
                  if (
                    role !== "reference" ||
                    change.preparedWorktree ||
                    change.additionalCheckouts?.length
                  )
                    return yield* fail("Named checkouts are available only for reading.");
                  const view = yield* managed.open(
                    { cwd: change.source.cwd, managedRepository: change.source.managedRepository },
                    operation.preparation,
                    (preparation) => update({ preparation }),
                  );
                  sourceLocation = yield* registry.adopt({ cwd: view.cwd, mode: "reference" });
                  selectedReference = view.reference;
                } else {
                  sourceLocation =
                    change.source.type === "location"
                      ? yield* locationById(change.source.locationId)
                      : yield* registry.adopt({ cwd: change.source.cwd, mode: change.role });
                  // A shared directory's original check can predate this thread's last named read.
                  const active = attachments.find(
                    (entry) => entry.detachedAt === null && entry.locationId === sourceLocation.id,
                  );
                  selectedReference = yield* managed.fromPath(
                    sourceLocation,
                    active?.managedReference,
                  );
                  if (role === "reference" && !selectedReference)
                    yield* checkouts.refresh(sourceLocation);
                }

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
                  const activeSource = attachments.find(
                    (entry) =>
                      entry.detachedAt === null && entry.locationId === change.sourceLocationId,
                  );
                  const expiredRead = expiredReads.get(change.sourceLocationId);
                  if (expiredRead) {
                    sourceAttachment = expiredRead.attachment;
                    projectId = sourceAttachment.projectId;
                    sourceLocation = expiredRead.location;
                  } else if (activeSource) {
                    sourceAttachment = activeSource;
                    projectId = activeSource.projectId;
                    sourceLocation = yield* locationById(change.sourceLocationId);
                  } else {
                    const history = yield* store.attachments(threadId, true);
                    const expired = [...history]
                      .reverse()
                      .find(
                        (entry) =>
                          entry.locationId === change.sourceLocationId && entry.role === "working",
                      );
                    if (!expired)
                      return yield* fail("Select a repository attached to this conversation.");
                    const expiredRow = yield* sourceStore.get(expired.locationId);
                    if (
                      expiredRow === null ||
                      expiredRow.releasePending ||
                      !(yield* registry.isRetainedMissing(expiredRow.location))
                    )
                      return yield* fail("Select a repository attached to this conversation.");
                    const expiredLocation = expiredRow.location;
                    projectId = expired.projectId;
                    // Prefer an attached reference for the same repository when available.
                    const matchingReference = attachments.find((entry) => {
                      if (entry.detachedAt !== null || entry.role !== "reference") return false;
                      const loc = locations.get(entry.locationId);
                      if (!loc || loc.gitDirectory === null) return false;
                      return sameRepository({ location: loc }, { location: expiredLocation });
                    });
                    if (matchingReference) {
                      sourceAttachment = matchingReference;
                      projectId = matchingReference.projectId ?? expired.projectId;
                      sourceLocation = locations.get(matchingReference.locationId)!;
                    } else {
                      // No attached reference: validate the retained repository identity so
                      // same-path replacement validation stays intact before preparing fresh.
                      yield* registry.validateRepository(expiredLocation);
                      const common = expiredLocation.gitCommonDirectory;
                      const mainCheckout =
                        common !== null && path.basename(common) === ".git"
                          ? path.dirname(common)
                          : null;
                      if (mainCheckout === null || !(yield* fs.exists(mainCheckout)))
                        return yield* fail(
                          "No local repository checkout is available to prepare a fresh workspace from this expired location.",
                        );
                      sourceLocation = yield* registry.adopt({
                        cwd: mainCheckout,
                        mode: "reference",
                      });
                    }
                  }
                }
                if (sourceLocation.gitDirectory === null)
                  return yield* fail(
                    "Ordinary folders can be attached directly for work; they do not have Git worktrees.",
                  );
                const resolved = yield* workingSource(
                  sourceLocation,
                  sourceAttachment,
                  change.baseRef,
                  operation.preparation?.workingRepository,
                );
                sourceLocation = resolved.location;
                workingRepository = sourceLocation.cwd;
                const pinnedTargetRef =
                  operation.preparation?.targetRef ?? resolved.selected?.targetRef;
                const pinnedCommit =
                  operation.preparation?.baseCommit ?? resolved.selected?.baseCommit;
                const remoteName =
                  pinnedTargetRef === undefined
                    ? yield* baseRemoteName(sourceLocation.cwd, change.baseRef)
                    : undefined;
                const baseRef =
                  pinnedTargetRef ??
                  change.baseRef ??
                  (remoteName === undefined
                    ? null
                    : yield* git.resolveDefaultBranchName(sourceLocation.cwd, remoteName));
                if (baseRef === null)
                  return yield* fail("Select the repository branch to prepare.");
                source = {
                  type: "worktree",
                  repositoryRoot: sourceLocation.cwd,
                  baseRef,
                  remoteName,
                  ...(remoteName === undefined ? { startFromOrigin: false } : {}),
                  pinnedTargetRef,
                  ...(change.branch === undefined ? {} : { branch: change.branch }),
                  ...(pinnedCommit ? { pinnedCommit } : {}),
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
              const extra = change.type === "attach" ? (change.additionalCheckouts ?? []) : [];
              const preparedWorktree = change.type === "attach" && change.preparedWorktree;
              if (
                extra.length &&
                (!preparedWorktree || role !== "working" || source.type !== "directory")
              )
                return yield* fail(
                  "Only a prepared working directory can include other checkouts.",
                );
              const preparedCheckouts = yield* Effect.forEach(
                [source, ...extra.map((path) => ({ type: "directory" as const, path }))],
                (checkout, index) =>
                  Effect.gen(function* () {
                    const id =
                      index === 0
                        ? operationId
                        : CommandId.make(`${operationId}:checkout:${index}`);
                    const prepared = yield* preparation.prepare({
                      operationId: id,
                      threadId,
                      source: checkout,
                      ...(preparedWorktree || (change.type === "prepare" && change.sourceOnly)
                        ? { runSetup: false }
                        : {}),
                      ...(projectId === null ? {} : { projectId }),
                      ...(index === 0
                        ? {
                            onResolved: (resolved) =>
                              update({
                                preparation: {
                                  ...resolved,
                                  ...(workingRepository ? { workingRepository } : {}),
                                  ...(selectedReference
                                    ? {
                                        managedReference: selectedReference,
                                        baseCommit: selectedReference.commitSha,
                                        targetRef: "origin/" + selectedReference.branch,
                                      }
                                    : {}),
                                },
                              }),
                          }
                        : {}),
                    });
                    const location = yield* resolvePreparedLocation(
                      prepared,
                      role,
                      index === 0 && change.type === "attach" && role === "reference"
                        ? sourceLocation
                        : undefined,
                    );
                    return { id, prepared, location };
                  }),
                { concurrency: 4 },
              );
              for (const { id, prepared, location } of preparedCheckouts) {
                const referenceRepository =
                  role === "reference" && location.gitDirectory !== null
                    ? yield* repositories.resolve(location.cwd)
                    : undefined;
                if (selectedReference) {
                  if (!referenceRepository)
                    return yield* fail("Cannot identify the repository of the pinned checkout.");
                  const key = repositoryStorageKey(referenceRepository.locator.remoteUrl);
                  // Replace only this conversation's named attachment. Other
                  // readers and inherited contexts retain their original pin.
                  attachments = attachments.map((entry) => {
                    if (!entry.managedReference || entry.detachedAt !== null) return entry;
                    if (entry.locationId === location.id)
                      return { ...entry, referenceRepository, managedReference: selectedReference };
                    return entry.referenceRepository &&
                      repositoryStorageKey(entry.referenceRepository.locator.remoteUrl) === key
                      ? { ...entry, detachedAt: now }
                      : entry;
                  });
                }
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
                  ...(selectedReference ? { managedReference: selectedReference } : {}),
                  id,
                  threadId,
                  locationId: location.id,
                  role,
                  projectId,
                  ...(referenceRepository !== undefined ? { referenceRepository } : {}),
                  baselineId: prepared.baseline?.id ?? null,
                  worktreePath:
                    prepared.worktreePath ??
                    (preparedWorktree && location.gitDirectory !== location.gitCommonDirectory
                      ? location.cwd
                      : null),
                  attachedAt: now,
                  detachedAt: null,
                };
                if (!existing) {
                  attachments.push(attachment);
                  newAttachments.add(attachment.id);
                }
                requestedAttachments.add(attachment.id);
                locations.set(location.id, location);
                if (id === operationId) yield* update({ attachmentId: attachment.id });
              }
            }
            snapshot = {
              threadId,
              revision: (current?.revision ?? 0) + 1,
              ...(detachedMissingReferences.length ? { detachedMissingReferences } : {}),
              ...(invalidatedReferences.length ? { invalidatedReferences } : {}),
              createdAt: now,
              executionCwd,
              locations: yield* Effect.forEach(
                attachments.filter((entry) => entry.detachedAt === null),
                (entry) =>
                  Effect.gen(function* () {
                    const location = locations.get(entry.locationId)!;
                    const next = {
                      attachmentId: entry.id,
                      ...(entry.managedReference
                        ? { managedReference: entry.managedReference }
                        : {}),
                      ...(entry.managedReference && entry.referenceRepository
                        ? {
                            managedRepositoryKey: repositoryStorageKey(
                              entry.referenceRepository.locator.remoteUrl,
                            ),
                          }
                        : {}),
                      location,
                      role: entry.role,
                      baselineId: entry.baselineId,
                    };
                    // Other locations keep their recorded instructions until the next run
                    // reads them again, so an oversized folder cannot block this change.
                    const recorded =
                      change.type === "refresh" || requestedAttachments.has(entry.id)
                        ? undefined
                        : current?.locations.find((item) => item.attachmentId === entry.id);
                    if (recorded) return { ...recorded, ...next };
                    const read = instructions.read(location, !!entry.managedReference);
                    return {
                      ...next,
                      ...(yield* requestedAttachments.size > 0 &&
                      !requestedAttachments.has(entry.id)
                        ? readOrExplain(read)
                        : Effect.map(read, (instructions) => ({ instructions }))),
                    };
                  }),
                { concurrency: 4 },
              ),
            };
            const active = yield* sql<{ run_id: string }>`
              SELECT run_id FROM orchestration_v2_projection_runs
              WHERE thread_id = ${threadId} AND status IN ('preparing', 'starting', 'running', 'waiting')
              ORDER BY ordinal DESC LIMIT 1`;
            const sourceRunId = active[0] ? RunId.make(active[0].run_id) : null;
            if (sourceRunId !== null) yield* ensureRunBaselines(snapshot, sourceRunId);
            const published = snapshot;
            const publish = sql.withTransaction(
              Effect.gen(function* () {
                operation = {
                  ...operation!,
                  sourceRunId,
                  revision: published.revision,
                  status: "applying",
                  error: null,
                };
                // Publishing selects the revision for later turns. The run active now is
                // bound only when its agent receives the context, see `change`.
                // Preparing takes minutes. A thread settled meanwhile did not have this folder yet.
                const attachedAt = DateTime.formatIso(yield* DateTime.now);
                yield* store.publish({
                  operation,
                  attachments: attachments.map((entry) =>
                    newAttachments.has(entry.id) ? { ...entry, attachedAt } : entry,
                  ),
                  snapshot: published,
                });
              }),
            );
            if (published.locations.some((item) => item.managedReference)) {
              yield* withManagedReferenceLock(
                Effect.gen(function* () {
                  for (const item of published.locations)
                    if (item.managedReference) yield* registry.validate(item.location);
                  yield* publish;
                }),
              );
            } else yield* publish;
            yield* store.notify(threadId);
          }

          if (
            projection.thread.workspaceRoot !== snapshot.executionCwd ||
            projection.thread.worktreePath !== null
          ) {
            yield* threads.dispatch({
              type: "thread.metadata.update",
              // A rejected command keeps its receipt, so each retry needs its own identity.
              commandId: CommandId.make(`${operationId}:neutral:${operation.requestedAt}`),
              threadId,
              workspaceRoot: snapshot.executionCwd,
              worktreePath: null,
              branch: null,
            });
          }
          if (operation.continuationRunId !== null) {
            const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], {
              runIds: [operation.continuationRunId],
            });
            const held = runs.find(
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
                yield* store
                  .updateOperation({
                    ...operation,
                    status: "failed",
                    error: errorText(error),
                  })
                  .pipe(Effect.tap(() => store.notify(operation.threadId)));
            }),
          ),
          Effect.ensuring(settled(operationId)),
        ),
      ),
    );

    const readDelegatedSourceContext = (
      parentThreadId: ThreadId,
      contextRevision?: number | null,
    ) =>
      contextRevision === undefined
        ? store.current(parentThreadId)
        : contextRevision === null
          ? Effect.succeed(null)
          : store.snapshot(parentThreadId, contextRevision);

    const resolveDelegatedWorkspaceMetadata = Effect.fn(
      "ConversationLocationService.resolveDelegatedWorkspaceMetadata",
    )(function* (input: {
      readonly parentThreadId: ThreadId;
      readonly sourceLocationId: LocationId;
      readonly contextRevision?: number | null | undefined;
    }) {
      // The parent can only hand out a repository it actually holds, so the
      // choice stays inside the context the parent can see.
      const context = yield* readDelegatedSourceContext(
        input.parentThreadId,
        input.contextRevision,
      );
      const entry = context?.locations.find(
        (candidate) => candidate.location.id === input.sourceLocationId,
      );
      if (entry === undefined)
        return yield* fail("Select a location attached to this conversation to prepare.");
      const row = yield* sourceStore.get(input.sourceLocationId);
      if (row === null || row.releasePending)
        return yield* fail(`Location '${input.sourceLocationId}' is unavailable.`);
      if (row.location.gitDirectory === null)
        return yield* fail(
          "Ordinary folders have no Git worktrees; delegate them as a shared location instead.",
        );
      const attachment = (yield* store.attachments(input.parentThreadId, true)).find(
        (candidate) => candidate.id === entry.attachmentId,
      );
      return { projectId: attachment?.projectId ?? null };
    });

    const prepareDelegatedWorkspace = Effect.fn(
      "ConversationLocationService.prepareDelegatedWorkspace",
    )(function* (input: {
      readonly operationId: CommandId;
      readonly parentThreadId: ThreadId;
      readonly sourceLocationId: LocationId;
      readonly contextRevision?: number | null | undefined;
      readonly branch?: string | undefined;
      readonly baseRef?: string | undefined;
    }) {
      const saved = yield* delegatedState.read(input.operationId);
      if (
        saved !== null &&
        (saved.operationId !== input.operationId ||
          saved.parentThreadId !== input.parentThreadId ||
          saved.sourceLocationId !== input.sourceLocationId)
      ) {
        return yield* fail("Delegated workspace preparation identity mismatch.");
      }

      const metadata =
        saved === null
          ? yield* resolveDelegatedWorkspaceMetadata(input)
          : { projectId: saved.projectId };
      const source = yield* locationById(input.sourceLocationId);
      const original = (yield* store.attachments(input.parentThreadId, true)).find(
        (a) => a.locationId === input.sourceLocationId && a.managedReference,
      );
      const resolved = yield* workingSource(source, original, input.baseRef, saved?.repositoryRoot);
      const sourceLocation = resolved.location;
      if (sourceLocation.gitDirectory === null)
        return yield* fail(
          "Ordinary folders have no Git worktrees; delegate them as a shared location instead.",
        );
      const remoteName =
        saved !== null
          ? saved.remoteName
          : resolved.selected
            ? null
            : ((yield* baseRemoteName(sourceLocation.cwd, input.baseRef)) ?? null);
      const baseRef =
        saved !== null
          ? saved.baseRef
          : (resolved.selected?.targetRef ??
            input.baseRef ??
            (remoteName === null
              ? null
              : yield* git.resolveDefaultBranchName(sourceLocation.cwd, remoteName)));
      if (baseRef === null) return yield* fail("Select the repository branch to prepare.");
      const projectId = metadata.projectId;
      let state: DelegatedWorkspacePreparationState = saved ?? {
        operationId: input.operationId,
        parentThreadId: input.parentThreadId,
        sourceLocationId: input.sourceLocationId,
        repositoryRoot: sourceLocation.cwd,
        projectId,
        baseRef,
        remoteName,
        generatedBranch: false,
        cwd: null,
        branch: input.branch ?? null,
        baseCommit: resolved.selected?.baseCommit ?? null,
        ...(resolved.selected ? { targetRef: resolved.selected.targetRef } : {}),
        worktreeClaimed: false,
        locationId: null,
        baselineId: null,
        setupCompleted: false,
      };
      const saveState = (patch: Partial<DelegatedWorkspacePreparationState>) =>
        Effect.gen(function* () {
          state = { ...state, ...patch };
          yield* delegatedState.save(state);
        });

      const prepared = yield* preparation.prepare({
        operationId: input.operationId,
        threadId: input.parentThreadId,
        source: {
          type: "worktree",
          repositoryRoot: state.repositoryRoot,
          baseRef: state.baseRef,
          ...(state.remoteName === null
            ? { startFromOrigin: false }
            : { remoteName: state.remoteName }),
          ...(state.branch !== null
            ? { branch: state.branch }
            : input.branch === undefined
              ? {}
              : { branch: input.branch }),
          ...(state.baseCommit === null ? {} : { pinnedCommit: state.baseCommit }),
          pinnedTargetRef: state.targetRef,
          ...(state.cwd === null ? {} : { knownPath: state.cwd }),
        },
        ...(projectId === null ? {} : { projectId }),
        skipSetupIfExisting: state.setupCompleted,
        onResolved: (resolved) =>
          saveState({
            cwd: resolved.cwd,
            generatedBranch:
              state.generatedBranch ||
              (input.branch === undefined && resolved.createsBranch === true),
            branch: resolved.branch,
            baseCommit: resolved.baseCommit,
            targetRef: resolved.targetRef,
          }),
        onWorktreeClaimed: (claimedPath) =>
          saveState({
            cwd: claimedPath,
            worktreeClaimed: true,
          }).pipe(Effect.ignore({ log: true })),
        onBaselineCaptured: (baseline) =>
          state.locationId !== null && baseline.locationId !== state.locationId
            ? Effect.fail(new Error("The prepared worktree has been replaced."))
            : saveState({
                locationId: baseline.locationId,
                baselineId: baseline.id,
              }),
      });
      const location = yield* resolvePreparedLocation(prepared, "working");
      const result: OrchestrationV2PreparedWorkspace = {
        location,
        executionCwd: prepared.cwd,
        projectId,
        baselineId: prepared.baseline?.id ?? null,
        worktreePath: prepared.worktreePath,
        branch: prepared.branch,
      };
      // Only mark setup completed when setup was confirmed done on this run or on a prior
      // run for the exact same reused worktree.
      const setupConfirmed =
        prepared.setupScript !== null
          ? prepared.setupScript.status !== "started"
          : state.setupCompleted && !prepared.created;
      yield* saveState({
        cwd: prepared.cwd,
        branch: prepared.branch,
        baseCommit: prepared.baseCommit ?? state.baseCommit,
        worktreeClaimed: state.worktreeClaimed || prepared.created,
        locationId: location.id,
        baselineId: result.baselineId,
        setupCompleted: setupConfirmed,
      });
      return result;
    });

    const completeDelegatedWorkspace = Effect.fn(
      "ConversationLocationService.completeDelegatedWorkspace",
    )((input: { readonly operationId: CommandId }) => delegatedState.clear(input.operationId));

    const cleanupDelegatedWorkspace = Effect.fn(
      "ConversationLocationService.cleanupDelegatedWorkspace",
    )((input: { readonly operationId: CommandId; readonly parentThreadId: ThreadId }) =>
      cleanupUnfinishedDelegatedWorkspace(
        {
          config,
          fs,
          path,
          git,
          sql,
          sourceStore,
          recording,
          stateStore: delegatedState,
        },
        input,
      ).pipe(Effect.asVoid),
    );

    const awaitResult = Effect.fn("ConversationLocationService.awaitResult")(
      (operationId: CommandId) =>
        wrap(
          Effect.gen(function* () {
            let entry = waiters.get(operationId);
            if (entry === undefined) {
              entry = { deferred: Deferred.makeUnsafe<void>(), count: 0 };
              waiters.set(operationId, entry);
            }
            entry.count += 1;
            const tracked = entry;
            return yield* Effect.gen(function* () {
              const before = yield* store.operation(operationId);
              if (before === null || before.status === "ready" || before.status === "failed") {
                yield* settled(operationId);
                return before ?? (yield* fail("Location operation was not found."));
              }
              yield* Deferred.await(tracked.deferred);
              const result = yield* store.operation(operationId);
              if (result === null)
                return yield* fail("Location operation disappeared before completion.");
              return result;
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  tracked.count -= 1;
                  if (tracked.count <= 0 && waiters.get(operationId) === tracked) {
                    waiters.delete(operationId);
                  }
                }),
              ),
            );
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
            yield* store.notify(input.threadId);
            yield* outbox.notifyAvailable();
            return next;
          }),
        ),
    );

    const change = Effect.fn("ConversationLocationService.change")(
      (input: ConversationLocationChangeInput, runId: RunId | null) =>
        wrap(
          Effect.gen(function* () {
            const requested = yield* request(input);
            if (requested.status === "failed") yield* retry(input);
            const operation = yield* awaitResult(input.commandId);
            if (operation.status !== "ready" || operation.revision === null)
              return yield* fail(operation.error ?? "Location change failed.");
            // A retried older operation must not hand the agent a context that later changes replaced.
            const snapshot = yield* store.current(input.threadId);
            if (snapshot === null)
              return yield* fail("The prepared location context is unavailable.");
            if (runId !== null) {
              yield* ensureRunBaselines(snapshot, runId);
              yield* store.deliver({
                threadId: input.threadId,
                runId,
                revision: snapshot.revision,
                appliedAt: DateTime.formatIso(yield* DateTime.now),
              });
            }
            const attached = snapshot.locations.find(
              (entry) =>
                entry.attachmentId === operation.attachmentId && entry.role === "reference",
            );
            const notice = attached ? yield* checkouts.notice(attached.location) : null;
            const context = formatConversationContext(snapshot);
            return {
              ...operation,
              context: notice === null ? context : `${notice}\n\n${context}`,
              contextRevision: snapshot.revision,
            };
          }),
        ),
    );

    const readLocations = Effect.fn("ConversationLocationService.read")((threadId: ThreadId) =>
      wrap(
        Effect.gen(function* () {
          yield* threads.getThreadRecords(threadId, []);
          const snapshot = yield* sql
            .withTransaction(
              Effect.gen(function* () {
                return {
                  entries: yield* store.list(threadId, true),
                  desiredRevision: yield* store.latestRevision(threadId),
                  appliedRevision: yield* store.appliedRevision(threadId),
                  operations: yield* store.operations(threadId),
                };
              }),
            )
            .pipe(NodeSqliteClient.readOnly);
          const active: Array<ConversationLocationsResult["attachments"][number]> = [];
          const expiredCandidates: Array<ConversationLocationsResult["attachments"][number]> = [];
          for (const entry of snapshot.entries) {
            const isExpiredWorking =
              entry.attachment.role === "working" &&
              (yield* registry
                .isRetainedMissing(entry.location)
                .pipe(Effect.catch(() => Effect.succeed(false))));
            if (isExpiredWorking) {
              const stored =
                entry.attachment.detachedAt === null
                  ? yield* sourceStore.get(entry.location.id)
                  : null;
              expiredCandidates.push({
                ...entry,
                attachment:
                  entry.attachment.detachedAt === null
                    ? {
                        ...entry.attachment,
                        detachedAt: stored?.health.checkedAt ?? entry.attachment.attachedAt,
                      }
                    : entry.attachment,
              });
              continue;
            }
            if (entry.attachment.detachedAt === null) {
              if (
                entry.attachment.managedReference &&
                (yield* managed.missing(entry.location.cwd))
              ) {
                active.push({
                  ...entry,
                  attachment: {
                    ...entry.attachment,
                    managedReference: { ...entry.attachment.managedReference, expired: true },
                  },
                });
                continue;
              }
              active.push(entry);
            }
          }
          const activeWorking = active.filter((entry) => entry.attachment.role === "working");
          const sameExpiredGroup = (
            a: ConversationLocationsResult["attachments"][number],
            b: ConversationLocationsResult["attachments"][number],
          ): boolean =>
            a.location.id === b.location.id ||
            sameGitCommonDirectory(platform, a.location, b.location) ||
            (a.location.gitCommonDirectoryIdentity === null &&
              b.location.gitCommonDirectoryIdentity === null &&
              a.repository?.canonicalKey !== undefined &&
              b.repository?.canonicalKey !== undefined &&
              a.repository.canonicalKey.toLowerCase() === b.repository.canonicalKey.toLowerCase());
          const latestExpired: Array<ConversationLocationsResult["attachments"][number]> = [];
          for (const entry of expiredCandidates) {
            if (activeWorking.some((working) => sameRepository(working, entry))) continue;
            const existingIndex = latestExpired.findIndex((existing) =>
              sameExpiredGroup(existing, entry),
            );
            if (existingIndex === -1) {
              latestExpired.push(entry);
            } else {
              latestExpired[existingIndex] = entry;
            }
          }
          return {
            threadId,
            attachments: [...active, ...latestExpired],
            desiredRevision: snapshot.desiredRevision,
            appliedRevision: snapshot.appliedRevision,
            operations: snapshot.operations,
          };
        }),
      ),
    );

    const isExpiredLocationPrepare = Effect.fn(
      "ConversationLocationService.isExpiredLocationPrepare",
    )((threadId: ThreadId, sourceLocationId: LocationId) =>
      Effect.gen(function* () {
        const { attachments } = yield* readLocations(threadId);
        const expiredWorking = attachments.filter(
          (entry) => entry.attachment.detachedAt !== null && entry.attachment.role === "working",
        );
        if (expiredWorking.length === 0) return false;
        if (expiredWorking.some((entry) => entry.location.id === sourceLocationId)) return true;
        const activeRef = attachments.find(
          (entry) =>
            entry.attachment.detachedAt === null &&
            entry.attachment.role === "reference" &&
            entry.location.id === sourceLocationId,
        );
        return (
          activeRef !== undefined &&
          expiredWorking.some((expired) => sameRepository(activeRef, expired))
        );
      }),
    );

    return ConversationLocationService.of({
      requireProviderSupport,
      request,
      change,
      execute,
      retry,
      awaitResult,
      resolveDelegatedWorkspaceMetadata: Effect.fn(
        "ConversationLocationService.resolveDelegatedWorkspaceMetadata",
      )((input) => wrap(resolveDelegatedWorkspaceMetadata(input))),
      prepareDelegatedWorkspace: Effect.fn("ConversationLocationService.prepareDelegatedWorkspace")(
        (input) => wrap(prepareDelegatedWorkspace(input)),
      ),
      completeDelegatedWorkspace: Effect.fn(
        "ConversationLocationService.completeDelegatedWorkspace",
      )((input) => wrap(completeDelegatedWorkspace(input))),
      cleanupDelegatedWorkspace: Effect.fn("ConversationLocationService.cleanupDelegatedWorkspace")(
        (input) => wrap(cleanupDelegatedWorkspace(input)),
      ),
      changes: store.changes,
      attachedCwd: (threadId, locationId) =>
        wrap(
          Effect.gen(function* () {
            yield* threads.getThreadRecords(threadId, []);
            return yield* store.attachedCwd(threadId, locationId);
          }),
        ),
      operation: (threadId, commandId) =>
        wrap(
          Effect.gen(function* () {
            const operation = yield* store.operation(commandId);
            return operation?.threadId === threadId ? operation : null;
          }),
        ),
      read: readLocations,
      isExpiredLocationPrepare,
    });
  }),
);
