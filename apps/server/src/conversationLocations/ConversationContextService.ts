import {
  CommandId,
  ConversationLocationError,
  ConversationContextLocation,
  type ConversationContextSnapshot,
  type ConversationLocationAttachment,
  type RunId,
  type SourceLocation,
  type ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { makeManagedReferences } from "./ManagedReferences.ts";
import { ServerConfig } from "../config.ts";
import { isScratchFolder } from "../project/ManagedProjectFolders.ts";
import { SourceLocationRegistry } from "../sourceRecording/SourceLocationRegistry.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { ConversationLocationStore } from "./ConversationLocationStore.ts";
import { LocationInstructions } from "./LocationInstructions.ts";

const locationsEqual = Schema.toEquivalence(Schema.Array(ConversationContextLocation));

const isLocationError = Schema.is(ConversationLocationError);

/**
 * An ordinary folder that became a Git repository, or a removed folder that was recreated,
 * continues as that location under a new attachment. The folder's attachment stays as history with its baseline; the repository's
 * next run captures its own.
 */
export const continueAsRepository = (
  attachment: ConversationLocationAttachment,
  repository: SourceLocation,
  now: string,
) => ({
  detached: { ...attachment, detachedAt: now },
  attachment: {
    ...attachment,
    id: CommandId.make(`${attachment.id}:repository`),
    locationId: repository.id,
    baselineId: null,
    attachedAt: now,
    detachedAt: null,
  },
});

/** Falls back to what is recorded when instructions cannot be read, and tells the agent why. */
export const readOrExplain = (
  read: ReturnType<LocationInstructions["Service"]["read"]>,
  recorded: ConversationContextLocation["instructions"] = [],
): Effect.Effect<Pick<ConversationContextLocation, "instructions" | "instructionsError">> =>
  read.pipe(
    Effect.map((instructions) => ({ instructions })),
    Effect.catch((error) =>
      Effect.succeed({ instructions: recorded, instructionsError: error.message }),
    ),
  );

export class ConversationContextService extends Context.Service<
  ConversationContextService,
  {
    readonly captureForRun: (input: {
      readonly threadId: ThreadId;
      readonly runId: RunId;
    }) => Effect.Effect<ConversationContextSnapshot | null, ConversationLocationError>;
  }
>()("@seszat/server/conversationLocations/ConversationContextService") {}

export const layer = Layer.effect(
  ConversationContextService,
  Effect.gen(function* () {
    const store = yield* ConversationLocationStore;
    const registry = yield* SourceLocationRegistry;
    const sources = yield* SourceRecordingService;
    const instructions = yield* LocationInstructions;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig;
    const { baseDir } = config;
    const managed = makeManagedReferences({ config, git: yield* GitVcsDriver, fs, path });
    const wrap = <A, E>(effect: Effect.Effect<A, E>) =>
      effect.pipe(
        Effect.mapError((error) =>
          isLocationError(error)
            ? error
            : new ConversationLocationError({ message: String(error) }),
        ),
      );

    const refresh = Effect.fn("ConversationContextService.refresh")(function* (
      snapshot: ConversationContextSnapshot,
    ) {
      // Missing only when it is a removed worktree nothing could restore.
      const ownFolder = yield* fs
        .realPath(snapshot.executionCwd)
        .pipe(Effect.orElseSucceed(() => null));
      const now = DateTime.formatIso(yield* DateTime.now);
      const attachments: Array<ConversationLocationAttachment> = [];
      const detachedMissingReferences: string[] = [];
      const invalidatedReferences: string[] = [];
      const currentAttachments = yield* store.attachments(snapshot.threadId);
      const locations = yield* Effect.forEach(
        snapshot.locations,
        (entry) =>
          Effect.gen(function* () {
            const attachment = currentAttachments.find((item) => item.id === entry.attachmentId);
            if (!attachment)
              return yield* new ConversationLocationError({
                message: `Attachment '${entry.attachmentId}' is no longer active.`,
              });
            // Maintenance keeps source history but expires inactive worktrees and scratch
            // folders. Remove their selection so the next turn can prepare a fresh workspace
            // normally. The thread's own folder was recreated before this, so it continues there.
            const removed =
              entry.role === "working" && (yield* registry.isRetainedMissing(entry.location));
            if (removed && entry.location.cwd !== ownFolder) {
              attachments.push({ ...attachment, detachedAt: now });
              return null;
            }
            const checked = entry.managedReference
              ? yield* managed.inspect(entry.location.cwd, entry.managedReference)
              : undefined;
            if (checked === null) {
              attachments.push({ ...attachment, detachedAt: now });
              if (yield* managed.missing(entry.location.cwd))
                detachedMissingReferences.push(entry.location.cwd);
              else invalidatedReferences.push(entry.location.cwd);
              return null;
            }
            const location = removed
              ? yield* registry.adopt({ cwd: entry.location.cwd, mode: "working" })
              : yield* registry.resolveCurrent(entry.location, entry.role).pipe(
                  Effect.catchIf(
                    (error) => entry.role === "reference" && error.directoryMissing,
                    () => Effect.succeed(null),
                  ),
                );
            if (location === null) {
              attachments.push({ ...attachment, detachedAt: now });
              detachedMissingReferences.push(entry.location.cwd);
              return null;
            }
            const { instructionsError: _, ...known } = entry;
            // A slow disk or an outgrown folder must not cost the thread its message. What was
            // recorded for a removed folder says nothing about the one recreated in its place.
            const captured = yield* readOrExplain(
              instructions.read(location, !!checked),
              removed ? [] : entry.instructions,
            );
            if (location.id === entry.location.id) {
              if (checked) attachments.push({ ...attachment, managedReference: checked });
              return { ...known, ...captured, ...(checked ? { managedReference: checked } : {}) };
            }
            const next = continueAsRepository(attachment, location, now);
            attachments.push(next.detached, next.attachment);
            return {
              attachmentId: next.attachment.id,
              location,
              role: entry.role,
              baselineId: null,
              ...captured,
            };
          }),
        { concurrency: 4 },
      );
      return {
        locations: locations.filter((entry) => entry !== null),
        attachments,
        detachedMissingReferences,
        invalidatedReferences,
      };
    });

    return ConversationContextService.of({
      captureForRun: Effect.fn("ConversationContextService.captureForRun")((input) =>
        wrap(
          Effect.gen(function* () {
            const recorded = yield* store.forRun(input.threadId, input.runId);
            let snapshot = recorded ?? (yield* store.current(input.threadId));
            if (snapshot === null) return null;
            // Inherited contexts are published atomically with thread creation, without
            // filesystem writes. Materialize their neutral runtime directory on first use. An
            // empty folder in place of a removed worktree would pass for its repository.
            if (yield* isScratchFolder(fs, path, baseDir, snapshot.executionCwd))
              yield* fs.makeDirectory(snapshot.executionCwd, { recursive: true });
            if (recorded === null) {
              const refreshed = yield* refresh(snapshot);
              if (!locationsEqual(refreshed.locations, snapshot.locations)) {
                snapshot = {
                  threadId: snapshot.threadId,
                  executionCwd: snapshot.executionCwd,
                  ...(refreshed.detachedMissingReferences.length > 0
                    ? { detachedMissingReferences: refreshed.detachedMissingReferences }
                    : {}),
                  ...(refreshed.invalidatedReferences.length
                    ? { invalidatedReferences: refreshed.invalidatedReferences }
                    : {}),
                  locations: refreshed.locations,
                  revision: snapshot.revision + 1,
                  createdAt: DateTime.formatIso(yield* DateTime.now),
                };
                yield* store.publish({ snapshot, attachments: refreshed.attachments });
                yield* store.notify(input.threadId);
              }
            }
            // A resumed run keeps its exact instruction evidence, but never trusts a reused
            // path. Each conversation/run observes its own baseline even in a shared worktree.
            yield* Effect.forEach(
              snapshot.locations,
              (entry) =>
                Effect.gen(function* () {
                  if (entry.role === "reference") {
                    if (recorded === null) return;
                    if (entry.managedReference) {
                      const state = yield* managed.inspect(
                        entry.location.cwd,
                        entry.managedReference,
                      );
                      if (!state)
                        return yield* new ConversationLocationError({
                          message:
                            "The pinned repository changed while the run was suspended. Start a new turn to reattach it.",
                        });
                    }
                    return yield* registry.validate(entry.location);
                  }
                  // The recorder revalidates the working instance under the repository lock.
                  const baseline = yield* sources.prepare({
                    threadId: input.threadId,
                    runId: input.runId,
                    cwd: entry.location.cwd,
                    location: entry.location,
                    baselineKey: `context:${entry.attachmentId}:${input.runId}`,
                  });
                  if (baseline.locationId !== entry.location.id)
                    return yield* new ConversationLocationError({
                      message: `Working location '${entry.location.cwd}' was replaced. Attach its new instance explicitly.`,
                    });
                }),
              { concurrency: 4, discard: true },
            );
            yield* store.bindRun({ ...input, revision: snapshot.revision });
            return snapshot;
          }),
        ),
      ),
    });
  }),
);
