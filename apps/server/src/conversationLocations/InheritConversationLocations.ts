import {
  CommandId,
  ConversationLocationError,
  type ConversationContextSnapshot,
  type ConversationLocationAttachment,
  type LocationId,
  type OrchestrationV2InitialConversationContext,
  type ThreadId,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import type { SourceLocationStore } from "../sourceRecording/SourceLocationStore.ts";
import { ConversationLocationStore } from "./ConversationLocationStore.ts";

export function selectInheritedLocations(
  source: ConversationContextSnapshot,
  locationIds?: ReadonlyArray<LocationId>,
) {
  if (locationIds?.some((id) => !source.locations.some((entry) => entry.location.id === id))) {
    return Effect.fail(
      new ConversationLocationError({
        message: "Selected location is not part of the source conversation context.",
      }),
    );
  }
  return Effect.succeed(
    source.locations.filter(
      (entry) => locationIds === undefined || locationIds.includes(entry.location.id),
    ),
  );
}

/** Runs inside EventSink's transaction, before any child execution can be released. */
export const inheritConversationLocations = Effect.fn("inheritConversationLocations")(function* (
  store: ConversationLocationStore["Service"],
  sourceStore: SourceLocationStore["Service"],
  source: OrchestrationV2InitialConversationContext,
  childThreadId: ThreadId,
  createdAt: string,
  executionCwd: string | null,
  parentThreadId: ThreadId | null = null,
) {
  if (executionCwd === null)
    return yield* new ConversationLocationError({
      message: "The child conversation has no recorded execution directory.",
    });
  if ("preparedWorkspace" in source) {
    // The worktree was prepared and registered before this child existed, so
    // its context starts complete: its own attachment, its own baseline, and
    // no link to the parent's copy of the repository. Instructions stay empty
    // until the child's first run reads them from its own checkout.
    const prepared = source.preparedWorkspace;
    if (prepared.baselineId !== null) {
      if (parentThreadId === null)
        return yield* new ConversationLocationError({
          message:
            "Cannot assign prepared workspace baseline ownership without a parent conversation.",
        });
      yield* sourceStore
        .claimPreparedBaseline({
          baselineId: prepared.baselineId,
          locationId: prepared.location.id,
          fromThreadId: parentThreadId,
          toThreadId: childThreadId,
        })
        .pipe(
          Effect.mapError(
            (error) =>
              new ConversationLocationError({
                message: `Unable to assign prepared workspace baseline ownership: ${String(error.cause)}`,
              }),
          ),
        );
    }
    const attachmentId = CommandId.make(`prepared:${childThreadId}:${prepared.location.id}`);
    yield* store.publish({
      attachments: [
        {
          id: attachmentId,
          threadId: childThreadId,
          locationId: prepared.location.id,
          role: "working",
          projectId: prepared.projectId,
          baselineId: prepared.baselineId,
          worktreePath: prepared.worktreePath,
          attachedAt: createdAt,
          detachedAt: null,
        },
      ],
      snapshot: {
        threadId: childThreadId,
        revision: 1,
        createdAt,
        executionCwd,
        locations: [
          {
            attachmentId,
            location: prepared.location,
            role: "working",
            baselineId: prepared.baselineId,
            instructions: [],
          },
        ],
      },
    });
    return;
  }
  if ("executionCwd" in source) {
    yield* store.publish({
      attachments: [],
      snapshot: {
        threadId: childThreadId,
        revision: 1,
        createdAt,
        executionCwd,
        locations: [],
      },
    });
    return;
  }
  const snapshot = yield* store.snapshot(source.threadId, source.revision);
  if (snapshot === null)
    return yield* new ConversationLocationError({
      message: "The recorded source conversation context is unavailable.",
    });
  const locations = yield* selectInheritedLocations(snapshot, source.locationIds);
  const sourceAttachments = yield* store.attachments(source.threadId, true);
  const attachments: Array<ConversationLocationAttachment> = [];
  const childLocations = locations.map((entry) => {
    const original = sourceAttachments.find((attachment) => attachment.id === entry.attachmentId);
    const id = CommandId.make(`inherit:${childThreadId}:${entry.attachmentId}`);
    attachments.push({
      id,
      threadId: childThreadId,
      locationId: entry.location.id,
      role: entry.role,
      projectId: original?.projectId ?? null,
      ...(entry.managedReference ? { managedReference: entry.managedReference } : {}),
      ...(entry.role === "reference" && original?.referenceRepository !== undefined
        ? { referenceRepository: original.referenceRepository }
        : {}),
      baselineId: null,
      worktreePath: original?.worktreePath ?? null,
      attachedAt: createdAt,
      detachedAt: null,
    });
    // The child's first run captures its own baseline before provider execution.
    return { ...entry, attachmentId: id, baselineId: null };
  });
  yield* store.publish({
    attachments,
    snapshot: {
      threadId: childThreadId,
      revision: 1,
      createdAt,
      executionCwd,
      locations: childLocations,
    },
  });
});
