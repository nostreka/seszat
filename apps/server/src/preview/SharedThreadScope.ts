import type { EnvironmentId, OrchestrationV2ThreadShell, ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";

const MAX_SHARED_PREVIEW_LINEAGE_DEPTH = 16;

export type PreviewThreadShell = Pick<
  OrchestrationV2ThreadShell,
  "id" | "deletedAt" | "archivedAt" | "ownerSubject" | "linkOrigin" | "delegatedFrom" | "lineage"
>;

export type GetPreviewThreadShell = (
  threadId: ThreadId,
) => Effect.Effect<PreviewThreadShell | null, unknown>;

export const isWalkableSubagent = (shell: PreviewThreadShell): boolean =>
  shell.lineage.relationshipToParent === "subagent" &&
  shell.lineage.sideChat !== true &&
  shell.lineage.workflowStep !== true &&
  shell.delegatedFrom == null &&
  shell.lineage.parentThreadId !== null;

/**
 * Resolves a verified local subagent thread to its owning conversation root thread.
 * Excludes forks, side chats, workflow steps, and remote delegated threads.
 * Fails closed to `threadId` if any hop is missing, deleted, cyclic, or crosses
 * owner or peer-link boundaries. Never infers ancestry from thread ID strings.
 */
export const resolveSharedPreviewThreadId = (
  threadId: ThreadId,
  getThreadShell: GetPreviewThreadShell,
  options?: { readonly requireUnarchived?: boolean },
): Effect.Effect<ThreadId> =>
  Effect.gen(function* () {
    const read = (id: ThreadId) =>
      Effect.suspend(() => getThreadShell(id)).pipe(Effect.catchCause(() => Effect.succeed(null)));
    const start = yield* read(threadId);
    if (
      start === null ||
      start.deletedAt !== null ||
      (options?.requireUnarchived === true && start.archivedAt !== null) ||
      !isWalkableSubagent(start)
    ) {
      return threadId;
    }
    const ownerSubject = start.ownerSubject ?? null;
    const linkSessionId = start.linkOrigin?.sessionId;
    const visited = new Set<string>([start.id]);
    let current = start;
    for (let depth = 0; depth < MAX_SHARED_PREVIEW_LINEAGE_DEPTH; depth += 1) {
      if (!isWalkableSubagent(current)) return current.id;
      const parentId = current.lineage.parentThreadId;
      if (parentId === null || visited.has(parentId)) return threadId;
      visited.add(parentId);
      const parent = yield* read(parentId);
      if (
        parent === null ||
        parent.deletedAt !== null ||
        (options?.requireUnarchived === true && parent.archivedAt !== null) ||
        parent.lineage.sideChat === true ||
        parent.lineage.workflowStep === true ||
        (parent.ownerSubject ?? null) !== ownerSubject ||
        parent.linkOrigin?.sessionId !== linkSessionId
      ) {
        return threadId;
      }
      current = parent;
    }
    return isWalkableSubagent(current) ? threadId : current.id;
  });

const SERVER_THREAD_OWNER_PREFIX = "server-thread:";

/**
 * Stable server-browser agent owner scoped to a thread rather than an ephemeral provider session,
 * so shared tabs survive turn, model, and provider changes while keeping parent/child/sibling
 * ownership distinct.
 */
export const sharedServerBrowserAgentId = (
  environmentId: EnvironmentId,
  threadId: ThreadId,
): string => `${SERVER_THREAD_OWNER_PREFIX}${environmentId}\u0000${threadId}`;
