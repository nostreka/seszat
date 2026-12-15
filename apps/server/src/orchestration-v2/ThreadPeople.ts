import {
  ThreadId,
  threadDrivenBy,
  threadVisibleTo,
  type EnvironmentPeople,
  type OrchestrationV2Command,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as OidcAuth from "../auth/OidcAuth.ts";
import { OrchestratorProjectionError } from "./Orchestrator.ts";
import { ProjectionStoreV2, type ProjectionStoreV2Error } from "./ProjectionStore.ts";

export class ThreadShareRejectedError extends Schema.TaggedError<ThreadShareRejectedError>()(
  "ThreadShareRejectedError",
  {
    threadId: ThreadId,
    reason: Schema.Literals(["not_admitted", "owner"]),
  },
) {
  override get message(): string {
    return this.reason === "owner"
      ? "A thread cannot be shared with the person who owns it."
      : "Threads can only be shared with people this environment admits.";
  }
}

export class ThreadOwnerOnlyError extends Schema.TaggedError<ThreadOwnerOnlyError>()(
  "ThreadOwnerOnlyError",
  { threadId: ThreadId },
) {
  override get message(): string {
    return "Only the thread's owner can answer its requests.";
  }
}

/**
 * The threads a request names, under any key that ends in `threadId` or `threadIds`. With
 * `maxDepth` 0, only the ones it acts on: those named at its top level.
 */
export function namedThreadIds(payload: unknown, maxDepth = 8): ReadonlyArray<ThreadId> {
  const found = new Set<ThreadId>();
  const visit = (value: unknown, depth: number): void => {
    if (depth > maxDepth || value === null || typeof value !== "object") return;
    if (Array.isArray(value)) {
      for (const entry of value) visit(entry, depth + 1);
      return;
    }
    for (const [key, entry] of Object.entries(value)) {
      if (/threadids?$/i.test(key)) {
        for (const id of Array.isArray(entry) ? entry : [entry]) {
          if (typeof id === "string" && id.length > 0) found.add(ThreadId.make(id));
        }
      } else {
        visit(entry, depth + 1);
      }
    }
  };
  visit(payload, 0);
  return [...found];
}

/**
 * Who acts on threads, which of them each person sees and whom they are
 * shared with. Admission lets a person in; ownership and sharing decide which
 * threads they reach.
 */
export class ThreadPeople extends Context.Service<
  ThreadPeople,
  {
    /** The account subject a session acts for, or null for the environment owner. */
    readonly personForSession: (session: {
      readonly subject: string;
      readonly method: string;
    }) => Effect.Effect<string | null>;
    /** The admitted people and which of them `person` is. */
    readonly describe: (person: string | null) => Effect.Effect<EnvironmentPeople>;
    /** Check all references and just the direct targets against one snapshot of access metadata. */
    readonly checkAccess: (
      person: string | null,
      threadIds: ReadonlyArray<ThreadId>,
      targets?: ReadonlyArray<ThreadId>,
      newThreadId?: ThreadId,
    ) => Effect.Effect<
      {
        readonly sees: boolean;
        readonly owns: boolean;
        readonly visibleThreadIds: ReadonlyArray<ThreadId>;
      },
      ProjectionStoreV2Error
    >;
    /**
     * Whether `person` sees every thread in `threadIds`. Missing or deleted shells
     * return false for a non-null person except for the newly allocated target of a create or fork.
     */
    readonly sees: (
      person: string | null,
      threadIds: ReadonlyArray<ThreadId>,
      newThreadId?: ThreadId,
    ) => Effect.Effect<boolean, ProjectionStoreV2Error>;
    /** Whether every thread in `threadIds` is `person`'s own. Missing and deleted threads are denied. */
    readonly owns: (
      person: string,
      threadIds: ReadonlyArray<ThreadId>,
    ) => Effect.Effect<boolean, ProjectionStoreV2Error>;
    /**
     * Records `person` on a command that acts for someone, replacing any value
     * the caller sent. Checks that a share names an admitted person other than
     * the thread's owner, and that only the owner answers the thread's requests.
     */
    readonly attribute: (
      command: OrchestrationV2Command,
      person: string | null,
    ) => Effect.Effect<
      OrchestrationV2Command,
      ThreadShareRejectedError | ThreadOwnerOnlyError | OrchestratorProjectionError
    >;
  }
>()("@seszat/server/orchestration-v2/ThreadPeople") {}

function withPerson(
  command: OrchestrationV2Command,
  person: string | null,
): OrchestrationV2Command {
  switch (command.type) {
    case "thread.create": {
      // Inherited sharing and a neutral context come only from the server's own launch paths.
      const {
        personSubject: _untrusted,
        sharedWith: _untrustedSharing,
        neutralContext: _untrustedContext,
        ...rest
      } = command;
      return person === null ? rest : { ...rest, personSubject: person };
    }
    case "message.dispatch":
    case "runtime-request.respond":
    case "thread.visit":
    case "thread.mark-unread":
    case "thread.pin":
    case "thread.unpin":
    case "thread.pin.reorder":
    case "thread.active.reorder":
    case "thread.metadata.update":
    case "thread.snooze":
    case "thread.unsnooze":
    case "thread.share":
    case "thread.unshare": {
      const { personSubject: _untrusted, ...rest } = command;
      return person === null ? rest : { ...rest, personSubject: person };
    }
    default:
      return command;
  }
}

export const make = Effect.fn("ThreadPeople.make")(function* (
  env: Readonly<Record<string, string | undefined>> = process.env,
) {
  const projections = yield* ProjectionStoreV2;
  // Read once, like account login itself: admission changes apply on the next launch.
  const people = yield* OidcAuth.loadPeople(env);
  const admitted = new Set(people?.people.map((entry) => entry.subject));

  const personForSession: ThreadPeople["Service"]["personForSession"] = (session) => {
    const subject = OidcAuth.oidcAccountSubject(session, people?.sessionSubjectPrefix);
    return Effect.succeed(
      subject === null || subject === people?.environmentOwnerSubject ? null : subject,
    );
  };

  const describe: ThreadPeople["Service"]["describe"] = (person) =>
    Effect.succeed({
      environmentOwnerSubject: people?.environmentOwnerSubject ?? null,
      selfSubject: person ?? people?.environmentOwnerSubject ?? null,
      people: people?.people ?? [],
    });

  const checkAccess: ThreadPeople["Service"]["checkAccess"] = Effect.fn("ThreadPeople.checkAccess")(
    function* (person, threadIds, targets = threadIds, newThreadId) {
      if (person === null) return { sees: true, owns: true, visibleThreadIds: threadIds };
      const meta = yield* projections.getThreadAccessMeta(threadIds);
      const visibleThreadIds = threadIds.filter((id) => {
        const thread = meta.get(id);
        return thread === undefined
          ? id === newThreadId
          : thread.deletedAt === null && threadVisibleTo(thread, person);
      });
      const owns = targets.every((id) => {
        const thread = meta.get(id);
        return thread === undefined
          ? id === newThreadId
          : thread.deletedAt === null && threadDrivenBy(thread, person);
      });
      return { sees: visibleThreadIds.length === threadIds.length, owns, visibleThreadIds };
    },
  );

  const sees: ThreadPeople["Service"]["sees"] = (person, threadIds, newThreadId) =>
    checkAccess(person, threadIds, [], newThreadId).pipe(Effect.map((access) => access.sees));

  const owns: ThreadPeople["Service"]["owns"] = (person, threadIds) =>
    checkAccess(person, threadIds).pipe(Effect.map((access) => access.owns));

  const readAccessMeta = (threadId: ThreadId) =>
    projections.getThreadAccessMeta([threadId]).pipe(
      Effect.map((meta) => meta.get(threadId)),
      Effect.mapError((cause) => new OrchestratorProjectionError({ threadId, cause })),
    );

  const attribute: ThreadPeople["Service"]["attribute"] = Effect.fn("ThreadPeople.attribute")(
    function* (command, person) {
      const attributed = withPerson(command, person);
      if (attributed.type === "runtime-request.respond") {
        // A missing thread is the orchestrator's rejection to make.
        const thread = yield* readAccessMeta(attributed.threadId);
        const owner = people?.environmentOwnerSubject;
        if (thread !== undefined && (thread.ownerSubject ?? owner) !== (person ?? owner)) {
          return yield* new ThreadOwnerOnlyError({ threadId: attributed.threadId });
        }
        return attributed;
      }
      if (attributed.type !== "thread.share") return attributed;
      if (!admitted.has(attributed.subject)) {
        return yield* new ThreadShareRejectedError({
          threadId: attributed.threadId,
          reason: "not_admitted",
        });
      }
      // A missing thread is the orchestrator's rejection to make.
      const thread = yield* readAccessMeta(attributed.threadId);
      if (
        thread !== undefined &&
        attributed.subject === (thread.ownerSubject ?? people?.environmentOwnerSubject)
      ) {
        return yield* new ThreadShareRejectedError({
          threadId: attributed.threadId,
          reason: "owner",
        });
      }
      return attributed;
    },
  );

  return ThreadPeople.of({ personForSession, describe, checkAccess, sees, owns, attribute });
});

export const layer = Layer.effect(ThreadPeople, make());
