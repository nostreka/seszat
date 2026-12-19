import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";

/**
 * The part of the Nostreka Tasks (Kata) HTTP API that personal Work uses. Its errors carry the
 * HTTP status a caller is answered with and never the server URL or a token.
 */
export class PersonalWorkError extends Schema.TaggedError<PersonalWorkError>()(
  "PersonalWorkError",
  { message: Schema.String, status: Schema.Int },
) {}

/** Kata's issue metadata recording the key a task was created with, so a late retry finds it. */
const CREATION_KEY = "seszat.creation_key";
/** Project metadata naming the account subjects that may read the project. */
const MEMBERS_KEY = "nostreka.members";
/** The identity this server writes to Kata as. */
const ACTOR = "seszat";
const OPEN_TASK_LIMIT = 200;
const CLOSED_TASK_LIMIT = 50;
const SEARCH_LIMIT = 50;
const REQUEST_TIMEOUT = Duration.seconds(30);
const QUALIFIED_REF = /^(?<project>[^#\s]+)#(?<ref>[^#\s]+)$/u;
const ISSUE_UID = /^[0-9A-HJKMNP-TV-Z]{26}$/iu;

/** Kata sends `null` rather than omitting empty arrays. */
const KataArray = <S extends Schema.Top>(item: S) =>
  Schema.optional(Schema.NullOr(Schema.Array(item)));
const ProjectList = Schema.Struct({
  projects: KataArray(
    Schema.Struct({
      id: Schema.Number,
      uid: Schema.String,
      name: Schema.String,
      metadata: Schema.optional(Schema.NullOr(Schema.Record(Schema.String, Schema.Unknown))),
    }),
  ),
});
const ProjectDetail = Schema.Struct({
  aliases: KataArray(Schema.Struct({ alias_identity: Schema.String })),
});
const IssueList = Schema.Struct({
  issues: KataArray(
    Schema.Struct({
      uid: Schema.String,
      qualified_id: Schema.String,
      title: Schema.String,
      status: Schema.String,
    }),
  ),
});
const IssueDetail = Schema.Struct({
  issue: Schema.Struct({
    uid: Schema.String,
    project_uid: Schema.String,
    short_id: Schema.String,
    revision: Schema.Int,
    title: Schema.String,
    status: Schema.String,
  }),
  claim: Schema.optional(Schema.Struct({ released_at: Schema.optional(Schema.String) })),
});
const CreatedIssue = Schema.Struct({ issue: Schema.Struct({ uid: Schema.String }) });
const SearchHits = Schema.Struct({
  results: Schema.NullOr(
    Schema.Array(Schema.Struct({ issue: Schema.Struct({ uid: Schema.String }) })),
  ),
});
const Closed = Schema.Struct({ changed: Schema.Boolean });

export interface Project {
  readonly id: number;
  readonly uid: string;
  readonly name: string;
}
export interface ListedTask {
  readonly issueUid: string;
  readonly qualifiedRef: string;
  readonly title: string;
  readonly status: "open" | "closed";
}
export interface Task extends ListedTask {
  readonly revision: number;
}
interface TaskDetail {
  readonly task: Task;
  readonly project: Project;
  readonly shortId: string;
  /** Whether somebody holds an execution claim on it. */
  readonly claimed: boolean;
}

/** Anything Kata does not call closed is still open. */
const statusOf = (status: string) => (status === "closed" ? "closed" : "open");

/** HTTPS, or plaintext only to this machine: a bearer token never travels in cleartext. */
export function isSafeTasksServer(server: string): boolean {
  let url: URL;
  try {
    url = new URL(server);
  } catch {
    return false;
  }
  if (url.username || url.password || url.search || url.hash) return false;
  if (url.protocol === "https:") return true;
  return (
    url.protocol === "http:" &&
    (url.hostname === "localhost" ||
      url.hostname === "[::1]" ||
      /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/u.test(url.hostname))
  );
}

const failure = (status: number, message: string) => new PersonalWorkError({ status, message });
const unreachable = () => failure(503, "Nostreka Tasks could not be reached.");
const taskNotFound = () => failure(404, "Nostreka Tasks has no task.");
const projectNotFound = () => failure(404, "Nostreka Tasks has no such project.");

/** A Tasks client for one server, whose token file is read again for every request. */
export const make = Effect.fn("PersonalWork.makeTasksClient")(function* (config: {
  readonly server: string;
  readonly tokenFile: string;
}) {
  const http = yield* HttpClient.HttpClient;
  const fs = yield* FileSystem.FileSystem;
  const base = config.server.replace(/\/+$/u, "");

  const request = Effect.fn("PersonalWork.tasksRequest")(
    function* <S extends Schema.Top>(input: {
      readonly path: string;
      readonly subject: string;
      readonly schema: S;
      readonly body?: unknown;
      readonly idempotencyKey?: string;
    }): Effect.fn.Return<S["Type"], PersonalWorkError, S["DecodingServices"]> {
      const token = (yield* fs
        .readFileString(config.tokenFile)
        .pipe(Effect.orElseSucceed(() => ""))).trim();
      if (token === "") return yield* failure(503, "The Nostreka Tasks credential is unavailable.");
      const url = `${base}${input.path}`;
      const prepared = (
        input.body === undefined ? HttpClientRequest.get(url) : HttpClientRequest.post(url)
      ).pipe(
        HttpClientRequest.acceptJson,
        HttpClientRequest.bearerToken(token),
        input.idempotencyKey === undefined
          ? (self) => self
          : HttpClientRequest.setHeader("idempotency-key", input.idempotencyKey),
      );
      const response = yield* (
        input.body === undefined
          ? Effect.succeed(prepared)
          : HttpClientRequest.bodyJson(prepared, input.body)
      ).pipe(
        Effect.flatMap(http.execute),
        // The cause can carry the server URL, so it is logged rather than answered.
        Effect.tapError((cause) =>
          Effect.logWarning("personal-work.tasks.request-failed", { cause }),
        ),
        Effect.mapError(unreachable),
      );
      if (response.status === 404)
        return yield* failure(404, `Nostreka Tasks has no ${input.subject}.`);
      if (response.status === 412)
        return yield* failure(409, `Nostreka Tasks has a newer revision of the ${input.subject}.`);
      if (response.status < 200 || response.status >= 300)
        return yield* failure(
          503,
          `Nostreka Tasks rejected the request for ${input.subject} with HTTP ${response.status}.`,
        );
      return yield* HttpClientResponse.schemaBodyJson(input.schema)(response).pipe(
        Effect.mapError(() =>
          failure(503, `Nostreka Tasks returned an unreadable response for ${input.subject}.`),
        ),
      );
    },
    (effect) =>
      effect.pipe(
        Effect.timeoutOrElse({
          duration: REQUEST_TIMEOUT,
          orElse: () => Effect.fail(unreachable()),
        }),
      ),
  );

  /** Every project, and those the account is a member of. */
  const projects = Effect.fn("PersonalWork.projects")(function* (account: string) {
    const all =
      (yield* request({ path: "/api/v1/projects", subject: "projects", schema: ProjectList }))
        .projects ?? [];
    const readable = all.filter((project) => {
      const members = project.metadata?.[MEMBERS_KEY];
      return (
        Array.isArray(members) &&
        members.some((member) => Predicate.isString(member) && member.trim() === account)
      );
    });
    return { all, readable };
  });

  const readableProject = Effect.fn("PersonalWork.readableProject")(function* (
    projectUid: string,
    account: string,
  ) {
    const { readable } = yield* projects(account);
    const project = readable.find((candidate) => candidate.uid === projectUid);
    return project ?? (yield* projectNotFound());
  });

  const detail = Effect.fn("PersonalWork.taskDetail")(function* (
    path: string,
    all: ReadonlyArray<Project>,
  ) {
    const { issue, claim } = yield* request({ path, subject: "task", schema: IssueDetail });
    const project = all.find((candidate) => candidate.uid === issue.project_uid);
    if (project === undefined)
      return yield* failure(503, "Nostreka Tasks returned an unavailable task identity.");
    return {
      task: {
        issueUid: issue.uid,
        qualifiedRef: `${project.name}#${issue.short_id}`,
        title: issue.title,
        status: statusOf(issue.status),
        revision: issue.revision,
      },
      project,
      shortId: issue.short_id,
      // A released claim is history: only a claim somebody still holds counts.
      claimed: claim !== undefined && (claim.released_at ?? "").trim() === "",
    } satisfies TaskDetail;
  });

  /** A task in a project the account reads; any other task is missing. */
  const task = Effect.fn("PersonalWork.task")(function* (issueUid: string, account: string) {
    const { all, readable } = yield* projects(account);
    const found = yield* detail(`/api/v1/issues/${encodeURIComponent(issueUid)}`, all);
    if (found.task.issueUid !== issueUid)
      return yield* failure(503, "Nostreka Tasks returned an unavailable task identity.");
    if (!readable.some((project) => project.uid === found.project.uid))
      return yield* taskNotFound();
    return found;
  });

  /** One readable project's open tasks and its most recently closed ones, or a search in it. */
  const listTasks = Effect.fn("PersonalWork.listTasks")(function* (
    input: { readonly projectUid: string; readonly query?: string | undefined },
    account: string,
  ) {
    const { all, readable } = yield* projects(account);
    const project = readable.find((candidate) => candidate.uid === input.projectUid);
    if (project === undefined) return yield* projectNotFound();
    const { query } = input;
    if (query === undefined) {
      // One row past each cap makes the truncation flags exact.
      const read = (status: "open" | "closed", limit: number) =>
        request({
          path: `/api/v1/projects/${project.id}/issues?status=${status}&limit=${limit + 1}`,
          subject: `issues of project ${project.name}`,
          schema: IssueList,
        }).pipe(Effect.map((response) => response.issues ?? []));
      const open = yield* read("open", OPEN_TASK_LIMIT);
      const closed = yield* read("closed", CLOSED_TASK_LIMIT);
      return {
        tasks: [...open.slice(0, OPEN_TASK_LIMIT), ...closed.slice(0, CLOSED_TASK_LIMIT)].map(
          (issue): ListedTask => ({
            issueUid: issue.uid,
            qualifiedRef: issue.qualified_id,
            title: issue.title,
            status: statusOf(issue.status),
          }),
        ),
        truncated: open.length > OPEN_TASK_LIMIT || closed.length > CLOSED_TASK_LIMIT,
      };
    }
    // An exact reference or task UID names one task, listed when it is in this project.
    const exact = QUALIFIED_REF.exec(query)?.groups;
    if (exact?.project !== undefined && exact.ref !== undefined) {
      if (exact.project !== project.name) return { tasks: [], truncated: false };
      const found = yield* detail(
        `/api/v1/projects/${project.id}/issues/${encodeURIComponent(exact.ref)}`,
        all,
      );
      return { tasks: [found.task], truncated: false };
    }
    if (ISSUE_UID.test(query)) {
      const found = yield* detail(`/api/v1/issues/${encodeURIComponent(query)}`, all);
      return {
        tasks: found.project.uid === project.uid ? [found.task] : [],
        truncated: false,
      };
    }
    const hits =
      (yield* request({
        path: `/api/v1/projects/${project.id}/search?q=${encodeURIComponent(query)}&mode=lexical&limit=${SEARCH_LIMIT + 1}`,
        subject: "task search",
        schema: SearchHits,
      })).results ?? [];
    // Search hits carry no status; each task's own read does.
    const tasks = yield* Effect.forEach(
      hits.slice(0, SEARCH_LIMIT),
      (hit) =>
        detail(`/api/v1/issues/${encodeURIComponent(hit.issue.uid)}`, all).pipe(
          Effect.map((found) => found.task),
        ),
      { concurrency: 4 },
    );
    return { tasks, truncated: hits.length > SEARCH_LIMIT };
  });

  return {
    /** The account's projects with their repository aliases, which only each project's detail carries. */
    listProjects: Effect.fn("PersonalWork.listProjects")(function* (account: string) {
      const { readable } = yield* projects(account);
      return yield* Effect.forEach(
        readable,
        (project) =>
          request({
            path: `/api/v1/projects/${project.id}`,
            subject: `project ${project.name}`,
            schema: ProjectDetail,
          }).pipe(
            Effect.map((detail) => ({
              uid: project.uid,
              name: project.name,
              repositoryAliases: (detail.aliases ?? [])
                .map((alias) => alias.alias_identity.trim())
                .filter((alias) => alias !== ""),
            })),
          ),
        { concurrency: 8 },
      );
    }),
    listTasks,
    task,
    /**
     * Creates a task in a project the account reads, or returns the one an earlier call with this
     * key created. Kata replays an idempotency key for seven days; the key, also stored as the
     * task's metadata, finds the task after that.
     */
    createTask: Effect.fn("PersonalWork.createTask")(function* (
      input: {
        readonly projectUid: string;
        readonly title: string;
        readonly body: string;
        readonly creationKey: string;
      },
      account: string,
    ) {
      const project = yield* readableProject(input.projectUid, account);
      const marker = encodeURIComponent(`${CREATION_KEY}=${input.creationKey}`);
      const existing = (yield* request({
        path: `/api/v1/projects/${project.id}/issues?meta=${marker}&limit=1`,
        subject: `tasks of project ${project.name}`,
        schema: IssueList,
      })).issues?.[0];
      if (existing !== undefined) return existing.uid;
      const created = yield* request({
        path: `/api/v1/projects/${project.id}/issues`,
        subject: `a task in project ${project.name}`,
        schema: CreatedIssue,
        idempotencyKey: input.creationKey,
        body: {
          actor: ACTOR,
          title: input.title,
          body: input.body,
          // The caller chose a distinct outcome; a similar title is not a duplicate.
          force_new: true,
          metadata: { [CREATION_KEY]: input.creationKey },
        },
      });
      return created.issue.uid;
    }),
    /**
     * Closes a readable task still at the revision the settlement was admitted against. A closed or
     * changed task is returned as it is.
     */
    closeTask: Effect.fn("PersonalWork.closeTask")(function* (
      input: {
        readonly issueUid: string;
        readonly expectedRevision: number;
        readonly reason: "done" | "wontfix";
        readonly message: string;
        readonly evidence: ReadonlyArray<unknown>;
      },
      account: string,
    ) {
      const current = yield* task(input.issueUid, account);
      if (current.task.status === "closed" || current.task.revision !== input.expectedRevision)
        return current.task;
      if (current.claimed)
        return yield* failure(
          409,
          "This Work task has an active execution claim. Release it before personal settlement.",
        );
      yield* request({
        path: `/api/v1/projects/${current.project.id}/issues/${encodeURIComponent(current.shortId)}/actions/close`,
        subject: `completion of ${current.task.qualifiedRef}`,
        schema: Closed,
        body: {
          actor: ACTOR,
          reason: input.reason,
          message: input.message,
          evidence: input.evidence,
        },
      });
      return (yield* task(input.issueUid, account)).task;
    }),
  };
});

export type TasksClient = Effect.Success<ReturnType<typeof make>>;
