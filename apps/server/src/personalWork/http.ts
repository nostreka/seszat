// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto has no timingSafeEqual.
import * as NodeCrypto from "node:crypto";
import { stableStringify } from "@seszat/shared/stableStringify";
import * as ByteSize from "effect/ByteSize";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";

import { ServerConfig } from "../config.ts";
import * as TasksClient from "./TasksClient.ts";
import { PersonalWorkError } from "./TasksClient.ts";

/**
 * Personal Work: an owner's assistant records a personal assignment as a Nostreka Tasks task in a
 * project the owner is a member of, reads it back and settles it. It exists only when the state
 * directory holds `personal-work.json`; each owner there authenticates with their own bearer
 * token. The `tetra` paths are those the assistant's runtime already calls.
 */
export const CONFIG_FILE = "personal-work.json";

const ConfigString = Schema.String.check(Schema.isTrimmed(), Schema.isMinLength(1));
const Configuration = Schema.Struct({
  tasks: Schema.Struct({ server: ConfigString, tokenFile: ConfigString }),
  owners: Schema.Array(
    Schema.Struct({ subject: ConfigString, account: ConfigString, tokenFile: ConfigString }),
  ),
}).check(
  Schema.makeFilter((config) => {
    if (!TasksClient.isSafeTasksServer(config.tasks.server))
      return "tasks.server must be an https:// URL, or http:// to a loopback address.";
    const { owners } = config;
    if (
      new Set(owners.map((owner) => owner.subject)).size !== owners.length ||
      new Set(owners.map((owner) => owner.account)).size !== owners.length
    )
      return "Each owner needs a distinct subject and account.";
    return true;
  }),
);
type Owner = (typeof Configuration.Type)["owners"][number];

const Id = Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(200));
const Text = Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(20_000));
const Uuid = Schema.String.check(
  Schema.isPattern(/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/),
);
const Title = Schema.String.check(
  Schema.isTrimmed(),
  Schema.isMinLength(1),
  Schema.isMaxLength(200),
);
const PersonalWorkRequest = Schema.Struct({
  version: Schema.Literal(1),
  assignmentId: Uuid,
  ownerRequest: Schema.Struct({
    conversationId: Id,
    messageId: Id,
    text: Text,
    createdAt: Schema.String,
  }),
  // A new task in a project the owner reads, or an existing open task there.
  outcome: Schema.Union([
    Schema.Struct({ projectUid: Id, title: Title }),
    Schema.Struct({ issueUid: Id }),
  ]),
  text: Text,
});
const PersonalWorkRead = Schema.Struct({ version: Schema.Literal(1), issueUid: Id });
const PersonalWorkSettle = Schema.Struct({
  version: Schema.Literal(1),
  assignmentId: Uuid,
  issueUid: Id,
  requestId: Uuid,
  reason: Schema.Literals(["done", "cancelled"]),
  message: Text,
});
/** The body carries nothing (an empty Struct admits any key). */
const WorkProjectsRequest = Schema.Record(Schema.String, Schema.Never);
const WorkTasksRequest = Schema.Struct({ projectUid: Id, query: Schema.optional(Title) });
const decodeStoredRequest = Schema.decodeEffect(Schema.fromJsonString(PersonalWorkRequest));

const MAX_BODY_BYTES = 64 * 1024;
const notFound = () =>
  new PersonalWorkError({
    message: "This personal assignment or task is unavailable.",
    status: 404,
  });
const conflict = (message: string) => new PersonalWorkError({ message, status: 409 });

const loadConfiguration = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const file = path.join((yield* ServerConfig).stateDir, CONFIG_FILE);
  if (!(yield* fs.exists(file).pipe(Effect.orElseSucceed(() => false)))) return Option.none();
  return yield* fs.readFileString(file).pipe(
    Effect.flatMap(
      Schema.decodeUnknownEffect(Schema.fromJsonString(Configuration), {
        onExcessProperty: "error",
      }),
    ),
    Effect.asSome,
    Effect.catch((error) =>
      Effect.logError("Personal Work stays off: its configuration cannot be loaded.", {
        file,
        error: String(error),
      }).pipe(Effect.as(Option.none())),
    ),
  );
});

const digest = (value: string) => NodeCrypto.createHash("sha256").update(value).digest();

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const loaded = yield* loadConfiguration;
    if (Option.isNone(loaded)) return;
    const config = loaded.value;
    const fs = yield* FileSystem.FileSystem;
    const sql = yield* SqlClient.SqlClient;
    const router = yield* HttpRouter.HttpRouter;
    const tasks = yield* TasksClient.make(config.tasks);
    yield* Effect.logInfo("Personal Work is on.", { owners: config.owners.length });

    /** The one owner whose token the bearer is; token files are read again for every request. */
    const authenticate = Effect.fn("PersonalWork.authenticate")(function* (authorization: string) {
      if (!authorization.startsWith("Bearer ") || authorization.length > 4096) return null;
      const provided = digest(authorization.slice("Bearer ".length));
      const matches = yield* Effect.forEach(config.owners, (owner) =>
        fs.readFileString(owner.tokenFile).pipe(
          Effect.map((token) => token.trim()),
          Effect.map((token) =>
            token.length >= 32 && NodeCrypto.timingSafeEqual(provided, digest(token))
              ? owner
              : null,
          ),
          Effect.orElseSucceed(() => null),
        ),
      );
      const matched = matches.filter((owner) => owner !== null);
      return matched.length === 1 ? matched[0]! : null;
    });

    const readPersonalWork = Effect.fn("PersonalWork.read")(function* (
      issueUid: string,
      owner: Owner,
    ) {
      const linked = yield* sql`SELECT 1 FROM tetra_personal_work
        WHERE issue_uid = ${issueUid} AND owner_subject = ${owner.subject}
        AND owner_account = ${owner.account} LIMIT 1`;
      if (linked.length === 0) return yield* notFound();
      return { task: (yield* tasks.task(issueUid, owner.account)).task };
    });

    const createPersonalWork = Effect.fn("PersonalWork.create")(function* (
      request: typeof PersonalWorkRequest.Type,
      owner: Owner,
    ) {
      const body = stableStringify(request);
      yield* sql`INSERT OR IGNORE INTO tetra_personal_work
        (assignment_id, owner_subject, owner_account, body_json, created_at)
        VALUES (${request.assignmentId}, ${owner.subject}, ${owner.account}, ${body},
          ${DateTime.formatIso(yield* DateTime.now)})`;
      const [row] = yield* sql<{ readonly body_json: string; readonly issue_uid: string | null }>`
        SELECT body_json, issue_uid FROM tetra_personal_work
        WHERE assignment_id = ${request.assignmentId} AND owner_subject = ${owner.subject}
        AND owner_account = ${owner.account}`;
      if (row === undefined) return yield* notFound();
      if (row.body_json !== body)
        return yield* conflict("This assignment identifier already names different work.");
      let issueUid = row.issue_uid;
      if (issueUid === null) {
        const { outcome } = request;
        if ("issueUid" in outcome) {
          const existing = yield* tasks.task(outcome.issueUid, owner.account);
          if (existing.claimed)
            return yield* conflict(
              "This Work task has an active execution claim. Choose an unclaimed task.",
            );
          if (existing.task.status !== "open")
            return yield* conflict(
              "The selected Work task is closed. Choose an open task or a new outcome.",
            );
          issueUid = existing.task.issueUid;
        } else {
          issueUid = yield* tasks.createTask(
            {
              projectUid: outcome.projectUid,
              title: outcome.title,
              body: `Personal assignment carried out by Tet. Source conversation: ${request.ownerRequest.conversationId}.\n\nOwner instruction:\n${request.ownerRequest.text}\n\n${request.text}`,
              creationKey: `tet-personal:${owner.subject}:${request.assignmentId}`,
            },
            owner.account,
          );
        }
        const linkedUid = issueUid;
        // A task is one owner's: another owner's assignment cannot take it over.
        yield* sql.withTransaction(
          Effect.gen(function* () {
            const foreign = yield* sql`SELECT 1 FROM tetra_personal_work
              WHERE issue_uid = ${linkedUid}
              AND (owner_subject IS NOT ${owner.subject} OR owner_account IS NOT ${owner.account})
              LIMIT 1`;
            if (foreign.length > 0) return yield* notFound();
            yield* sql`UPDATE tetra_personal_work SET issue_uid = ${linkedUid}
              WHERE assignment_id = ${request.assignmentId} AND owner_subject = ${owner.subject}
              AND owner_account = ${owner.account}`;
          }),
        );
      }
      return { assignmentId: request.assignmentId, ...(yield* readPersonalWork(issueUid, owner)) };
    });

    /** Closes the assignment's task once; a replay answers with the task as it now is. */
    const settlePersonalWork = Effect.fn("PersonalWork.settle")(function* (
      request: typeof PersonalWorkSettle.Type,
      owner: Owner,
    ) {
      const [link] = yield* sql<{ readonly issue_uid: string | null; readonly body_json: string }>`
        SELECT issue_uid, body_json FROM tetra_personal_work
        WHERE assignment_id = ${request.assignmentId} AND owner_subject = ${owner.subject}
        AND owner_account = ${owner.account}`;
      if (link?.issue_uid !== request.issueUid) return yield* notFound();
      const source = yield* decodeStoredRequest(link.body_json).pipe(
        Effect.mapError(
          () =>
            new PersonalWorkError({
              message: "Personal work storage is unavailable.",
              status: 503,
            }),
        ),
      );
      const body = stableStringify(request);
      const current = yield* readPersonalWork(request.issueUid, owner);
      yield* sql`INSERT OR IGNORE INTO tetra_personal_work_settlements
        (request_id, assignment_id, body_json, expected_revision)
        VALUES (${request.requestId}, ${request.assignmentId}, ${body}, ${current.task.revision})`;
      const [row] = yield* sql<{
        readonly body_json: string;
        readonly result_json: string | null;
        readonly expected_revision: number;
      }>`SELECT body_json, result_json, expected_revision FROM tetra_personal_work_settlements
        WHERE request_id = ${request.requestId} AND assignment_id = ${request.assignmentId}`;
      if (row === undefined) return yield* notFound();
      if (row.body_json !== body)
        return yield* conflict("This settlement identifier already names a different operation.");
      if (row.result_json !== null) return yield* readPersonalWork(request.issueUid, owner);
      const done = request.reason === "done";
      const task = yield* tasks.closeTask(
        {
          issueUid: request.issueUid,
          expectedRevision: row.expected_revision,
          reason: done ? "done" : "wontfix",
          message: done
            ? `Tet completed the commissioned personal assignment. ${request.message}`
            : `The owner cancelled this personal assignment; no further work is commissioned. ${request.message}`,
          evidence: done
            ? [{ type: "external", account: `tetrachat:${source.ownerRequest.conversationId}` }]
            : [],
        },
        owner.account,
      );
      yield* sql`UPDATE tetra_personal_work_settlements SET result_json = ${stableStringify(task)}
        WHERE request_id = ${request.requestId} AND assignment_id = ${request.assignmentId}`;
      return { task };
    });

    const route = (
      name: string,
      invalid: string,
      handle: (
        body: unknown,
        owner: Owner,
      ) => Effect.Effect<unknown, PersonalWorkError | SqlError | Schema.SchemaError>,
    ) => {
      const refuse = (status: number, error: string) =>
        Effect.succeed(HttpServerResponse.jsonUnsafe({ error }, { status }));
      return router.add(
        "POST",
        `/api/internal/tetra/${name}`,
        Effect.gen(function* () {
          const request = yield* HttpServerRequest.HttpServerRequest;
          const owner = yield* authenticate(request.headers.authorization ?? "");
          if (owner === null) return yield* refuse(401, "unauthorized");
          const body = yield* request.json.pipe(
            Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(MAX_BODY_BYTES)),
            Effect.option,
          );
          if (Option.isNone(body)) return yield* refuse(400, invalid);
          return HttpServerResponse.jsonUnsafe(yield* handle(body.value, owner), { status: 202 });
        }).pipe(
          Effect.catchTags({
            PersonalWorkError: (error) => refuse(error.status, error.message),
            SqlError: () => refuse(503, "Personal work storage is unavailable."),
            SchemaError: () => refuse(400, invalid),
          }),
        ),
      );
    };
    const decode = <S extends Schema.Codec<unknown, unknown>>(schema: S) =>
      Schema.decodeUnknownEffect(schema, { onExcessProperty: "error" });

    yield* route("personal-work", "Invalid personal work request.", (body, owner) =>
      decode(PersonalWorkRequest)(body).pipe(
        Effect.flatMap((request) => createPersonalWork(request, owner)),
      ),
    );
    yield* route("personal-work-read", "Invalid personal work read.", (body, owner) =>
      decode(PersonalWorkRead)(body).pipe(
        Effect.flatMap((request) => readPersonalWork(request.issueUid, owner)),
      ),
    );
    yield* route("personal-work-settle", "Invalid personal work settlement.", (body, owner) =>
      decode(PersonalWorkSettle)(body).pipe(
        Effect.flatMap((request) => settlePersonalWork(request, owner)),
      ),
    );
    yield* route("work-projects", "Invalid work project request.", (body, owner) =>
      decode(WorkProjectsRequest)(body).pipe(
        Effect.andThen(tasks.listProjects(owner.account)),
        Effect.map((projects) => ({ projects })),
      ),
    );
    yield* route("work-tasks", "Invalid work task request.", (body, owner) =>
      decode(WorkTasksRequest)(body).pipe(
        Effect.flatMap((request) => tasks.listTasks(request, owner.account)),
      ),
    );
  }),
);
