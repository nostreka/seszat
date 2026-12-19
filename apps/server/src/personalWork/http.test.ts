import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { HttpClient, HttpClientResponse, HttpRouter } from "effect/http";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { layer } from "./http.ts";

const ownerToken = "test-only-owner-token-000000000000000000000";
const tasksToken = "test-only-tasks-token-000000000000000000000";
const assignmentId = "0b6f7c1e-8a2d-4f3b-9c5e-1d2a3b4c5d6e";
const settlementId = "1c7f8d2e-9b3e-4a4c-8d6f-2e3b4c5d6e7f";

/** Just enough of Nostreka Tasks for one assignment in one member project. */
const fakeTasks = () => {
  const issues = new Map<
    string,
    { short_id: string; title: string; status: string; revision: number }
  >();
  const calls = { created: 0, closed: 0 };
  const client = HttpClient.make((request) =>
    Effect.sync(() => {
      const url = new URL(request.url);
      const route = `${request.method} ${url.pathname}`;
      const issue = (uid: string) => ({ uid, project_uid: "P1", ...issues.get(uid)! });
      const body = (): unknown => {
        if (request.headers.authorization !== `Bearer ${tasksToken}`) return null;
        if (route === "GET /api/v1/projects")
          return {
            projects: [
              { id: 1, uid: "P1", name: "home", metadata: { "nostreka.members": ["account-a"] } },
              { id: 2, uid: "P2", name: "elsewhere", metadata: null },
            ],
          };
        if (route === "GET /api/v1/projects/1")
          return { aliases: [{ alias_identity: " github.com/example/home " }] };
        if (route === "GET /api/v1/projects/1/issues")
          return {
            issues: url.searchParams.has("meta")
              ? null
              : [...issues.keys()]
                  .map(issue)
                  .filter((row) => row.status === url.searchParams.get("status"))
                  .map((row) => ({ ...row, qualified_id: `home#${row.short_id}` })),
          };
        if (route === "POST /api/v1/projects/1/issues") {
          calls.created += 1;
          issues.set("01J00000000000000000000001", {
            short_id: "a1",
            title: "Buy milk",
            status: "open",
            revision: 1,
          });
          return { issue: { uid: "01J00000000000000000000001" } };
        }
        if (route.startsWith("GET /api/v1/issues/")) {
          const uid = decodeURIComponent(url.pathname.slice("/api/v1/issues/".length));
          return issues.has(uid) ? { issue: issue(uid) } : undefined;
        }
        if (route === "POST /api/v1/projects/1/issues/a1/actions/close") {
          calls.closed += 1;
          const closed = issues.get("01J00000000000000000000001")!;
          issues.set("01J00000000000000000000001", {
            ...closed,
            status: "closed",
            revision: closed.revision + 1,
          });
          return { changed: true };
        }
        return undefined;
      };
      const answer = body();
      return HttpClientResponse.fromWeb(
        request,
        answer === undefined
          ? new Response(null, { status: 404 })
          : answer === null
            ? new Response(null, { status: 401 })
            : Response.json(answer),
      );
    }),
  );
  return { client, calls };
};

// Catches a change to the routes' paths, bearer handling, replay or response shapes that the
// assistant runtime's strict personal Work client (extra keys forbidden) would no longer accept.
it.effect("serves the personal Work wire contract the assistant runtime calls", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-personal-work-" });
    yield* fs.makeDirectory(`${baseDir}/userdata`, { recursive: true });
    yield* fs.writeFileString(`${baseDir}/owner-token`, ownerToken);
    yield* fs.writeFileString(`${baseDir}/tasks-token`, `${tasksToken}\n`);
    yield* fs.writeFileString(
      `${baseDir}/userdata/personal-work.json`,
      JSON.stringify({
        tasks: { server: "https://tasks.example.test/", tokenFile: `${baseDir}/tasks-token` },
        owners: [{ subject: "owner-a", account: "account-a", tokenFile: `${baseDir}/owner-token` }],
      }),
    );
    const tasks = fakeTasks();
    const app = HttpRouter.toWebHandler(
      layer.pipe(
        Layer.provide(ServerConfig.layerTest(baseDir, baseDir)),
        Layer.provide(SqlitePersistence.layerMemory),
        Layer.provide(Layer.succeed(HttpClient.HttpClient, tasks.client)),
        Layer.provide(NodeServices.layer),
      ),
      { disableLogger: true },
    );
    yield* Effect.addFinalizer(() => Effect.promise(app.dispose));
    const post = (name: string, body: unknown, token = ownerToken) =>
      Effect.promise(async () => {
        const response = await app.handler(
          new Request(`http://localhost/api/internal/tetra/${name}`, {
            method: "POST",
            headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
            body: JSON.stringify(body),
          }),
        );
        return { status: response.status, body: await response.json() };
      });

    assert.deepStrictEqual(
      yield* post("work-projects", {}, "not-the-owner-token-00000000000000000"),
      {
        status: 401,
        body: { error: "unauthorized" },
      },
    );
    assert.deepStrictEqual(yield* post("work-projects", {}), {
      status: 202,
      body: {
        projects: [{ uid: "P1", name: "home", repositoryAliases: ["github.com/example/home"] }],
      },
    });

    const assignment = {
      version: 1,
      assignmentId,
      ownerRequest: {
        conversationId: "conversation-1",
        messageId: "message-1",
        text: "Remind me to buy milk.",
        createdAt: "2026-12-19T08:00:00.000Z",
      },
      outcome: { projectUid: "P1", title: "Buy milk" },
      text: "Track buying milk.",
    };
    const open = {
      issueUid: "01J00000000000000000000001",
      qualifiedRef: "home#a1",
      title: "Buy milk",
      status: "open",
      revision: 1,
    };
    const created = { status: 202, body: { assignmentId, task: open } };
    assert.deepStrictEqual(yield* post("personal-work", assignment), created);
    assert.deepStrictEqual(yield* post("personal-work", assignment), created);
    assert.strictEqual(tasks.calls.created, 1);
    assert.strictEqual(
      (yield* post("personal-work", { ...assignment, text: "Something else." })).status,
      409,
    );

    assert.deepStrictEqual(yield* post("work-tasks", { projectUid: "P1" }), {
      status: 202,
      body: {
        tasks: [
          { issueUid: open.issueUid, qualifiedRef: "home#a1", title: "Buy milk", status: "open" },
        ],
        truncated: false,
      },
    });
    assert.deepStrictEqual(
      yield* post("personal-work-read", { version: 1, issueUid: open.issueUid }),
      {
        status: 202,
        body: { task: open },
      },
    );
    assert.strictEqual(
      (yield* post("personal-work-read", { version: 1, issueUid: open.issueUid, owner: "x" }))
        .status,
      400,
    );

    const settlement = {
      version: 1,
      assignmentId,
      issueUid: open.issueUid,
      requestId: settlementId,
      reason: "done",
      message: "Bought.",
    };
    const settled = { status: 202, body: { task: { ...open, status: "closed", revision: 2 } } };
    assert.deepStrictEqual(yield* post("personal-work-settle", settlement), settled);
    assert.deepStrictEqual(yield* post("personal-work-settle", settlement), settled);
    assert.strictEqual(tasks.calls.closed, 1);

    // Token files are read for every request, so a rotated token applies without a restart.
    const rotated = "test-only-rotated-owner-token-0000000000000";
    yield* fs.writeFileString(`${baseDir}/owner-token`, rotated);
    assert.strictEqual((yield* post("work-projects", {})).status, 401);
    assert.strictEqual((yield* post("work-projects", {}, rotated)).status, 202);
  }).pipe(Effect.provide(NodeServices.layer)),
);
