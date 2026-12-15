import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  AuthSessionId,
  CommandId,
  EnvironmentAuthenticatedAuth,
  EnvironmentAuthenticatedPrincipal,
  EnvironmentHttpApi,
  EnvironmentId,
  ORCHESTRATION_PROTOCOL_HEADER,
  ORCHESTRATION_PROTOCOL_VERSION_TEXT,
  ProviderInstanceId,
  RuntimeRequestId,
  ThreadId,
  type AuthEnvironmentScope,
} from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as Etag from "effect/http/Etag";
import * as HttpPlatform from "effect/http/HttpPlatform";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";

import * as OidcAuth from "../auth/OidcAuth.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectEnrichmentService from "../project/ProjectEnrichmentService.ts";
import * as OrchestrationHttp from "./http.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as ThreadPeople from "./ThreadPeople.ts";

const OWNER = "owner-subject";
const MEMBER = "member-subject";
const OTHER = "other-subject";
const threadId = ThreadId.make("people-thread");
const ownerThreadId = ThreadId.make("owner-thread");
const deletedThreadId = ThreadId.make("deleted-thread");
const missingThreadId = ThreadId.make("missing-thread");

const account = (subject: string, prefix = "oidc:") => ({
  subject: `${prefix}${subject}`,
  method: "bearer-access-token",
});

const writeAccounts = (settings: Record<string, unknown>) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig.ServerConfig;
    yield* fs.writeFileString(
      path.join(config.stateDir, OidcAuth.OIDC_CONFIG_FILE),
      JSON.stringify({
        issuer: "https://id.example",
        audience: "seszat",
        clientIds: ["web"],
        ...settings,
      }),
    );
  });

const NOW = DateTime.makeUnsafe("2026-01-01T00:00:00.000Z");

const accessStore = Layer.merge(
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
  Layer.effectDiscard(
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      for (const shell of [
        { id: threadId, ownerSubject: MEMBER, deletedAt: null },
        { id: ownerThreadId, ownerSubject: OWNER, sharedWith: [OTHER], deletedAt: null },
        { id: deletedThreadId, ownerSubject: MEMBER, deletedAt: NOW },
      ]) {
        yield* sql`INSERT INTO orchestration_v2_projection_threads
        (thread_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, deleted_at, payload_json)
        VALUES (${shell.id}, 'Thread', 'codex', 'full-access', 'default', 'now', 'now',
          ${shell.deletedAt === null ? null : DateTime.formatIso(shell.deletedAt)}, ${JSON.stringify(shell)})`;
      }
    }),
  ),
).pipe(Layer.provide(SqlitePersistence.layerMemory));

const mockThreadManagement = Layer.mock(ThreadManagement.ThreadManagementService)({
  getThreadTranscript: (id) =>
    Effect.succeed({
      threadId: id,
      updatedAt: NOW,
      title: "Member Thread",
      items: [],
    }),
});

// Catches: a client spoofing personSubject, sharing with non-admitted people, seeing missing/deleted
// or other people's threads, or escalating when OIDC config is missing/invalid.
it.effect(
  "attributes commands, enforces missing/deleted sees rules, and fails closed without config",
  () =>
    Effect.gen(function* () {
      yield* writeAccounts({
        ownerSubjects: [OWNER, MEMBER],
        environmentOwnerSubject: OWNER,
        ownerNames: { [OWNER]: "Owner" },
      });
      const people = yield* ThreadPeople.make({});

      expect(yield* people.personForSession(account(MEMBER))).toBe(MEMBER);
      expect(yield* people.personForSession(account(OWNER))).toBeNull();
      expect(
        yield* people.personForSession({
          subject: `oidc:${MEMBER}`,
          method: "browser-session-cookie",
        }),
      ).toBeNull();
      expect(yield* people.describe(MEMBER)).toEqual({
        environmentOwnerSubject: OWNER,
        selfSubject: MEMBER,
        people: [
          { subject: OWNER, name: "Owner" },
          { subject: MEMBER, name: null },
        ],
      });

      const spoofedPin = {
        type: "thread.pin" as const,
        commandId: CommandId.make("people-pin"),
        threadId,
        personSubject: OWNER,
      };
      expect(yield* people.attribute(spoofedPin, MEMBER)).toMatchObject({ personSubject: MEMBER });
      expect(yield* people.attribute(spoofedPin, null)).not.toHaveProperty("personSubject");
      // Inherited sharing comes only from the server's launch paths, never from a client.
      const created = yield* people.attribute(
        {
          type: "thread.create",
          createdBy: "user",
          creationSource: "web",
          commandId: CommandId.make("people-create"),
          threadId,
          projectId: null,
          workspaceRoot: null,
          title: "Forged",
          modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          sharedWith: [OWNER],
        },
        MEMBER,
      );
      expect(created).toMatchObject({ personSubject: MEMBER });
      expect(created).not.toHaveProperty("sharedWith");

      const share = (subject: string) =>
        people.attribute(
          { type: "thread.share", commandId: CommandId.make("people-share"), threadId, subject },
          null,
        );
      expect((yield* Effect.flip(share("outsider-subject"))).message).toContain("admits");
      expect((yield* Effect.flip(share(MEMBER))).message).toContain("owns");
      expect(yield* share(OWNER)).toMatchObject({ type: "thread.share", subject: OWNER });

      // Creating a fork must never hide a missing source or accept a deleted target.
      expect(yield* people.sees(MEMBER, [threadId])).toBe(true);
      expect(yield* people.sees(OTHER, [threadId])).toBe(false);
      expect(yield* people.sees(MEMBER, [ownerThreadId])).toBe(false);
      expect(yield* people.sees(MEMBER, [missingThreadId])).toBe(false);
      expect(yield* people.sees(MEMBER, [missingThreadId], missingThreadId)).toBe(true);
      expect(yield* people.sees(MEMBER, [missingThreadId, threadId], threadId)).toBe(false);
      expect(yield* people.sees(MEMBER, [deletedThreadId])).toBe(false);
      expect(yield* people.sees(MEMBER, [deletedThreadId], deletedThreadId)).toBe(false);
      expect(
        yield* people.checkAccess(OTHER, [
          ownerThreadId,
          threadId,
          missingThreadId,
          deletedThreadId,
        ]),
      ).toEqual({
        sees: false,
        owns: false,
        visibleThreadIds: [ownerThreadId],
      });
      expect(yield* people.checkAccess(OTHER, [ownerThreadId], [ownerThreadId])).toMatchObject({
        sees: true,
        owns: false,
      });
      expect(yield* people.owns(MEMBER, [deletedThreadId])).toBe(false);
      expect(yield* people.owns(MEMBER, [missingThreadId])).toBe(false);
      expect(yield* people.sees(null, [threadId, missingThreadId, deletedThreadId])).toBe(true);
      expect(ThreadPeople.namedThreadIds({ command: { parentThreadId: threadId }, n: 1 })).toEqual([
        threadId,
      ]);
      const answer = (person: string | null) =>
        people.attribute(
          {
            type: "runtime-request.respond",
            commandId: CommandId.make("people-answer"),
            threadId,
            requestId: RuntimeRequestId.make("people-request"),
            decision: "accept",
          },
          person,
        );
      expect(yield* answer(MEMBER)).toMatchObject({ personSubject: MEMBER });
      expect((yield* Effect.flip(answer(null))).message).toContain("owner");
      expect((yield* Effect.flip(answer(OTHER))).message).toContain("owner");

      // Custom sessionSubjectPrefix recognizes prior prefixed subjects cleanly.
      yield* writeAccounts({
        ownerSubjects: [OWNER, MEMBER],
        environmentOwnerSubject: OWNER,
        sessionSubjectPrefix: "custom-idp:",
      });
      const customPeople = yield* ThreadPeople.make({});
      expect(yield* customPeople.personForSession(account(OWNER, "custom-idp:"))).toBeNull();
      expect(yield* customPeople.personForSession(account(MEMBER, "custom-idp:"))).toBe(MEMBER);
      // A mismatched prefix must never resolve to environment owner.
      expect(yield* customPeople.personForSession(account(OWNER, "other-idp:"))).toBe(
        `other-idp:${OWNER}`,
      );

      // Several admitted people with no named owner is invalid: OIDC disables, and existing sessions
      // fail closed as non-owner instead of escalating to null.
      yield* writeAccounts({ ownerSubjects: [OWNER, MEMBER] });
      expect(yield* OidcAuth.loadPeople({})).toBeNull();
      const brokenPeople = yield* ThreadPeople.make({});
      const brokenMember = yield* brokenPeople.personForSession(account(MEMBER));
      expect(brokenMember).not.toBeNull();
      expect(yield* brokenPeople.sees(brokenMember, [threadId])).toBe(false);
      expect(yield* brokenPeople.personForSession(account(OWNER, "custom-idp:"))).not.toBeNull();
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          accessStore,
          ServerConfig.layerTest(process.cwd(), { prefix: "seszat-thread-people-" }),
        ).pipe(Layer.provideMerge(NodeServices.layer)),
      ),
    ),
);

// Catches: direct HTTP thread routes leaking unauthorized, missing, or deleted threads across people.
it.effect(
  "denies direct HTTP thread reads identically for unauthorized, missing, and deleted threads",
  () =>
    Effect.gen(function* () {
      yield* writeAccounts({
        ownerSubjects: [OWNER, MEMBER],
        environmentOwnerSubject: OWNER,
      });
      const people = yield* ThreadPeople.make({});

      class OrchestrationTestApi extends HttpApi.make("environment").add(
        EnvironmentHttpApi.groups.orchestration,
      ) {}
      const routes = HttpApiBuilder.layer(OrchestrationTestApi).pipe(
        Layer.provide(OrchestrationHttp.layer),
        Layer.provide(
          Layer.succeed(EnvironmentAuthenticatedAuth, (effect) =>
            effect.pipe(
              Effect.provideService(EnvironmentAuthenticatedPrincipal, {
                sessionId: AuthSessionId.make("member-session"),
                subject: `oidc:${MEMBER}`,
                method: "bearer-access-token",
                scopes: new Set<AuthEnvironmentScope>(["orchestration:read"]),
              }),
            ),
          ),
        ),
        Layer.provide(Layer.succeed(ThreadPeople.ThreadPeople, people)),
        Layer.provide(mockThreadManagement),
        Layer.provide(SqlitePersistence.layerMemory),
        Layer.provide(
          Layer.mock(ServerEnvironment.ServerEnvironmentIdentity)({
            getEnvironmentId: Effect.succeed(EnvironmentId.make("test-env")),
          }),
        ),
        Layer.provide(Layer.mock(OrchestrationEventStore.OrchestrationEventStore)({})),
        Layer.provide(Layer.mock(ProjectStore.ProjectStoreV2)({})),
        Layer.provide(Layer.mock(ProjectEnrichmentService.ProjectEnrichmentService)({})),
        Layer.provideMerge(
          HttpPlatform.layer.pipe(
            Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
            Layer.provideMerge(Etag.layerWeak),
          ),
        ),
      );
      const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const get = (pathname: string) =>
        Effect.promise(() =>
          handler(
            new Request(`http://localhost${pathname}`, {
              headers: { [ORCHESTRATION_PROTOCOL_HEADER]: ORCHESTRATION_PROTOCOL_VERSION_TEXT },
            }),
          ),
        );

      // Member can read their own thread's transcript.
      const ownResponse = yield* get(`/api/orchestration/threads/${threadId}/transcript`);
      expect(ownResponse.status).toBe(200);

      // Unauthorized, missing, and deleted threads all return 404 thread_not_found — even when an
      // invalid history cursor is passed, proving sees() rejects before downstream handlers run.
      for (const deniedId of [ownerThreadId, missingThreadId, deletedThreadId]) {
        for (const suffix of [
          "",
          "/transcript",
          "/bounded",
          "/history?cursor=not-a-valid-cursor",
        ]) {
          const response = yield* get(`/api/orchestration/threads/${deniedId}${suffix}`);
          expect({ deniedId, suffix, status: response.status }).toEqual({
            deniedId,
            suffix,
            status: 404,
          });
          const body = (yield* Effect.promise(() => response.json())) as {
            code?: string;
            reason?: string;
          };
          expect(body).toMatchObject({ code: "not_found", reason: "thread_not_found" });
        }
      }
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          accessStore,
          ServerConfig.layerTest(process.cwd(), { prefix: "seszat-thread-people-http-" }),
        ).pipe(Layer.provideMerge(NodeServices.layer)),
      ),
      Effect.scoped,
    ),
);
