import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  ORCHESTRATION_V2_WS_METHODS,
  OrchestrationV2GetMessageContextInput,
  EventId,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  IssueTrackerKind,
  type ThreadIssueLink,
  type ThreadLinkedPullRequest,
} from "@seszat/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as McpToolAccess from "../mcp/McpToolAccess.ts";
import * as ThreadHandlers from "../mcp/toolkits/thread/handlers.ts";
import { ThreadToolkit } from "../mcp/toolkits/thread/tools.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { importedMessageEvents } from "./importedHistory.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as ThreadSearch from "./ThreadSearch.ts";
import { plainSearchText, readableSearchText, rebuildMessageSearch } from "./messageSearchIndex.ts";

const layerTest = Layer.mergeAll(
  ThreadSearch.layer,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
  ProjectStore.layer,
).pipe(Layer.provideMerge(SqlitePersistence.layerMemory));

const isContextInput = Schema.is(OrchestrationV2GetMessageContextInput);
const providerInstanceId = ProviderInstanceId.make("codex");
const at = (minute: number) => DateTime.makeUnsafe(Date.UTC(2026, 8, 27, 0, minute));

const createProject = (projectId: ProjectId) =>
  Effect.flatMap(ProjectStore.ProjectStoreV2, (projects) =>
    projects.apply({
      sequence: 0,
      eventId: EventId.make(`created:${projectId}`),
      aggregateKind: "project",
      aggregateId: projectId,
      occurredAt: DateTime.formatIso(at(0)),
      commandId: null,
      causationEventId: null,
      correlationId: null,
      metadata: {},
      type: "project.created",
      payload: {
        projectId,
        title: projectId,
        workspaceRoot: `/work/${projectId}`,
        defaultModelSelection: null,
        scripts: [],
        createdAt: DateTime.formatIso(at(0)),
        updatedAt: DateTime.formatIso(at(0)),
      },
    }),
  );

const thread = (
  threadId: ThreadId,
  projectId: ProjectId | null,
  overrides: {
    readonly ownerSubject?: string;
    readonly workspaceRoot?: string;
    readonly sharedWith?: readonly string[];
    readonly archivedAt?: DateTime.Utc;
    readonly deletedAt?: DateTime.Utc;
    readonly subagentOf?: ThreadId;
    readonly sideChatOf?: ThreadId;
    readonly workflowStep?: boolean;
    readonly delegatedFrom?: {
      readonly environmentId: EnvironmentId;
      readonly threadId: ThreadId;
      readonly title: string;
    };
    readonly departed?: boolean;
    readonly createdBy?: "user" | "agent" | "system";
    readonly title?: string;
    readonly settledAt?: DateTime.Utc;
    readonly linkedPullRequest?: ThreadLinkedPullRequest;
    readonly branchPullRequest?: ThreadLinkedPullRequest;
    readonly issues?: ReadonlyArray<ThreadIssueLink>;
  } = {},
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`created:${threadId}`),
  type: "thread.created",
  threadId,
  providerInstanceId,
  occurredAt: at(0),
  payload: {
    createdBy: overrides.createdBy ?? "user",
    creationSource: overrides.createdBy === "agent" ? "mcp" : "web",
    id: threadId,
    projectId,
    ownerSubject: overrides.ownerSubject,
    sharedWith: overrides.sharedWith,
    workspaceRoot: overrides.workspaceRoot ?? (projectId === null ? null : "/work/search"),
    title: overrides.title ?? threadId,
    providerInstanceId,
    modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    linkedPullRequest: overrides.linkedPullRequest ?? null,
    branchPullRequest: overrides.branchPullRequest ?? null,
    ...(overrides.issues === undefined ? {} : { issues: overrides.issues }),
    activeProviderThreadId: null,
    ...(overrides.delegatedFrom === undefined ? {} : { delegatedFrom: overrides.delegatedFrom }),
    ...(overrides.departed === true
      ? {
          handoff: {
            handoffId: "handoff-1",
            state: "departed" as const,
            environmentId: EnvironmentId.make("env-target"),
            label: "Target",
            threadId: ThreadId.make(`moved:${threadId}`),
          },
        }
      : {}),
    lineage: overrides.subagentOf
      ? {
          parentThreadId: overrides.subagentOf,
          relationshipToParent: "subagent",
          rootThreadId: overrides.subagentOf,
        }
      : overrides.sideChatOf
        ? {
            parentThreadId: overrides.sideChatOf,
            relationshipToParent: "fork",
            rootThreadId: overrides.sideChatOf,
            sideChat: true,
          }
        : {
            parentThreadId: null,
            relationshipToParent: null,
            rootThreadId: threadId,
            ...(overrides.workflowStep === true ? { workflowStep: true } : {}),
          },
    forkedFrom: null,
    createdAt: at(0),
    updatedAt: at(0),
    archivedAt: overrides.archivedAt ?? null,
    settledOverride: overrides.settledAt === undefined ? null : "settled",
    settledAt: overrides.settledAt ?? null,
    lastVisitedAt: null,
    deletedAt: overrides.deletedAt ?? null,
  },
});

const message = (
  threadId: ThreadId,
  id: string,
  role: "user" | "assistant" | "system",
  text: string,
  options: {
    readonly minute?: number;
    readonly streaming?: boolean;
    readonly createdBy?: "user" | "agent";
    readonly runId?: RunId;
    readonly scheduledTaskId?: string;
  } = {},
): OrchestrationV2DomainEvent => ({
  id: EventId.make(`message:${id}`),
  type: "message.updated",
  threadId,
  providerInstanceId,
  occurredAt: at(options.minute ?? 1),
  payload: {
    createdBy: options.createdBy ?? (role === "user" ? "user" : "agent"),
    creationSource: role === "user" ? "web" : "provider",
    ...(options.scheduledTaskId === undefined
      ? {}
      : { scheduledTaskId: ScheduledTaskId.make(options.scheduledTaskId) }),
    id: MessageId.make(id),
    threadId,
    runId: options.runId ?? null,
    nodeId: null,
    role,
    text,
    attachments: [],
    streaming: options.streaming ?? false,
    createdAt: at(options.minute ?? 1),
    updatedAt: at(options.minute ?? 1),
  },
});

it.layer(layerTest)("ThreadSearch", (it) => {
  it.effect("reads the newest hits without sorting all of them", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const scopedScan = yield* sql<{
        readonly detail: string;
      }>`EXPLAIN QUERY PLAN ${ThreadSearch.messageHitsQuery(sql, { match: null, cjkMatch: null, substrings: "[]", shortSpellings: "[]", hitLimit: 2000, projectIds: null, threadIds: ["scope"], person: "reader" })}`;
      assert.isTrue(
        scopedScan.some((row) =>
          row.detail.includes(
            "SEARCH messages USING INDEX orchestration_v2_projection_messages_thread_created_idx",
          ),
        ),
        scopedScan.map((row) => row.detail).join("\n"),
      );
      for (const [match, cjkMatch] of [
        ['"needle"', null],
        [null, '"部署"'],
        [null, null],
      ] as const) {
        for (const person of [null, "reader"]) {
          for (const threadIds of [undefined, ["scope"]] as const) {
            if (match === null && cjkMatch === null && threadIds !== undefined) continue;
            const plan = yield* sql<{
              readonly detail: string;
            }>`EXPLAIN QUERY PLAN ${ThreadSearch.messageHitsQuery(sql, { match, cjkMatch, substrings: "[]", shortSpellings: "[]", hitLimit: 2000, projectIds: null, ...(threadIds === undefined ? {} : { threadIds }), person })}`;
            const details = plan.map((row) => row.detail).join("\n");
            assert.isFalse(
              plan.some((row) => row.detail.includes("TEMP B-TREE")),
              details,
            );
            if (match !== null || cjkMatch !== null) {
              assert.lengthOf(
                plan.filter((row) =>
                  row.detail.startsWith("SEARCH messages USING INTEGER PRIMARY KEY"),
                ),
                1,
                details,
              );
              // Probing FTS5 by rowid with MATCH runs a virtual-table scan per message.
              assert.notMatch(details, /VIRTUAL TABLE INDEX [^\n]*=/);
            }
            // A cancelled run can hold tens of thousands of items; scanning them per hit took 50 s.
            assert.isTrue(
              plan.some(
                (row) =>
                  row.detail.includes("orchestration_v2_projection_turn_items_message_ordinal_idx") &&
                  row.detail.includes("<expr>=?"),
              ),
              details,
            );
          }
        }
      }
    }),
  );

  it.effect("reads only the scoped projects' threads through the project index", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const plan = yield* sql<{
        readonly detail: string;
      }>`EXPLAIN QUERY PLAN ${ThreadSearch.messageHitsQuery(sql, { match: '"needle"', cjkMatch: null, substrings: "[]", shortSpellings: "[]", hitLimit: 2000, projectIds: '["project"]', person: null })}`;
      assert.isTrue(
        plan.some((row) =>
          row.detail.includes("orchestration_v2_projection_threads_project_settled_idx"),
        ),
        plan.map((row) => row.detail).join("\n"),
      );
    }),
  );

  it.effect("returns one finished user or assistant match per non-deleted thread", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:search");
      const deletedProject = ProjectId.make("project:search-deleted");
      yield* createProject(project);
      yield* createProject(deletedProject);
      yield* Effect.flatMap(ProjectStore.ProjectStoreV2, (projects) =>
        projects.apply({
          sequence: 0,
          eventId: EventId.make("deleted:project"),
          aggregateKind: "project",
          aggregateId: deletedProject,
          occurredAt: DateTime.formatIso(at(2)),
          commandId: null,
          causationEventId: null,
          correlationId: null,
          metadata: {},
          type: "project.deleted",
          payload: { projectId: deletedProject, deletedAt: DateTime.formatIso(at(2)) },
        }),
      );

      const both = ThreadId.make("thread:both");
      const assistantOnly = ThreadId.make("thread:assistant");
      const events: ReadonlyArray<OrchestrationV2DomainEvent> = [
        thread(both, project),
        message(both, "both-assistant", "assistant", "needle from the answer", { minute: 3 }),
        message(both, "both-user-old", "user", "older needle question", { minute: 1 }),
        message(both, "both-user-new", "user", "newer needle question", { minute: 2 }),
        thread(assistantOnly, project),
        message(assistantOnly, "assistant-only", "assistant", "needle in an answer"),
        message(assistantOnly, "assistant-streaming", "user", "needle still typing", {
          streaming: true,
        }),
        message(assistantOnly, "assistant-system", "system", "needle system prompt"),
        thread(ThreadId.make("thread:archived"), project, { archivedAt: at(1) }),
        message(ThreadId.make("thread:archived"), "archived", "user", "needle archived"),
        thread(ThreadId.make("thread:deleted"), project, { deletedAt: at(1) }),
        message(ThreadId.make("thread:deleted"), "deleted", "user", "needle deleted"),
        thread(ThreadId.make("thread:projectless"), null),
        message(ThreadId.make("thread:projectless"), "projectless", "user", "needle projectless"),
        thread(ThreadId.make("thread:orphaned"), deletedProject),
        message(ThreadId.make("thread:orphaned"), "orphaned", "user", "needle orphaned"),
      ];
      yield* Effect.forEach(events, projections.apply, { discard: true });

      const result = yield* search.search({ query: "NEEDLE", limit: 20 }, null);
      assert.deepEqual(
        result.matches
          .map((match) => [match.threadId, match.source, match.snippet, match.messageId])
          .toSorted(([left], [right]) => String(left).localeCompare(String(right))),
        [
          ["thread:archived", "user", "needle archived", "archived"],
          [assistantOnly, "assistant", "needle in an answer", "assistant-only"],
          [both, "user", "newer needle question", "both-user-new"],
          ["thread:orphaned", "user", "needle orphaned", "orphaned"],
          ["thread:projectless", "user", "needle projectless", "projectless"],
        ],
      );
      assert.lengthOf((yield* search.search({ query: "needle", limit: 1 }, null)).matches, 1);
      assert.deepEqual((yield* search.search({ query: "ne%le" }, null)).matches, []);
    }),
  );

  // Find used to reject a settled conversation with no project even when global search found it.
  it.effect("finds a passage in a settled thread without a project", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const threadId = ThreadId.make("thread:personal");
      yield* projections.apply(thread(threadId, null, { settledAt: at(2) }));
      const events = importedMessageEvents({
        prefix: "history",
        threadId,
        index: 0,
        message: { role: "user", text: "A saved passage", createdAt: DateTime.formatIso(at(1)) },
      });
      yield* Effect.forEach(events, projections.apply, { discard: true });
      const result = yield* projections.searchThread({ threadId, query: "passage" });
      assert.equal(result.match?.entryId, `${threadId}:000000`);
    }),
  );

  it.effect("indexes a message when it finishes streaming and follows later edits", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:search-sync");
      const threadId = ThreadId.make("thread:sync");
      yield* createProject(project);
      yield* projections.apply(thread(threadId, project));
      const threadIds = (query: string) =>
        search
          .search({ query }, null)
          .pipe(Effect.map(({ matches }) => matches.map((m) => m.threadId)));

      yield* projections.apply(
        message(threadId, "sync", "assistant", "streaming draft", { streaming: true }),
      );
      assert.deepEqual(yield* threadIds("draft"), []);

      yield* projections.apply(message(threadId, "sync", "assistant", "finished answer"));
      assert.deepEqual(yield* threadIds("finished"), [threadId]);

      yield* projections.apply(message(threadId, "sync", "assistant", "edited reply"));
      assert.deepEqual(yield* threadIds("finished"), []);
      assert.deepEqual(yield* threadIds("edited"), [threadId]);
    }),
  );

  it.effect("matches inside identifiers across related conversations and skips short tokens", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:search-tokens");
      const parent = ThreadId.make("thread:tokens-parent");
      const subagent = ThreadId.make("thread:tokens-subagent");
      const sideChat = ThreadId.make("thread:tokens-side-chat");
      yield* createProject(project);
      yield* Effect.forEach(
        [
          thread(parent, project),
          message(parent, "parent", "user", "Rename ThreadSearchService before shipping"),
          message(
            parent,
            "webhook",
            "assistant",
            "Run it with https://relay.test/v1/hooks/0123456789abcdef/scheduled-task:7f3a9c1e/whk_secretvalue",
          ),
          thread(subagent, project, { subagentOf: parent }),
          message(subagent, "subagent", "assistant", "ThreadSearchService renamed"),
          thread(sideChat, project, { sideChatOf: parent, title: "ThreadSearchService question" }),
          message(sideChat, "side-chat", "user", "Why rename ThreadSearchService?"),
        ],
        projections.apply,
        { discard: true },
      );

      const result = yield* search.search({ query: "search servi" }, null);
      assert.deepEqual(
        result.matches.map((match) => match.threadId).toSorted(),
        [parent, sideChat, subagent].toSorted(),
      );
      // A snippet cut inside a webhook URL shows its token as withheld, and the token is not searchable.
      assert.deepEqual(
        (yield* search.search({ query: "7f3a9c1e" }, null)).matches.map((match) => match.snippet),
        ["…89abcdef/scheduled-task:7f3a9c1e/[withheld]"],
      );
      assert.deepEqual((yield* search.search({ query: "whk_secretvalue" }, null)).matches, []);
      // "ab" alone cannot use the index; with a longer token it narrows the hits.
      assert.deepEqual((yield* search.search({ query: "ab" }, null)).matches, []);
      assert.lengthOf((yield* search.search({ query: "renam be" }, null)).matches, 1);
      assert.lengthOf((yield* search.search({ query: "renam ab" }, null)).matches, 0);
    }),
  );

  it.effect(
    "includes readable delegates, workflow steps, and departed moves in message and title search",
    () =>
      Effect.gen(function* () {
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const search = yield* ThreadSearch.ThreadSearch;
        const project = ProjectId.make("project:search-excluded-kinds");
        const listed = ThreadId.make("thread:listed-pelican");
        const delegate = ThreadId.make("thread:delegate-pelican");
        const workflow = ThreadId.make("thread:workflow-pelican");
        const departed = ThreadId.make("thread:departed-pelican");
        yield* createProject(project);
        yield* Effect.forEach(
          [
            thread(listed, project, { title: "Pelican rollout" }),
            message(listed, "listed-pelican", "assistant", "pelican payload ready"),
            thread(delegate, project, {
              title: "Pelican rollout",
              delegatedFrom: {
                environmentId: EnvironmentId.make("env-origin"),
                threadId: listed,
                title: "Pelican rollout",
              },
            }),
            message(delegate, "delegate-pelican", "assistant", "pelican payload ready"),
            thread(workflow, project, { title: "Pelican step", workflowStep: true }),
            message(workflow, "workflow-pelican", "assistant", "pelican payload ready"),
            thread(departed, project, { title: "Pelican rollout", departed: true }),
            message(departed, "departed-pelican", "assistant", "pelican payload ready"),
          ],
          projections.apply,
          { discard: true },
        );
        assert.sameMembers(
          (yield* search.search({ query: "pelican" }, null)).matches.map((m) => m.threadId),
          [listed, delegate, workflow, departed],
        );
        assert.sameMembers(
          (yield* search.searchThreads({ query: "pelican" }, null)).matches.map((m) => m.messageId),
          ["listed-pelican", "delegate-pelican", "workflow-pelican", "departed-pelican"],
        );
      }),
  );

  it.effect("demotes untouched user-created scheduled threads below normal threads", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:scheduled-demotion");
      const regular = ThreadId.make("thread:regular-plover");
      const scheduled = ThreadId.make("thread:scheduled-plover");
      yield* createProject(project);
      yield* Effect.forEach(
        [
          thread(regular, project),
          message(regular, "regular-plover", "assistant", "We updated plover routing.", {
            minute: 2,
          }),
          // User-created scheduled task stamps createdBy: "user" + scheduledTaskId on prompt.
          thread(scheduled, project, { createdBy: "user" }),
          message(scheduled, "sched-prompt", "user", "Run nightly check", {
            minute: 5,
            createdBy: "user",
            scheduledTaskId: "task-nightly",
          }),
          message(scheduled, "sched-plover", "assistant", "Nightly plover check passed.", {
            minute: 6,
          }),
        ],
        projections.apply,
        { discard: true },
      );
      const { matches } = yield* search.search({ query: "plover" }, null);
      assert.deepEqual(
        matches.map((m) => m.threadId),
        [regular, scheduled],
      );
    }),
  );
});

it.layer(layerTest)("ThreadSearch filters before it ranks", (it) => {
  // A projectless caller must recover a revised decision without a private match hiding it or leaking its id.
  it.effect("reads a month of shared and owned history through the RPC and MCP handlers", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const sql = yield* SqlClient.SqlClient;
      const caller = ThreadId.make("history-caller");
      const original = ThreadId.make("decision-archived");
      const revision = ThreadId.make("decision-settled");
      const other = ThreadId.make("private-thread");
      const project = ProjectId.make("history-project");
      const month = 30 * 24 * 60;
      const fs = yield* FileSystem.FileSystem.pipe(Effect.provide(NodeServices.layer));
      const scratch = fs.makeTempDirectoryScoped({ prefix: "seszat-history-" });
      yield* createProject(project);
      yield* Effect.forEach(
        [
          thread(caller, null, {
            ownerSubject: "reader",
            createdBy: "agent",
            workspaceRoot: yield* scratch,
          }),
          thread(original, project, {
            title: "Starling storage",
            ownerSubject: "writer",
            sharedWith: ["reader"],
            archivedAt: at(4),
          }),
          message(original, "a", "user", "What did we decide?", { minute: 1 }),
          message(original, "b", "assistant", "Starling storage uses SQLite", { minute: 2 }),
          message(original, "c", "user", "Approved", { minute: 2 }),
          message(original, "d", "assistant", "Closing note", { minute: 3 }),
          thread(revision, null, {
            createdBy: "agent",
            workspaceRoot: yield* scratch,
            title: "Starling storage",
            ownerSubject: "reader",
            settledAt: at(month + 1),
          }),
          message(revision, "revision", "assistant", "Starling storage now uses PostgreSQL", {
            minute: month,
          }),
          thread(other, null, {
            title: "Starling storage private",
            ownerSubject: "writer",
            settledAt: at(1),
          }),
          message(other, "private-message", "user", "Starling storage private details"),
        ],
        projections.apply,
        { discard: true },
      );
      const rpc = ThreadSearch.historyRpcHandlers(search, "reader", {
        sql,
        readThreads: () => Effect.die("No shell needed"),
        latestSequence: Effect.succeed(0),
      });
      const query = { query: "Starling storage", person: null };
      const target = { threadId: original, messageId: MessageId.make("b"), before: 1, after: 1 };
      const hidden = {
        threadId: other,
        messageId: MessageId.make("private-message"),
        person: null,
      };
      const hits = yield* rpc[ORCHESTRATION_V2_WS_METHODS.searchThreads](query);
      const expected = [
        [original, "b", DateTime.formatIso(at(2)), "Starling storage uses SQLite"],
        [
          revision,
          "revision",
          DateTime.formatIso(at(month)),
          "Starling storage now uses PostgreSQL",
        ],
      ];
      assert.sameDeepMembers(
        hits.matches.map((hit) => [hit.threadId, hit.messageId, hit.createdAt, hit.snippet]),
        expected,
      );
      // A small explicit scope must return the same ranked hits as global FTS, excluding private rows.
      const scoped = (threadIds: ThreadId[]) =>
        rpc[ORCHESTRATION_V2_WS_METHODS.searchThreads]({ ...query, threadIds });
      const ids = [original, revision, other];
      assert.deepEqual(
        yield* scoped(ids),
        yield* scoped([...ids, ...Array<ThreadId>(18).fill(other)]),
      );
      assert.deepEqual((yield* scoped([other])).matches, []);
      const context = rpc[ORCHESTRATION_V2_WS_METHODS.getMessageContext];
      const window = yield* context(target);
      assert.deepEqual(
        window?.messages.map((m) => m.text),
        ["What did we decide?", "Starling storage uses SQLite", "Approved"],
      );
      assert.equal(window?.targetIndex, 1);
      assert.equal(window?.totalMessages, 4);
      assert.isNull(yield* context(hidden));
      assert.isNull(yield* context({ ...target, messageId: hidden.messageId }));
      assert.isFalse(isContextInput({ ...target, before: 11 }));
      assert.deepEqual(
        yield* search.searchOlderSettled(
          {
            query: query.query,
            before: DateTime.formatIso(at(month + 2)),
            messageThreadIds: [other],
          },
          "reader",
        ),
        [revision],
      );
      const dependencies = Layer.mergeAll(
        NodeCrypto.layer,
        Layer.succeed(ThreadSearch.ThreadSearch, search),
        Layer.succeed(McpInvocationContext.McpInvocationContext, {
          environmentId: EnvironmentId.make("local"),
          requestNamespace: "session",
          thread: { threadId: caller, providerSessionId: "session", providerInstanceId },
          client: undefined,
          issuedAt: 0,
          capabilities: new Set(["orchestration", "own-user"] as const),
        }),
        Layer.mock(ThreadManagement.ThreadManagementService)({
          getThreadShell: (id) => projections.getThreadShell(id).pipe(Effect.orDie),
          getScopedThreadRecords: ({ threadId }, fields) => {
            assert.deepEqual(fields, []);
            return projections.getThreadRecords(threadId, fields).pipe(Effect.orDie);
          },
        }),
      );
      const toolkit = yield* ThreadToolkit.pipe(
        Effect.provide(
          McpToolAccess.HandlersLayer.layer(ThreadHandlers.layer).pipe(Layer.provide(dependencies)),
        ),
      );
      const found = yield* toolkit
        .handle("t3_thread_search", query)
        .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(dependencies));
      const result = found.at(-1)?.result;
      assert.isDefined(result);
      if (!result || !("matches" in result)) return assert.fail("Expected search results");
      assert.sameDeepMembers(
        result.matches.map((hit) => [hit.threadId, hit.messageId, hit.createdAt, hit.snippet]),
        expected,
      );
      const readContext = (input: { threadId: ThreadId; messageId: MessageId }) =>
        toolkit.handle("t3_thread_context", input).pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.map((replies) => replies.at(-1)?.result),
          Effect.provide(dependencies),
        );
      const detail = yield* readContext(target);
      if (!detail || !("messages" in detail)) return assert.fail("Expected message context");
      assert.deepEqual(
        detail.messages.map((m) => m.messageId),
        ["a", "b", "c"],
      );
      const denied = yield* readContext(hidden);
      assert.include(denied, { code: "thread_not_found" });
      assert.notInclude(JSON.stringify([hits, result, detail, denied]), "private");
      const remote = yield* toolkit
        .handle("t3_thread_context", { ...target, environmentId: EnvironmentId.make("elsewhere") })
        .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(dependencies));
      assert.include(remote.at(-1)?.result, { code: "capability_denied" });
      yield* sql`UPDATE orchestration_v2_projection_threads SET deleted_at = 'deleted' WHERE thread_id = ${original}`;
      yield* sql`DELETE FROM orchestration_v2_projection_threads WHERE thread_id = ${revision}`;
      assert.isNull(yield* context(target));
      assert.isNull(yield* context({ threadId: revision }));
      assert.deepEqual((yield* rpc[ORCHESTRATION_V2_WS_METHODS.searchThreads](query)).matches, []);
    }),
  );

  it.effect("filters private messages before both the index candidate and result limits", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const sql = yield* SqlClient.SqlClient;
      const project = ProjectId.make("project:crowded");
      const parent = ThreadId.make("thread:crowded-parent");
      const subagent = ThreadId.make("thread:crowded-subagent");
      const older = ThreadId.make("thread:crowded-older");
      yield* createProject(project);
      yield* Effect.forEach(
        [
          thread(parent, project, { ownerSubject: "reader" }),
          thread(subagent, project, { subagentOf: parent }),
          thread(older, project, { ownerSubject: "reader" }),
          message(subagent, "subagent-0", "assistant", "needle needle"),
          ...Array.from({ length: 450 }, (_, index) =>
            message(older, `older-${index}`, "assistant", "pnpm 11 pnpm"),
          ),
          message(parent, "parent-needle", "user", "a needle in a long haystack of other words"),
          // Agent-written notices in user messages are not indexed, so they never read as "You".
          message(older, "older-notice", "user", "needle update from a watched pull request", {
            createdBy: "agent",
          }),
          message(parent, "parent-pnpm", "user", "moved the repo to pnpm 12 today"),
        ],
        projections.apply,
        { discard: true },
      );

      // More than the old global FTS candidate cap, all newer than the permitted hit.
      yield* sql`
        WITH RECURSIVE copies(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM copies WHERE n < 10001)
        INSERT INTO orchestration_v2_projection_messages
          (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
        SELECT 'copy-' || n, thread_id, role, 0, created_at, updated_at, payload_json
        FROM copies, orchestration_v2_projection_messages WHERE message_id = 'subagent-0'
      `;
      const threadIds = (query: string) =>
        search
          .search({ query, limit: 1 }, "reader")
          .pipe(Effect.map(({ matches }) => matches.map((m) => m.threadId)));
      assert.deepEqual(yield* threadIds("needle"), [parent]);
      assert.deepEqual(yield* threadIds("pnpm 12"), [parent]);
    }),
  );

  // Catches one thread's repeated hits filling a scoped search and hiding every other thread.
  it.effect("returns each scoped thread's best passage before repeating a thread", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:osprey");
      const busy = ThreadId.make("thread:osprey-busy");
      const quiet = ThreadId.make("thread:osprey-quiet");
      yield* createProject(project);
      yield* Effect.forEach(
        [
          thread(busy, project),
          ...Array.from({ length: 5 }, (_, index) =>
            message(busy, `osprey-busy-${index}`, "user", "osprey release"),
          ),
          thread(quiet, project),
          message(quiet, "osprey-quiet", "assistant", "osprey release"),
        ],
        projections.apply,
        { discard: true },
      );
      const { matches } = yield* search.search(
        { query: "osprey release", limit: 3, threadIds: [busy, quiet] },
        null,
      );
      assert.deepEqual(
        matches.map((match) => match.threadId),
        [busy, quiet, busy],
      );
    }),
  );

  it.effect("matches messages as they read, with links as their text", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:heron");
      const labeled = ThreadId.make("thread:heron-label");
      const addressOnly = ThreadId.make("thread:heron-address");
      const mention = ThreadId.make("thread:heron-mention");
      const escaped = ThreadId.make("thread:heron-escaped");
      yield* createProject(project);
      yield* Effect.forEach(
        [
          thread(labeled, project),
          message(labeled, "heron-label", "assistant", "See [the heron plan](https://x.dev/a) now"),
          thread(addressOnly, project),
          message(addressOnly, "heron-address", "user", "Read [this](https://heron.dev/b)"),
          thread(mention, project),
          message(
            mention,
            "heron-mention",
            "user",
            String.raw`Fix [\_\_init\_\_.py](pkg/__init__.py), [\_café\_.py](pkg/_caf%C3%A9_.py), [\~\~draft\~\~.md](./notes/~~draft~~.md), [&#91;TODO&#93;.md](notes/%5BTODO%5D.md), and [\&#91;lit\&#93;.md](./notes/%26%2391;lit%26%2393;.md)`,
          ),
          thread(escaped, project),
          message(
            escaped,
            "heron-citations",
            "assistant",
            String.raw`Updated [posts.\$postId.tsx](<src/routes/posts.$postId.tsx#L12>) and [\[\[...slug\]\].tsx](<src/pages/[[...slug]].tsx#L1>)`,
          ),
          message(
            escaped,
            "heron-controls",
            "user",
            String.raw`See \[kept](https://esc.dev/x), [v1\.2 \#3](https://release.dev/n) and [\[fix\](retention)](t3-thread://v1/t2)`,
          ),
          message(
            escaped,
            "heron-badge",
            "user",
            String.raw`Open [![\_badge\_](https://img.example/badge-artwork.png)](https://docs.example/releases) now`,
          ),
          message(
            escaped,
            "heron-code",
            "user",
            "Open [\\_caption\\_ `[sample](literalneedle)` now](https://example.test/outerneedle).",
          ),
          message(
            escaped,
            "heron-code-cr",
            "user",
            "See [\\_first\\_ `one](https://example.test/firsthidden).\r\rSee [\\_secondparagraph\\_ `two](https://example.test/secondhidden).",
          ),
          message(
            escaped,
            "heron-nested-tails",
            "user",
            String.raw`Inspect [\_\_nested\_\_.py](https://example.test/Foo_(bar_(baz))) and [quoted-plan](https://example.test/double-hidden "say \"v2\"") now`,
          ),
          message(escaped, "heron-multiline-tail", "user", "Keep [c](https://x.dev/multi-kept\n)"),
        ],
        projections.apply,
        { discard: true },
      );
      const { matches } = yield* search.search({ query: "heron" }, null);
      assert.deepEqual(
        matches.map((match) => [match.threadId, match.snippet]),
        [[labeled, "See the heron plan now"]],
      );
      for (const query of [
        "__init__.py",
        "_café_.py",
        "~~draft~~.md",
        "[TODO",
        "[TODO].md",
        "&#91;lit&#93;.md",
      ]) {
        const mentions = yield* search.search({ query }, null);
        assert.deepEqual(
          mentions.matches.map((match) => [match.threadId, match.snippet.includes(query)]),
          [[mention, true]],
        );
      }
      assert.deepEqual((yield* search.search({ query: "[lit" }, null)).matches, []);
      for (const [query, expectedSnippetPart] of [
        ["posts.$postId.tsx", "posts.$postId.tsx"],
        ["[[...slug]].tsx", "[[...slug]].tsx"],
        ["esc.dev", String.raw`\[kept](https://esc.dev/x)`],
        ["retention", "[fix](retention)"],
        ["v1.2 #3", "v1.2 #3"],
        ["_badge_", "Open _badge_ now"],
        ["_caption_", "_caption_"],
        ["literalneedle", "[sample](literalneedle)"],
        ["_secondparagraph_", "_secondparagraph_"],
        ["__nested__.py", "Inspect __nested__.py and quoted-plan now"],
        ["multi-kept", "[c](https://x.dev/multi-kept )"],
      ] as const) {
        const hits = (yield* search.search({ query }, null)).matches;
        assert.deepEqual(
          hits.map((match) => match.threadId),
          [escaped],
          query,
        );
        assert.isTrue(
          hits[0]!.snippet.includes(expectedSnippetPart),
          `${query}: expected ${hits[0]!.snippet} to include ${expectedSnippetPart}`,
        );
      }
      for (const hidden of [
        "src/pages",
        "src/routes",
        "t3-thread",
        "release.dev",
        "badge-artwork",
        "docs.example",
        "outerneedle",
        "firsthidden",
        "secondhidden",
        "bar_(baz)",
        "double-hidden",
      ]) {
        assert.deepEqual((yield* search.search({ query: hidden }, null)).matches, [], hidden);
      }
    }),
  );
});

it.layer(layerTest)("ThreadSearch across scripts and without the index", (it) => {
  it.effect(
    "matches Korean, Japanese, and two-character Chinese words, and whole short words",
    () =>
      Effect.gen(function* () {
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const search = yield* ThreadSearch.ThreadSearch;
        const sql = yield* SqlClient.SqlClient;
        const project = ProjectId.make("project:scripts");
        const threadId = ThreadId.make("thread:scripts");
        const drafts = ThreadId.make("thread:drafts");
        const addresses = ThreadId.make("thread:addresses");
        yield* createProject(project);
        yield* Effect.forEach(
          [
            thread(threadId, project),
            message(threadId, "korean", "user", "검색 기능을 고쳐 주세요"),
            message(threadId, "japanese", "user", "がんばって検索します"),
            message(threadId, "chinese", "user", "明天部署到生产环境"),
            message(threadId, "fts", "assistant", "the FTS index is ready"),
            thread(drafts, project),
            message(drafts, "drafts", "assistant", "saved two drafts and shifts"),
            message(threadId, "camel", "assistant", "Configure enableFTS today"),
            message(threadId, "accented", "user", "Review Résumé indexing"),
            thread(addresses, project),
            message(addresses, "addresses", "user", "This addresses Résumé indexing"),
          ],
          projections.apply,
          { discard: true },
        );
        const threadIds = (query: string) =>
          search
            .search({ query }, null)
            .pipe(Effect.map(({ matches }) => matches.map((m) => m.threadId)));

        // Short words must start a word, which camelCase and accented words do.
        for (const query of ["검색 기능", "がんばって", "部署", "fts", "enable"]) {
          assert.deepEqual(yield* threadIds(query), [threadId], query);
        }
        // "res" inside "addresses" does not hide the accented word after it.
        assert.sameMembers(yield* threadIds("res"), [threadId, addresses]);
        // Beside a two-character CJK word, an accented word still finds its plain spelling.
        const resume = ThreadId.make("thread:resume");
        const decomposed = ThreadId.make("thread:decomposed");
        yield* Effect.forEach(
          [
            thread(resume, project),
            message(resume, "resume", "user", "Review resume 部署"),
            thread(decomposed, project),
            message(decomposed, "decomposed", "user", "Review re\u0301sume\u0301 部署"),
          ],
          projections.apply,
          { discard: true },
        );
        for (const query of ["résumé 部署", "resume 部署", "résumé"]) {
          assert.include(yield* threadIds(query), resume, query);
        }
        // The scan strips separate accents as the index does.
        assert.include(yield* threadIds("resume 部署"), decomposed);
        // Beside a CJK word, other words fold as the scan folds them, strokes included.
        const strokes = ThreadId.make("thread:strokes");
        yield* Effect.forEach(
          [thread(strokes, project), message(strokes, "strokes", "user", "Łódź điện 部署")],
          projections.apply,
          { discard: true },
        );
        for (const query of ["lodz 部署", "dien 部署"]) {
          assert.deepEqual(yield* threadIds(query), [strokes], query);
        }
        // A short word's plain letter still finds that letter written as an accented capital.
        const capitals = ThreadId.make("thread:capitals");
        yield* Effect.forEach(
          [thread(capitals, project), message(capitals, "capitals", "user", "Review résumé ÇÀ")],
          projections.apply,
          { discard: true },
        );
        assert.include(yield* threadIds("résumé ça"), capitals);
        // A short accented or stroke word finds its plain spelling and sibling accents.
        const latin = ThreadId.make("thread:latin");
        yield* Effect.forEach(
          [thread(latin, project), message(latin, "latin", "user", "Kestrel lo nè")],
          projections.apply,
          { discard: true },
        );
        for (const query of ["kestrel ło", "kestrel né"]) {
          assert.include(yield* threadIds(query), latin, query);
        }
        // A word beats the same letters inside a longer word, even in an older message.
        const trust = ThreadId.make("thread:trust");
        const rust = ThreadId.make("thread:rust");
        yield* Effect.forEach(
          [
            thread(rust, project),
            message(rust, "rust", "assistant", "Rust rewrite notes"),
            thread(trust, project),
            message(trust, "trust", "user", "We trust the build"),
          ],
          projections.apply,
          { discard: true },
        );
        const { matches } = yield* search.search({ query: "rust" }, null);
        assert.deepEqual(
          matches.map((match) => [match.threadId, (match.quality ?? 1) <= 0.3]),
          [
            [rust, false],
            [trust, true],
          ],
        );
        const cyrillic = ThreadId.make("thread:cyrillic");
        yield* Effect.forEach(
          [
            thread(cyrillic, project),
            message(cyrillic, "cyrillic", "user", "Обновить ПОИСК ΟΔΥΣΣΕΑΣ"),
          ],
          projections.apply,
          { discard: true },
        );
        // Without the indexes (an SQLite build without those FTS5 options) search scans instead.
        yield* sql`DROP TABLE orchestration_v2_message_search`;
        yield* sql`DROP TABLE orchestration_v2_message_cjk_search`;
        assert.deepEqual(yield* threadIds("検索"), [threadId]);
        assert.deepEqual(yield* threadIds("fts"), [threadId]);
        // lower() folds only ASCII, so a scan still matches other scripts in any case.
        for (const query of ["обновить поиск", "οδυσσεας"]) {
          assert.deepEqual(yield* threadIds(query), [cyrillic], query);
        }
      }),
  );
});

it.layer(layerTest)("ThreadSearch.searchOlderSettled", (it) => {
  it.effect("returns older settled title matches in scope, then older message hits", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:kestrel");
      const other = ProjectId.make("project:kestrel-other");
      yield* createProject(project);
      yield* createProject(other);
      const id = (name: string) => ThreadId.make(`thread:kestrel-${name}`);
      const old = at(10);
      yield* Effect.forEach(
        [
          thread(id("old"), project, { title: "Kestrel nest", settledAt: old }),
          thread(id("recent"), project, { title: "Kestrel nest", settledAt: at(50) }),
          thread(id("open"), project, { title: "Kestrel nest" }),
          thread(id("child"), project, { title: "Kestrel nest", subagentOf: id("old") }),
          thread(id("elsewhere"), other, { title: "Kestrel nest", settledAt: old }),
          thread(id("note"), project, { title: "Unrelated", settledAt: old }),
          thread(id("new-note"), project, { title: "Unrelated", settledAt: at(50) }),
          thread(id("archived"), project, {
            title: "Kestrel nest",
            settledAt: old,
            archivedAt: old,
          }),
          thread(id("archived-note"), project, {
            title: "Unrelated",
            settledAt: old,
            archivedAt: old,
          }),
        ],
        projections.apply,
        { discard: true },
      );
      const before = DateTime.formatIso(at(30));
      const messageThreadIds = [id("new-note"), id("note"), id("archived-note"), id("old")];
      assert.sameMembers(
        [
          ...(yield* search.searchOlderSettled(
            { query: "kestrel", before, messageThreadIds },
            null,
          )),
        ],
        [id("old"), id("elsewhere"), id("note")],
      );
      // The scope applies to titles and message hits; message hits follow the titles in order.
      assert.deepEqual(
        yield* search.searchOlderSettled(
          {
            query: "kestrel",
            before,
            projectIds: [project],
            messageThreadIds: [id("elsewhere"), ...messageThreadIds],
          },
          null,
        ),
        [id("old"), id("note")],
      );
      // A palette also matches the environment's name.
      assert.include(
        yield* search.searchOlderSettled(
          {
            query: "laptop unrelated",
            before,
            environmentLabel: "Laptop",
            messageThreadIds: [],
          },
          null,
        ),
        id("note"),
      );
      // A thread linked to the issue a query names comes before one that only mentions it.
      yield* Effect.forEach(
        [
          thread(id("mentions-issue"), project, { title: "Kestrel 41 notes", settledAt: old }),
          thread(id("linked-issue"), project, {
            title: "Weekly notes",
            settledAt: old,
            issues: [
              {
                tracker: IssueTrackerKind.make("github"),
                host: "github.com",
                scope: "example/widget",
                key: "41",
                projectId: project,
                url: "https://github.com/example/widget/issues/41",
                source: "manual",
                linkedAt: DateTime.formatIso(old),
                displayKey: "#41",
                title: "Crash on start",
              },
            ],
          }),
        ],
        projections.apply,
        { discard: true },
      );
      assert.deepEqual(
        yield* search.searchOlderSettled({ query: "#41", before, messageThreadIds: [] }, null),
        [id("linked-issue"), id("mentions-issue")],
      );
    }),
  );
});

it.layer(layerTest)("ThreadSearch.searchThreadsWithOlderSettledRows", (it) => {
  it.effect("adds older settled rows to message hits, or alone for titles only", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const sql = yield* SqlClient.SqlClient;
      const project = ProjectId.make("project:plover");
      const otherProject = ProjectId.make("project:plover-other");
      yield* createProject(project);
      yield* createProject(otherProject);
      const old = ThreadId.make("thread:plover-old");
      const recent = ThreadId.make("thread:plover-recent");
      yield* Effect.forEach(
        [
          thread(old, project, { title: "Plover nest", settledAt: at(10) }),
          thread(recent, project, { title: "Plover nest", settledAt: at(50) }),
          message(recent, "plover-note", "user", "a plover note", { minute: 2 }),
        ],
        projections.apply,
        { discard: true },
      );
      const rpc = ThreadSearch.historyRpcHandlers(search, null, {
        sql,
        readThreads: (threadIds) =>
          projections.readShellSnapshot({ location: "active", threadIds }),
        latestSequence: Effect.succeed(7),
      })[ORCHESTRATION_V2_WS_METHODS.searchThreads];
      const run = (request: { readonly titlesOnly?: boolean }) =>
        rpc({ query: "plover", olderSettledBefore: DateTime.formatIso(at(30)), ...request });
      const withMessages = yield* run({});
      assert.deepEqual(
        withMessages.matches.map((match) => match.threadId),
        [recent],
      );
      assert.equal(withMessages.snapshotSequence, 7);
      assert.deepEqual(
        withMessages.threads?.map((row) => row.id),
        [old],
      );
      const titles = yield* run({ titlesOnly: true });
      assert.deepEqual(titles.matches, []);
      assert.deepEqual(
        titles.threads?.map((row) => row.id),
        [old],
      );
      yield* Effect.forEach(
        Array.from({ length: 50 }, (_, index) => {
          const other = ThreadId.make(`thread:plover-other-${index}`);
          return [
            thread(other, otherProject),
            message(other, `plover-other-${index}`, "user", "plover", { minute: 3 }),
          ];
        }).flat(),
        projections.apply,
        { discard: true },
      );
      const searchMessages = (projectIds?: ReadonlyArray<ProjectId>) =>
        rpc({ query: "plover", ...(projectIds === undefined ? {} : { projectIds }) });
      // Without the cut it is the plain message search.
      const unscoped = yield* searchMessages();
      assert.isUndefined(unscoped.threads);
      assert.lengthOf(unscoped.matches, 50);
      assert.notInclude(
        unscoped.matches.map((match) => match.threadId),
        recent,
      );
      assert.deepEqual(
        (yield* searchMessages([project])).matches.map((match) => match.threadId),
        [recent],
      );
      assert.deepEqual((yield* searchMessages([])).matches, []);
    }),
  );
});

it.layer(layerTest)("ThreadSearch.searchThreads", (it) => {
  it.effect("ranks title matches like the palette, then message matches, within one project", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const project = ProjectId.make("project:titles");
      const otherProject = ProjectId.make("project:titles-other");
      yield* createProject(project);
      yield* createProject(otherProject);
      const wordStart = ThreadId.make("thread:word-start");
      const midWord = ThreadId.make("thread:mid-word");
      const messageOnly = ThreadId.make("thread:message-only");
      const elsewhere = ThreadId.make("thread:elsewhere");
      yield* Effect.forEach(
        [
          thread(midWord, project, { title: "Fix oauth redirect" }),
          thread(wordStart, project, { title: "Clean up auth tokens" }),
          thread(messageOnly, project, { title: "Unrelated" }),
          message(messageOnly, "message-only", "user", "the auth flow broke again"),
          thread(elsewhere, otherProject, { title: "Auth everywhere" }),
        ],
        projections.apply,
        { discard: true },
      );

      // Stronger message hits in another project must not use up this project's limit.
      yield* Effect.forEach(
        Array.from({ length: 55 }, (_, index) => {
          const busy = ThreadId.make(`thread:elsewhere-${index}`);
          return [
            thread(busy, otherProject),
            message(busy, `elsewhere-${index}`, "user", "auth auth auth"),
          ];
        }).flat(),
        projections.apply,
        { discard: true },
      );
      const result = yield* search.searchThreads(
        { query: "auth", projectId: project, limit: 3 },
        null,
      );
      assert.deepEqual(
        result.matches.map((match) => [match.threadId, match.source]),
        [
          [wordStart, "title"],
          [midWord, "title"],
          [messageOnly, "user"],
        ],
      );
      // With one slot, an exact title keeps it.
      assert.deepEqual(
        (yield* search.searchThreads(
          { query: "auth", projectId: project, limit: 1 },
          null,
        )).matches.map((match) => match.threadId),
        [wordStart],
      );
      // Exact matching finds nothing, so one typo is forgiven.
      assert.deepEqual(
        (yield* search.searchThreads({ query: "tokesn", projectId: project }, null)).matches.map(
          (match) => match.title,
        ),
        ["Clean up auth tokens"],
      );
    }),
  );

  it.effect("finds a two-character CJK word in any message, however many newer ones hold it", () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const sql = yield* SqlClient.SqlClient;
      const project = ProjectId.make("project:cjk-index");
      yield* createProject(project);
      const zh = ThreadId.make("thread:cjk-zh");
      const ko = ThreadId.make("thread:cjk-ko");
      const crowd = ThreadId.make("thread:cjk-crowd");
      yield* Effect.forEach(
        [
          thread(zh, project),
          message(zh, "cjk-zh", "user", "把服务部署到生产环境 deploy pipeline"),
          thread(ko, project),
          message(ko, "cjk-ko", "user", "검색 기능을 빠르게 개선"),
          thread(crowd, project),
        ],
        projections.apply,
        { discard: true },
      );
      // More newer messages holding only the pair than any limit on hits or scanned rows, in a
      // thread search shows: the word beside the pair is checked before hits are cut off.
      yield* sql`
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 25000)
        INSERT INTO orchestration_v2_projection_messages (
          message_id, thread_id, role, streaming, created_at, updated_at, payload_json, cjk_bigrams
        )
        SELECT 'cjk-crowd-' || i, ${crowd}, 'user', 0,
          '2026-01-01T00:00:00.000Z', '2026-01-01T00:00:00.000Z', '{"text":"部署"}', '部署'
        FROM n
      `;
      const threadIds = (query: string) =>
        search.search({ query }, null).pipe(Effect.map(({ matches }) => matches.map((m) => m.threadId)));

      assert.deepEqual(yield* threadIds("部署"), [crowd]);
      assert.deepEqual(yield* threadIds("검색"), [ko]);
      assert.deepEqual(yield* threadIds("deploy 部署"), [zh]);
      // Longer CJK words read the pair index too when a query also holds a two-character one.
      assert.deepEqual(yield* threadIds("生产环境 服务"), [zh]);
      assert.deepEqual(yield* threadIds("pipeline 검색"), []);

      // A rebuild refills the pair index.
      yield* sql`
        INSERT INTO orchestration_v2_message_cjk_search (orchestration_v2_message_cjk_search)
        VALUES ('delete-all')
      `;
      assert.deepEqual(yield* threadIds("검색"), []);
      yield* rebuildMessageSearch(sql);
      assert.deepEqual(yield* threadIds("검색"), [ko]);
    }),
  );
});

it.effect("starts snippets a few words before the match so one line shows it", () =>
  Effect.sync(() => {
    const snippet = (text: string, word: string) =>
      ThreadSearch.buildSearchSnippet(text, text.indexOf(word));
    const long = `${"lead ".repeat(60)}the NEEDLE sits here ${"tail ".repeat(60)}`;
    const cut = snippet(long, "NEEDLE");
    assert.isAtMost(cut.length, 240);
    assert.match(cut, /^…(lead ){2,4}the NEEDLE sits here/);
    assert.isTrue(cut.endsWith("…"));
    // Whitespace collapses only in the shown part, so the offset still lands.
    assert.match(snippet(`${"word\n\n  ".repeat(60)}un café`, "café"), /un café$/);
    // A cut never splits an emoji's surrogate pair.
    assert.notMatch(
      snippet(`x${"🚀".repeat(200)}needle`, "needle"),
      /[\ud800-\udbff](?![\udc00-\udfff])|(?<![\ud800-\udbff])[\udc00-\udfff]/,
    );
    assert.equal(snippet(`needle${" ".repeat(473)}🚀 tail`, "needle"), "needle 🚀…");
    assert.equal(snippet(`match${" ".repeat(474)}🇺🇸 🇫🇷 rest`, "match"), "match 🇺🇸…");
    assert.equal(snippet(`match${" ".repeat(470)}👨‍👩‍👧 rest`, "match"), "match 👨‍👩‍👧…");
    assert.equal(snippet(`needle${" ".repeat(473)}\r\n`, "needle"), "needle");
    // Nor before a mark or skin tone that would lose the character it belongs to.
    const thai = "ภาษาไทยเขียนต่อกันไม่เว้นวรรคระหว่างคำนะค้นหาคำนี้";
    assert.equal(snippet(thai, "ค้นหา"), "…นไม่เว้นวรรคระหว่างคำนะค้นหาคำนี้");
    assert.equal(snippet(`${"👍🏽".repeat(10)}OKneedle`, "needle"), `…${"👍🏽".repeat(5)}OKneedle`);
    assert.equal(snippet(`x${"👩‍💻".repeat(6)}--needle`, "needle"), `…${"👩‍💻".repeat(4)}--needle`);
    assert.equal(snippet(`start${"🇨🇦".repeat(8)}--needle`, "needle"), `…${"🇨🇦".repeat(5)}--needle`);
    assert.match(snippet(`${"\u0600".repeat(300)}needle`, "needle"), /needle/);
    // Nor after half a flag or a joined emoji, which would draw as a different character.
    const flagCut = snippet(`needle${"a".repeat(230)}🇧🇩 tail`, "needle");
    assert.equal(flagCut, `needle${"a".repeat(230)}…`);
    const familyCut = snippet(`needle${"a".repeat(228)}👨\u200d👩\u200d👧 tail`, "needle");
    assert.equal(familyCut, `needle${"a".repeat(228)}…`);
    // Emphasis and code marks go, as the thread shows the text.
    assert.equal(
      ThreadSearch.buildSearchSnippet("Use **bold** and `code` here", 0),
      "Use bold and code here",
    );
    assert.equal(ThreadSearch.buildSearchSnippet("Call __init__ first", 0), "Call __init__ first");
    // Stars that are not a bold pair stay: in code, around spaces, or alone in a glob.
    assert.equal(
      ThreadSearch.buildSearchSnippet("Lint `src/**/*.ts` and **/*.tsx files", 0),
      "Lint src/**/*.ts and **/*.tsx files",
    );
    assert.equal(
      ThreadSearch.buildSearchSnippet("Is `2**10` or 2 ** 10 slow, **really**?", 0),
      "Is 2**10 or 2 ** 10 slow, really?",
    );
    assert.equal(
      ThreadSearch.buildSearchSnippet("```py\nf(**kwargs)\n```\n\n**/a and **b**", 0),
      "py f(**kwargs) **/a and b",
    );
    // An unpaired backtick is literal text; an unclosed fence opening a line still goes.
    assert.equal(
      ThreadSearch.buildSearchSnippet("Press ` then ``` to open the console", 0),
      "Press ` then ``` to open the console",
    );
    assert.equal(ThreadSearch.buildSearchSnippet("Run:\n   ```sh\nls -la", 0), "Run: sh ls -la");
    // A bold span reaching past either end of the excerpt still loses its marks.
    const longBold = `**needle ${"important text ".repeat(40)}end**`;
    assert.match(snippet(longBold, "needle"), /^needle important text /);
    assert.equal(
      snippet(`Remember: **always run the formatter before the needle change** ok`, "needle"),
      "…formatter before the needle change ok",
    );
    assert.equal(
      snippet(`\`f(**a, ${"x".repeat(40)} needle **b)\` ok`, "needle"),
      "…needle **b) ok",
    );
    // Short text still moves a late match into view.
    assert.equal(snippet(`${"word ".repeat(20)}needle`, "needle"), "…word word word word needle");
  }),
);

it.effect("searches on the reader worker while the writer is busy", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-thread-search-" });
    const layerFile = Layer.mergeAll(
      ThreadSearch.layer,
      ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
      ProjectStore.layer,
    ).pipe(
      Layer.provideMerge(SqlitePersistence.layerFromPath(path.join(directory, "state.sqlite"))),
      Layer.provide(NodeServices.layer),
    );

    yield* Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const search = yield* ThreadSearch.ThreadSearch;
      const sql = yield* SqlClient.SqlClient;
      const project = ProjectId.make("project:search-reader");
      const threadId = ThreadId.make("thread:reader");
      yield* createProject(project);
      yield* Effect.forEach(
        [thread(threadId, project), message(threadId, "reader", "user", "needle on the reader")],
        projections.apply,
        { discard: true },
      );

      const writerHeld = yield* Deferred.make<void>();
      const releaseWriter = yield* Deferred.make<void>();
      const writer = yield* Effect.forkChild(
        sql.withTransaction(
          Deferred.succeed(writerHeld, undefined).pipe(
            Effect.andThen(Deferred.await(releaseWriter)),
          ),
        ),
      );
      yield* Deferred.await(writerHeld);
      const result = yield* search.search({ query: "needle" }, null);
      yield* Deferred.succeed(releaseWriter, undefined);
      yield* Fiber.join(writer);

      assert.deepEqual(
        result.matches.map((match) => match.threadId),
        [threadId],
      );
    }).pipe(Effect.provide(layerFile));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it("keeps bracketed source text intact and still resolves a trailing inline link", () => {
  const code = "const rows = [a[0], b[1]]; // [docs] [ref]";
  assert.equal(plainSearchText(code), code);
  assert.isNull(readableSearchText(code));
  assert.equal(plainSearchText(code + " [docs](./guide.md)"), code + " docs");
});

it.layer(layerTest)("ThreadSearch question-card answers", (it) => {
  const questionCard = (
    threadId: ThreadId,
    itemId: string,
    requestId: string,
    options: {
      readonly minute: number;
      readonly runId?: RunId;
      readonly status?: "completed" | "cancelled";
      readonly question?: string;
      readonly answerValue: string;
      readonly optionValue?: string;
      readonly optionLabel?: string;
      readonly attachments?: ReadonlyArray<{
        readonly id: string;
        readonly name: string;
        readonly mimeType: string;
        readonly sizeBytes: number;
      }>;
      readonly eventSuffix?: string;
    },
  ): OrchestrationV2DomainEvent => ({
    id: EventId.make(`card:${itemId}:${options.eventSuffix ?? options.minute}`),
    type: "turn-item.updated",
    threadId,
    providerInstanceId,
    occurredAt: at(options.minute),
    payload: {
      id: TurnItemId.make(itemId),
      threadId,
      runId: options.runId ?? null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: options.minute,
      type: "user_input_request",
      title: "Question",
      status: options.status ?? "completed",
      requestId: RuntimeRequestId.make(requestId),
      questions: [
        {
          id: "choice",
          header: "Choice",
          question: options.question ?? "Which option should we pick?",
          options:
            options.optionValue !== undefined && options.optionLabel !== undefined
              ? [{ label: options.optionLabel, value: options.optionValue, description: "Option" }]
              : [],
        },
      ],
      questionAnswer: {
        requestId: RuntimeRequestId.make(requestId),
        answers: { choice: options.answerValue },
        attachmentsByQuestionId: options.attachments
          ? {
              choice: options.attachments.map((file) => ({
                type: "file" as const,
                id: file.id,
                name: file.name,
                mimeType: file.mimeType,
                sizeBytes: file.sizeBytes,
              })),
            }
          : {},
        questionTextById: { choice: options.question ?? "Which option should we pick?" },
      },
      startedAt: at(options.minute),
      completedAt: at(options.minute),
      updatedAt: at(options.minute),
    },
  });

  const runEvent = (
    threadId: ThreadId,
    runId: RunId,
    status: "completed" | "cancelled" | "rolled_back",
    minute: number,
  ): OrchestrationV2DomainEvent => ({
    id: EventId.make(`run:${runId}:${status}:${minute}`),
    type: "run.updated",
    threadId,
    providerInstanceId,
    occurredAt: at(minute),
    payload: {
      id: runId,
      threadId,
      ordinal: minute,
      providerInstanceId,
      modelSelection: { instanceId: providerInstanceId, model: "gpt-5" },
      providerThreadId: null,
      userMessageId: MessageId.make(`msg:${runId}`),
      rootNodeId: null,
      activeAttemptId: null,
      status,
      requestedAt: at(minute),
      startedAt: at(minute),
      completedAt: at(minute),
      checkpointId: null,
      contextHandoffId: null,
    },
  });

  it.effect(
    "opts into visible question-card answers without duplicates, preserves attachments, and omits unrecorded author",
    () =>
      Effect.gen(function* () {
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const search = yield* ThreadSearch.ThreadSearch;
        const project = ProjectId.make("project:qa");
        const threadId = ThreadId.make("thread:qa-7msg");
        const cardItemId = TurnItemId.make("item:card-only");
        const liveReqId = "req-live";
        const cardOnlyReqId = "req-card-only";
        const liveAnswerId = MessageId.make(`async-answer:${liveReqId}`);
        const liveAttachment = {
          id: "att-live-1",
          name: "plan.pdf",
          mimeType: "application/pdf",
          sizeBytes: 128,
        };
        const cardAttachment = {
          id: "att-card-1",
          name: "diagram.png",
          mimeType: "image/png",
          sizeBytes: 256,
        };

        yield* createProject(project);
        yield* Effect.forEach(
          [
            thread(threadId, project, { ownerSubject: "alice" }),
            message(threadId, "m1", "user", "Let us choose the rollout track.", { minute: 1 }),
            message(threadId, "m2", "assistant", "Please choose on the card below.", { minute: 2 }),
            // Live answer stored BOTH on the card (with attachments) and as async-answer:<reqId> (empty attachments).
            questionCard(threadId, "item:live-card", liveReqId, {
              minute: 3,
              answerValue: "canary_blue",
              optionValue: "canary_blue",
              optionLabel: "Canary Indigo",
              attachments: [liveAttachment],
            }),
            message(
              threadId,
              liveAnswerId,
              "user",
              'Which option should we pick?\nCanary Indigo\nAttached file "plan.pdf": "/var/data/attachments/att-live-1"',
              { minute: 3 },
            ),
            message(threadId, "m4", "assistant", "Acknowledged, continuing now.", { minute: 4 }),
            // Card-only answer (no async-answer message row, no stamped author).
            questionCard(threadId, cardItemId, cardOnlyReqId, {
              minute: 5,
              question: "Which fallback storage?",
              answerValue: "vault_amber",
              optionValue: "vault_amber",
              optionLabel: "Amber Vault",
              attachments: [cardAttachment],
            }),
            message(threadId, "m6", "user", "Actually switch fallback to Obsidian Vault instead.", {
              minute: 6,
            }),
            message(threadId, "m7", "assistant", "Updated the fallback note.", { minute: 7 }),
          ],
          projections.apply,
          { discard: true },
        );

        // Default behavior unchanged: neither message-backed nor card-only answers appear.
        const defaultLive = yield* search.search(
          { query: "Canary Indigo", threadIds: [threadId] },
          "alice",
        );
        assert.deepEqual(defaultLive.matches, []);
        const defaultCard = yield* search.search(
          { query: "Amber Vault", threadIds: [threadId] },
          "alice",
        );
        assert.deepEqual(defaultCard.matches, []);
        assert.isNull(
          yield* search.getMessageContext({ threadId, messageId: liveAnswerId }, "alice"),
        );
        assert.isNull(
          yield* search.getMessageContext(
            { threadId, messageId: MessageId.make(cardItemId) },
            "alice",
          ),
        );

        // Opt-in search finds the live answer ONCE (no duplicate from card + message).
        const liveHits = yield* search.search(
          { query: "Canary Indigo", threadIds: [threadId], includeQuestionAnswers: true },
          "alice",
        );
        assert.deepEqual(
          liveHits.matches.map((m) => m.messageId),
          [liveAnswerId],
        );
        assert.notInclude(liveHits.matches[0]!.snippet ?? "", "/var/data/attachments/");

        // Provider attachment path is never matched or leaked.
        const pathHits = yield* search.search(
          { query: "/var/data/attachments/", threadIds: [threadId], includeQuestionAnswers: true },
          "alice",
        );
        assert.deepEqual(pathHits.matches, []);

        // Context for message-backed live answer includes card attachments and sanitized text.
        const liveCtx = yield* search.getMessageContext(
          { threadId, messageId: liveAnswerId, before: 1, after: 1, includeQuestionAnswers: true },
          "alice",
        );
        assert.isNotNull(liveCtx);
        assert.equal(liveCtx!.messageId, liveAnswerId);
        const liveTarget = liveCtx!.messages.find((m) => m.messageId === liveAnswerId)!;
        assert.deepEqual(liveTarget.attachments, [
          { id: "att-live-1", name: "plan.pdf", mimeType: "application/pdf" },
        ]);
        assert.notInclude(liveTarget.text, "/var/data/attachments/");
        assert.equal(liveTarget.author, "You");

        // Opt-in search finds the card-only answer by its resolved option label.
        const cardHits = yield* search.search(
          { query: "Amber Vault", threadIds: [threadId], includeQuestionAnswers: true },
          "alice",
        );
        assert.deepEqual(
          cardHits.matches.map((m) => m.messageId),
          [MessageId.make(cardItemId)],
        );

        // Context for card-only answer works by messageId or turnItemId, includes files, omits author,
        // and includes the later correction message in `after`.
        const cardCtx = yield* search.getMessageContext(
          {
            threadId,
            messageId: MessageId.make(cardItemId),
            before: 1,
            after: 1,
            includeQuestionAnswers: true,
          },
          "alice",
        );
        assert.isNotNull(cardCtx);
        assert.equal(cardCtx!.messageId, MessageId.make(cardItemId));
        assert.equal(cardCtx!.totalMessages, 7);
        assert.equal(cardCtx!.targetIndex, 4);
        assert.deepEqual(
          cardCtx!.messages.map((m) => m.messageId),
          [MessageId.make("m4"), MessageId.make(cardItemId), MessageId.make("m6")],
        );
        const cardTarget = cardCtx!.messages[1]!;
        assert.equal(cardTarget.turnItemId, cardItemId);
        assert.isUndefined(cardTarget.author);
        assert.deepEqual(cardTarget.attachments, [
          { id: "att-card-1", name: "diagram.png", mimeType: "image/png" },
        ]);
        assert.include(cardTarget.text, "Amber Vault");

        const cardCtxByTurnItem = yield* search.getMessageContext(
          { threadId, turnItemId: cardItemId, before: 0, after: 0, includeQuestionAnswers: true },
          "alice",
        );
        assert.isNotNull(cardCtxByTurnItem);
        assert.equal(cardCtxByTurnItem!.messages.length, 1);
        assert.equal(cardCtxByTurnItem!.messageId, MessageId.make(cardItemId));

        // Later card update replaces the searchable value.
        yield* projections.apply(
          questionCard(threadId, cardItemId, cardOnlyReqId, {
            minute: 5,
            question: "Which fallback storage?",
            answerValue: "vault_cobalt",
            optionValue: "vault_cobalt",
            optionLabel: "Cobalt Vault",
            attachments: [cardAttachment],
            eventSuffix: "corrected",
          }),
        );
        assert.deepEqual(
          (
            yield* search.search(
              { query: "Amber Vault", threadIds: [threadId], includeQuestionAnswers: true },
              "alice",
            )
          ).matches,
          [],
        );
        assert.deepEqual(
          (
            yield* search.search(
              { query: "Cobalt Vault", threadIds: [threadId], includeQuestionAnswers: true },
              "alice",
            )
          ).matches.map((m) => m.messageId),
          [MessageId.make(cardItemId)],
        );
      }),
  );

  it.effect(
    "enforces deletions, rollbacks, permission loss, and multi-owner isolation for question-card answers",
    () =>
      Effect.gen(function* () {
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const search = yield* ThreadSearch.ThreadSearch;
        const project = ProjectId.make("project:qa-isolation");
        const aliceThread = ThreadId.make("thread:qa-alice");
        const bobThread = ThreadId.make("thread:qa-bob");
        const rolledBackRun = RunId.make("run:rolled-back");

        yield* createProject(project);
        yield* Effect.forEach(
          [
            thread(aliceThread, project, { ownerSubject: "alice", sharedWith: ["bob"] }),
            thread(bobThread, project, { ownerSubject: "bob" }),
            questionCard(aliceThread, "item:alice-card", "req-alice", {
              minute: 1,
              answerValue: "Shared Phrase Quartz",
            }),
            questionCard(bobThread, "item:bob-card", "req-bob", {
              minute: 2,
              answerValue: "Shared Phrase Quartz",
            }),
            runEvent(aliceThread, rolledBackRun, "rolled_back", 3),
            questionCard(aliceThread, "item:alice-rb", "req-alice-rb", {
              minute: 3,
              runId: rolledBackRun,
              answerValue: "Rolled Back Token",
            }),
            questionCard(aliceThread, "item:alice-cancelled", "req-alice-cancel", {
              minute: 4,
              status: "cancelled",
              answerValue: "Cancelled Card Token",
            }),
          ],
          projections.apply,
          { discard: true },
        );

        // Rolled-back and cancelled cards are hidden.
        assert.deepEqual(
          (
            yield* search.search(
              { query: "Rolled Back Token", includeQuestionAnswers: true },
              "alice",
            )
          ).matches,
          [],
        );
        assert.deepEqual(
          (
            yield* search.search(
              { query: "Cancelled Card Token", includeQuestionAnswers: true },
              "alice",
            )
          ).matches,
          [],
        );

        // Alice sees only her own thread; Bob sees both his own and Alice's shared thread.
        const aliceHits = yield* search.search(
          { query: "Shared Phrase Quartz", includeQuestionAnswers: true },
          "alice",
        );
        assert.deepEqual(
          aliceHits.matches.map((m) => m.threadId),
          [aliceThread],
        );
        const bobSharedHits = yield* search.search(
          { query: "Shared Phrase Quartz", includeQuestionAnswers: true },
          "bob",
        );
        assert.deepEqual(
          new Set(bobSharedHits.matches.map((m) => m.threadId)),
          new Set([aliceThread, bobThread]),
        );

        // Revoking share removes Alice's thread from Bob's search and context immediately.
        yield* projections.apply(
          thread(aliceThread, project, { ownerSubject: "alice", sharedWith: [] }),
        );
        const bobAfterRevoke = yield* search.search(
          { query: "Shared Phrase Quartz", includeQuestionAnswers: true },
          "bob",
        );
        assert.deepEqual(
          bobAfterRevoke.matches.map((m) => m.threadId),
          [bobThread],
        );
        assert.isNull(
          yield* search.getMessageContext(
            {
              threadId: aliceThread,
              messageId: MessageId.make("item:alice-card"),
              includeQuestionAnswers: true,
            },
            "bob",
          ),
        );

        // Deleting Alice's thread removes her card-only answer from search and context.
        yield* projections.apply(
          thread(aliceThread, project, { ownerSubject: "alice", deletedAt: at(10) }),
        );
        assert.deepEqual(
          (
            yield* search.search(
              { query: "Shared Phrase Quartz", includeQuestionAnswers: true },
              "alice",
            )
          ).matches,
          [],
        );
        assert.isNull(
          yield* search.getMessageContext(
            {
              threadId: aliceThread,
              messageId: MessageId.make("item:alice-card"),
              includeQuestionAnswers: true,
            },
            "alice",
          ),
        );
      }),
  );
});
