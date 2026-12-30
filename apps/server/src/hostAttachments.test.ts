// oxlint-disable effecttsgo/node-builtin-import -- a real loopback server stands in for the embedding application
import * as NodeHttp from "node:http";
import type { AddressInfo } from "node:net";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  ChatAttachmentId,
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
} from "@seszat/contracts";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import { FetchHttpClient } from "effect/http";

import * as ProviderReplayHarness from "../testkit/ProviderReplayHarness.ts";
import { createAttachmentId, resolveAttachmentPath } from "./attachmentStore.ts";
import * as ServerConfig from "./config.ts";
import * as DeviceService from "./device/DeviceService.ts";
import * as HostAttachments from "./hostAttachments.ts";
import { type HostAttachmentKeeper, HostAttachmentKeeperReader } from "./HostExtension.ts";
import { CodexProviderCapabilities } from "./orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "./orchestration-v2/EffectOutbox.ts";
import * as EventSink from "./orchestration-v2/EventSink.ts";
import * as EffectWorker from "./orchestration-v2/EffectWorker.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "./orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./orchestration-v2/ProviderAdapterRegistry.ts";
import * as ResourceCleanup from "./orchestration-v2/ResourceCleanupService.ts";
import * as SqlitePersistence from "./persistence/Sqlite.ts";
import * as PreviewManager from "./preview/Manager.ts";
import * as ScheduledTaskService from "./scheduledTasks/ScheduledTaskService.ts";
import * as TerminalManager from "./terminal/Manager.ts";

const instanceId = ProviderInstanceId.make("codex");
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("No provider process needed"),
} as ProviderAdapter.ProviderAdapter["Service"];

/** What the embedding application answers, and what it received. */
const host = {
  keeper: undefined as HostAttachmentKeeper | undefined,
  status: 200,
  removed: [] as string[],
  received: [] as Array<{ url: string; thread: unknown; auth: unknown; body: string }>,
};
const listen = Effect.acquireRelease(
  Effect.callback<NodeHttp.Server>((resume) => {
    const server = NodeHttp.createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        if (request.method === "PUT")
          host.received.push({
            url: request.url!,
            thread: request.headers["x-seszat-thread-id"],
            auth: request.headers.authorization,
            body: Buffer.concat(chunks).toString(),
          });
        response.writeHead(host.status, { "content-type": "application/json" });
        response.end(JSON.stringify(request.method === "GET" ? { removed: host.removed } : {}));
      });
    }).listen(0, "127.0.0.1", () => resume(Effect.succeed(server)));
  }),
  (server) => Effect.sync(() => server.close()),
).pipe(
  Effect.map((server) => {
    Object.assign(host, { status: 200, removed: [], received: [] });
    const { port } = server.address() as AddressInfo;
    host.keeper = { service: { url: `http://127.0.0.1:${port}`, token: "secret" } };
  }),
);

const layerDatabase = SqlitePersistence.layerMemory;
const layerConfig = ServerConfig.layerTest(process.cwd(), { prefix: "seszat-host-attachments-" });
const layerHost = HostAttachments.layer.pipe(
  Layer.provide(Layer.succeed(HostAttachmentKeeperReader, () => host.keeper)),
  Layer.provide(FetchHttpClient.layer),
);
const layerTest = Layer.mergeAll(
  ProjectionStore.layer.pipe(Layer.provide(layerDatabase)),
  EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "host-attachments" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer: layerDatabase, runEffectWorker: false },
  ),
).pipe(
  Layer.provideMerge(
    ResourceCleanup.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(TerminalManager.TerminalManager)({ close: () => Effect.void }),
          Layer.mock(PreviewManager.PreviewManager)({ close: () => Effect.void }),
          Layer.mock(DeviceService.DeviceService)({}),
          Layer.mock(ScheduledTaskService.ScheduledTaskService)({
            deleteForThread: () => Effect.void,
          }),
        ),
      ),
    ),
  ),
  Layer.provideMerge(layerHost),
  Layer.provideMerge(layerConfig),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

/** A thread whose only message carries a file, then deleted. Returns what its cleanup was asked to do. */
const deleteThreadWithFile = Effect.fn(function* (
  deleteFiles?: boolean,
  options: { readonly fileName?: string; readonly pageTitle?: string } = {},
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const threadId = ThreadId.make("thread:host-attachments");
  const file = {
    type: "file" as const,
    id: ChatAttachmentId.make(createAttachmentId(threadId, "pdf")!),
    name: options.fileName ?? "Zażółć & more.pdf",
    mimeType: "application/pdf",
    sizeBytes: 5,
  };
  const path = resolveAttachmentPath({ attachmentsDir, attachment: file })!;
  yield* fileSystem.writeFileString(path, "bytes");
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    threadId,
    projectId: ProjectId.make("project:host-attachments"),
    workspaceRoot: process.cwd(),
    title: "Quote",
    modelSelection: { instanceId, model: "gpt-5.1-codex" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("message"),
    threadId,
    messageId: MessageId.make("message:file"),
    text: "Here it is",
    attachments: [file],
    dispatchMode: { type: "defer_start" },
    createdBy: "user",
    creationSource: "web",
  });
  const page = createAttachmentId(threadId, "html")!;
  if (options.pageTitle !== undefined) {
    yield* fileSystem.writeFileString(`${attachmentsDir}/${page}.html`, "<p>page</p>");
    const now = yield* DateTime.now;
    const run = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs[0]!;
    yield* (yield* EventSink.EventSinkV2).write({
      events: [
        {
          id: EventId.make("event:page"),
          type: "turn-item.updated",
          threadId,
          driver: ProviderDriverKind.make("codex"),
          providerInstanceId: instanceId,
          occurredAt: now,
          payload: {
            id: TurnItemId.make("item:page"),
            threadId,
            runId: run.id,
            nodeId: null,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "dynamic_tool",
            status: "completed",
            toolName: "seszat.html_render",
            input: {},
            output: { htmlRender: { attachmentId: page, title: options.pageTitle, height: 200 } },
          },
        },
      ],
    });
  }
  yield* orchestrator.dispatch({
    type: "thread.delete",
    commandId: CommandId.make("delete"),
    threadId,
    ...(deleteFiles === undefined ? {} : { deleteFiles }),
  });
  const effects = yield* (yield* EffectOutbox.EffectOutboxV2).listByCommandId(
    CommandId.make("delete"),
  );
  const request = effects
    .map((effect) => effect.request)
    .find((r) => r.type === "attachment.cleanup");
  if (request?.type !== "attachment.cleanup") return assert.fail("Expected a cleanup");
  return { file, page, path, request, exists: fileSystem.exists(path) };
});

it.effect("a deleted thread's file is removed only after the host has it", () =>
  Effect.gen(function* () {
    yield* listen;
    const { cleanupAttachments } = yield* ResourceCleanup.ResourceCleanupService;
    const { file, request, exists } = yield* deleteThreadWithFile();
    const run = cleanupAttachments(request.attachmentIds, request.keep);
    const { service } = host.keeper!;
    // The host is restarting, then its disk is full.
    host.keeper = { service: undefined };
    assert.isTrue((yield* Effect.exit(run))._tag === "Failure" && (yield* exists));
    host.keeper = { service };
    host.status = 503;
    assert.isTrue((yield* Effect.exit(run))._tag === "Failure" && (yield* exists));
    host.status = 200;
    host.received = [];
    yield* run;
    assert.isFalse(yield* exists);
    const [received] = host.received;
    const url = new URL(received!.url, "http://host");
    assert.deepEqual(
      [url.pathname, url.searchParams.get("name"), url.searchParams.get("mime")],
      [`/v1/attachments/${file.id}`, file.name, file.mimeType],
    );
    assert.deepEqual(
      [received!.thread, received!.auth, received!.body],
      ["thread:host-attachments", "Bearer secret", "bytes"],
    );
    // A repeat after a lost answer has nothing left to hand over.
    yield* run;
    assert.equal(host.received.length, 1);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("a published page and an attachment reach the host under names it accepts", () =>
  Effect.gen(function* () {
    yield* listen;
    const { cleanupAttachments } = yield* ResourceCleanup.ResourceCleanupService;
    const { file, page, request } = yield* deleteThreadWithFile(undefined, {
      fileName: "Oferta 2026/2027.pdf",
      pageTitle: "Wariant A/B\\C",
    });
    yield* cleanupAttachments(request.attachmentIds, request.keep);
    const names = new Map(
      host.received.map(({ url }) => {
        const { pathname, searchParams } = new URL(url, "http://host");
        return [pathname.split("/").at(-1), [searchParams.get("name"), searchParams.get("mime")]];
      }),
    );
    assert.deepEqual(names.get(file.id), ["Oferta 2026 2027.pdf", "application/pdf"]);
    assert.deepEqual(names.get(page), ["Wariant A B C.html", "text/html"]);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("a long outage neither gives up on the file nor holds up erasing the conversation", () =>
  Effect.gen(function* () {
    yield* listen;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const outbox = yield* EffectOutbox.EffectOutboxV2;
    const { service } = host.keeper!;
    host.keeper = { service: undefined };
    const { exists } = yield* deleteThreadWithFile();
    const states = outbox
      .listByCommandId(CommandId.make("delete"))
      .pipe(
        Effect.map(
          (effects) => new Map(effects.map((effect) => [effect.request.type, effect.status])),
        ),
      );
    for (let attempt = 0; attempt < 8; attempt++) {
      yield* worker.drain();
      yield* TestClock.adjust("1 minute");
    }
    const waiting = yield* states;
    assert.equal(waiting.get("thread-content.purge"), "succeeded");
    assert.equal(waiting.get("attachment.cleanup"), "pending");
    assert.isTrue(yield* exists);
    host.keeper = { service };
    yield* worker.drain();
    assert.equal((yield* states).get("attachment.cleanup"), "succeeded");
    assert.isFalse(yield* exists);
    assert.equal(host.received.length, 1);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("files go with the thread when the person says so, without asking the host", () =>
  Effect.gen(function* () {
    yield* listen;
    const { cleanupAttachments } = yield* ResourceCleanup.ResourceCleanupService;
    const { request, exists } = yield* deleteThreadWithFile(true);
    assert.isUndefined(request.keep);
    yield* cleanupAttachments(request.attachmentIds, request.keep);
    assert.isFalse(yield* exists);
    assert.deepEqual(host.received, []);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("without a keeping host nothing changes", () =>
  Effect.gen(function* () {
    yield* listen;
    host.keeper = undefined;
    const { cleanupAttachments } = yield* ResourceCleanup.ResourceCleanupService;
    const { request, exists } = yield* deleteThreadWithFile();
    yield* cleanupAttachments(request.attachmentIds, request.keep);
    assert.isFalse(yield* exists);
    assert.deepEqual(host.received, []);
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("an attachment whose document was deleted in the host disappears here", () =>
  Effect.gen(function* () {
    yield* listen;
    const { attachmentsDir } = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const [gone, stays] = ["gone", "stays"].map((name) => {
      const id = createAttachmentId(name, "pdf")!;
      return { id, path: `${attachmentsDir}/${id}.pdf` };
    });
    for (const { path } of [gone!, stays!]) yield* fileSystem.writeFileString(path, "bytes");
    host.removed = [gone!.id, "../config", "never-here"];
    yield* (yield* HostAttachments.HostAttachments).removeDeleted;
    assert.deepEqual(
      [yield* fileSystem.exists(gone!.path), yield* fileSystem.exists(stays!.path)],
      [false, true],
    );
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);
