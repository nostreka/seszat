import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ChatAttachmentId,
  CommandId,
  MessageId,
  ProviderDriverKind,
  ProviderInstanceId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  EventId,
} from "@seszat/contracts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { FetchHttpClient } from "effect/http";
import * as SqlClient from "effect/sql/SqlClient";
import { layerWithRegistry } from "../../testkit/ProviderReplayHarness.ts";
import { HostFileService } from "../HostExtension.ts";
import { createAttachmentId, createDeterministicAttachmentId } from "../attachmentStore.ts";
import { operationFor } from "../fileDelivery.ts";
import { publications } from "../mcp/toolkits/attachment/publications.ts";
import { ServerConfig } from "../config.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import { layerMemory } from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { EventSinkV2 } from "./EventSink.ts";
import { importHistory } from "./FileHistory.ts";
import { retryDelivery, updateDeliveries } from "./FileDeliveryWorker.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { layerFromAdapters } from "./ProviderAdapterRegistry.ts";

const instanceId = ProviderInstanceId.make("codex");
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("unexpected run"),
} as ProviderAdapter.ProviderAdapter["Service"];
const layer = Layer.mergeAll(
  layerMemory,
  layerWithRegistry({ name: "file-delivery" }, layerFromAdapters([adapter]), {
    databaseLayer: layerMemory,
    runEffectWorker: false,
    managedFolders: scratchFolders,
  }),
  ProjectionStore.layer.pipe(Layer.provide(layerMemory)),
  IdAllocator.layer,
  ServerConfig.layerTest(process.cwd(), { prefix: "seszat-delivery-" }),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const createThread = Effect.gen(function* () {
  const orchestrator = yield* OrchestratorV2;
  const threadId = ThreadId.make("files");
  const messageId = MessageId.make("send");
  const created = { createdBy: "user", creationSource: "web", threadId } as const;
  yield* orchestrator.dispatch({
    ...created,
    type: "thread.create",
    commandId: CommandId.make("create"),
    projectId: null,
    title: "Deliveries",
    modelSelection: { instanceId, model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    workspaceRoot: null,
    worktreePath: null,
  });
  return { threadId, messageId, created };
});

const publish = Effect.fnUntraced(function* (threadId: ThreadId, pending: boolean) {
  const sink = yield* EventSinkV2;
  const id = createAttachmentId(threadId, "pdf")!;
  const publishedFile = {
    id,
    name: "work.pdf",
    mimeType: "application/pdf",
    sizeBytes: 4,
    version: 1,
    fileId: id,
  };
  yield* (yield* publications(threadId)).append({
    file: publishedFile,
    messageId: "original",
    sourcePath: "/trusted/work.pdf",
    scope: "work",
    fingerprint: "request",
  });
  const op = operationFor(threadId, id);
  const itemId = TurnItemId.make("publication");
  const now = yield* DateTime.now;
  yield* sink.write({
    events: [
      {
        id: EventId.make("published"),
        type: "turn-item.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: itemId,
          threadId,
          runId: null,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 12,
          status: "completed",
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type: "dynamic_tool",
          toolName: "seszat_attachment_publish",
          input: { path: "/untrusted" },
          output: {
            publishedFile: {
              ...publishedFile,
              ...(pending && { delivery: { operationId: op, state: "pending" } }),
            },
          },
        },
      },
    ],
  });
  return { op, itemId, id };
});

for (const [initial, mode] of [
  ["offline", "enabled"],
  ["offline", "disabled"],
  ["pending", "enabled"],
  ["pending", "disabled"],
  ["pending", "unsupported"],
] as const) {
  it.effect(`${initial} send and publication survive a bridge outage (${mode})`, () => {
    let phase: "offline" | "pending" | "missing" | "online" = initial;
    const writes: URL[] = [];
    const bridge: typeof fetch = async (input, init) => {
      if (phase === "offline") throw new Error("offline");
      const url = new URL(String(input));
      if (url.pathname === "/files/deliveries") {
        if (phase === "online" && mode === "unsupported")
          return new Response(null, { status: 404 });
        return Response.json({ enabled: phase === "pending" || mode === "enabled" });
      }
      if (phase === "pending") return Response.json({}, { status: 503 });
      if (init?.method !== "PUT") return Response.json({}, { status: 404 });
      await new Response(init.body).arrayBuffer();
      writes.push(url);
      return Response.json({
        operationId: url.pathname.split("/").at(-1),
        state: "confirmed",
        fileRef: {
          version: 1,
          spaceId: "personal",
          origin: "file",
          delivery: "confirmed",
          itemId: "doc",
          revisionId: "r1",
          currentRevisionId: "r1",
        },
      });
    };
    return Effect.gen(function* () {
      const { threadId, messageId, created } = yield* createThread;
      const sql = yield* SqlClient.SqlClient;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const fs = yield* FileSystem.FileSystem;
      const { attachmentsDir } = yield* ServerConfig;
      const id = ChatAttachmentId.make(createAttachmentId(threadId, "pdf")!);
      const doc = {
        type: "file" as const,
        id,
        name: "input.pdf",
        mimeType: "application/pdf",
        sizeBytes: 4,
      };
      yield* (yield* OrchestratorV2).dispatch({
        ...created,
        type: "message.dispatch",
        commandId: CommandId.make("send"),
        messageId,
        text: "doc",
        attachments: [doc],
        dispatchMode: { type: "defer_start" },
      });
      const publication = yield* publish(threadId, false);
      yield* fs.makeDirectory(attachmentsDir, { recursive: true });
      for (const file of [id, publication.id])
        yield* fs.writeFileString(`${attachmentsDir}/${file}.pdf`, "data");
      const read = Effect.gen(function* () {
        const { messages, turnItems } = yield* store.getThreadRecords(threadId, [
          "messages",
          "turnItems",
        ]);
        const files = turnItems.find((item) => item.type === "user_message")!.attachments;
        expect(files).toEqual(messages[0]!.attachments);
        const item = turnItems.find((item) => item.type === "dynamic_tool")!;
        const output = item.output as {
          publishedFile: { delivery?: { state: string }; sourcePath?: string; fileRef?: unknown };
        };
        expect(output.publishedFile.sourcePath).toBe(
          output.publishedFile.delivery ? "/trusted/work.pdf" : undefined,
        );
        return [files[0]!, output.publishedFile];
      });
      yield* updateDeliveries();
      const before = yield* read;
      expect(before.map((file) => file.delivery?.state)).toEqual(
        initial === "pending" ? ["pending", "pending"] : [undefined, undefined],
      );
      expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(2);
      phase = "missing";
      yield* updateDeliveries();
      expect(yield* read).toEqual(before);
      expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(2);
      phase = "online";
      yield* updateDeliveries();
      expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(0);
      if (mode === "enabled") {
        for (const file of yield* read) {
          expect(file.delivery?.state).toBe("confirmed");
          expect(file.fileRef).toMatchObject({
            itemId: "doc",
            revisionId: "r1",
            delivery: "confirmed",
          });
        }
        expect(writes.map((url) => url.searchParams.get("messageId")).sort()).toEqual([
          "original",
          messageId,
        ]);
      } else {
        for (const file of yield* read) {
          expect(file.delivery).toBeUndefined();
          expect(file.fileRef).toBeUndefined();
        }
        expect(writes).toHaveLength(0);
      }
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(HostFileService, () =>
        phase === "missing" ? undefined : { url: "http://127.0.0.1:1234", token: "test" },
      ),
      Effect.provideService(FetchHttpClient.Fetch, bridge),
    );
  });
}

it.effect(
  "only sends committed files, resumes pending deliveries and updates both transcript records",
  () => {
    const writes: URL[] = [];
    const states = new Map<string, unknown>();
    const bridge: typeof fetch = async (input, init) => {
      const url = new URL(String(input));
      if (url.pathname === "/files/deliveries") return Response.json({ enabled: true });
      const operationId = url.pathname.split("/").at(-1)!;
      if (init?.method === "PUT") {
        await new Response(init.body).arrayBuffer();
        writes.push(url);
        states.set(
          operationId,
          url.searchParams.get("mime") === "image/png"
            ? { operationId, state: "failed", reason: "refused" }
            : { operationId, state: "pending", sent: 1 },
        );
      }
      return states.has(operationId)
        ? Response.json(states.get(operationId))
        : Response.json({}, { status: 404 });
    };
    return Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const orchestrator = yield* OrchestratorV2;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const { threadId, messageId, created } = yield* createThread;
      const fs = yield* FileSystem.FileSystem;
      const { attachmentsDir } = yield* ServerConfig;
      yield* fs.makeDirectory(attachmentsDir, { recursive: true });
      const reuse = { itemId: "doc", revisionId: "original" };
      const doc = {
        type: "file" as const,
        name: "doc.pdf",
        mimeType: "application/pdf",
        id: ChatAttachmentId.make(createAttachmentId(threadId, "pdf")!),
        sizeBytes: 4,
        reuse,
      };
      const photo = {
        type: "image" as const,
        name: "photo.png",
        mimeType: "image/png",
        id: ChatAttachmentId.make(createAttachmentId(threadId)!),
        sizeBytes: 4,
      };
      yield* fs.writeFileString(`${attachmentsDir}/${doc.id}.pdf`, "data");
      yield* fs.writeFileString(`${attachmentsDir}/${photo.id}.png`, "data");
      yield* updateDeliveries();
      expect(writes).toHaveLength(0);
      const command = {
        ...created,
        type: "message.dispatch",
        commandId: CommandId.make("dispatch"),
        messageId,
        text: "attachments",
        attachments: [
          doc,
          photo,
          { ...photo, id: ChatAttachmentId.make(createAttachmentId(threadId)!), forwarded: true },
        ],
        dispatchMode: { type: "defer_start" },
      } as const;
      yield* orchestrator.dispatch(command);
      yield* orchestrator.dispatch(command);
      yield* updateDeliveries();
      const read = store.getThreadRecords(threadId, ["messages", "turnItems"]);
      const pending = yield* read;
      expect(writes).toHaveLength(2);
      const params = writes.find((url) => url.searchParams.get("name") === doc.name)!.searchParams;
      expect(params.get("messageId")).toBe(messageId);
      expect(params.get("reuseItemId")).toBe(reuse.itemId);
      expect(params.get("reuseRevisionId")).toBe(reuse.revisionId);
      expect(pending.messages[0]?.attachments).toMatchObject([
        { delivery: { state: "pending", sent: 1 } },
        { delivery: { state: "failed", reason: "refused" } },
        { forwarded: true },
      ]);
      const operationId = operationFor(threadId, doc.id);
      const fileRef = {
        version: 1,
        spaceId: "space",
        origin: "file",
        delivery: "confirmed",
        ...reuse,
        currentRevisionId: "newer",
      };
      states.set(operationId, { operationId, state: "confirmed", fileRef });
      yield* updateDeliveries();
      const confirmed = yield* read;
      expect(confirmed.messages[0]?.attachments[0]).toMatchObject({
        fileRef,
        delivery: { state: "confirmed" },
      });
      expect(confirmed.messages[0]?.attachments[0]).not.toHaveProperty("reuse");
      expect(confirmed.turnItems.find((item) => item.type === "user_message")?.attachments).toEqual(
        confirmed.messages[0]?.attachments,
      );
      expect(writes).toHaveLength(2);
      expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(0);

      const { op, itemId } = yield* publish(threadId, true);
      states.set(op, { operationId: op, state: "confirmed", fileRef });
      yield* updateDeliveries();
      expect(yield* store.getTurnItem({ threadId, itemId })).toMatchObject({
        output: { publishedFile: { fileRef, sourcePath: "/trusted/work.pdf" } },
      });
      expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(0);
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(HostFileService, () => ({
        url: "http://127.0.0.1:1234",
        token: "test",
      })),
      Effect.provideService(FetchHttpClient.Fetch, bridge),
    );
  },
);

it.effect(
  "resumes archived history without editing messages or redelivering refused versions",
  () => {
    let phase = 0;
    const accepted = new Map<string, unknown>();
    const writes: URLSearchParams[] = [];
    const bridge: typeof fetch = async (input, init) => {
      const url = new URL(String(input));
      if (url.pathname === "/files/deliveries")
        return Response.json({ enabled: true, ...(phase && { history: true }) });
      if (phase === 2) throw new Error("offline");
      const operationId = url.pathname.split("/").at(-1)!;
      if (accepted.has(operationId)) return Response.json(accepted.get(operationId));
      if (init?.method !== "PUT") return new Response(null, { status: 404 });
      await new Response(init.body).arrayBuffer();
      writes.push(url.searchParams);
      const revisionId = "r" + writes.length;
      const result = {
        operationId,
        state: "confirmed",
        fileRef: {
          version: 1,
          spaceId: "personal",
          origin: "file",
          delivery: "confirmed",
          itemId: url.searchParams.get("itemId") ?? "doc" + revisionId,
          revisionId,
          currentRevisionId: revisionId,
        },
      };
      accepted.set(operationId, result);
      if (phase === 1) {
        phase = 2;
        throw new Error("lost acknowledgement");
      }
      return Response.json(result);
    };
    return Effect.gen(function* () {
      const { threadId, messageId, created } = yield* createThread;
      const fs = yield* FileSystem.FileSystem;
      const { attachmentsDir, stateDir } = yield* ServerConfig;
      const sql = yield* SqlClient.SqlClient;
      const store = yield* ProjectionStore.ProjectionStoreV2;
      const doc = () => ({
        type: "file" as const,
        id: ChatAttachmentId.make(createAttachmentId(threadId, "pdf")!),
        name: "a/b.pdf",
        mimeType: "application/pdf",
        sizeBytes: 4,
      });
      const pdf = doc(),
        lost = doc(),
        denied = doc(),
        removed = doc(),
        forwarded = doc();
      yield* (yield* OrchestratorV2).dispatch({
        ...created,
        type: "message.dispatch",
        commandId: CommandId.make("send"),
        messageId,
        text: "https://example.org/other.pdf",
        attachments: [pdf, lost, denied, removed, { ...forwarded, forwarded: true }],
        dispatchMode: { type: "defer_start" },
      });
      const published = yield* publish(threadId, false);
      yield* fs.makeDirectory(attachmentsDir, { recursive: true });
      for (const id of [pdf.id, denied.id, removed.id, forwarded.id, published.id])
        yield* fs.writeFileString(attachmentsDir + "/" + id + ".pdf", "data");
      const pages = [1, 2, 3].map(() => ({
        attachmentId: createAttachmentId(threadId, "html")!,
        bootstrapStart: 0,
        bootstrapLength: 1,
      }));
      for (const page of [pages[0]!, pages[2]!])
        yield* fs.writeFileString(attachmentsDir + "/" + page.attachmentId + ".html", "page");
      yield* fs.makeDirectory(stateDir + "/html-versions", { recursive: true });
      yield* fs.writeFileString(
        stateDir +
          "/html-versions/" +
          createDeterministicAttachmentId(threadId, threadId) +
          ".json",
        JSON.stringify({ threadId, files: [pages] }),
      );
      yield* sql`UPDATE orchestration_v2_projection_threads SET archived_at=updated_at`;
      yield* sql`DELETE FROM file_delivery_items`;
      const read = store.getThreadRecords(threadId, ["messages", "turnItems"]);
      const original = yield* read;
      for (const [file, reason] of [
        [denied, "access"],
        [removed, "deleted"],
      ] as const) {
        const operationId = operationFor(threadId, file.id);
        accepted.set(operationId, { operationId, state: "failed", reason });
      }
      yield* importHistory(0);
      expect(writes).toHaveLength(0);
      phase = 1;
      yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json=json_set(payload_json,'$.ownerSubject','other')`;
      yield* importHistory(1);
      expect(writes).toHaveLength(0);
      yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json=json_remove(payload_json,'$.ownerSubject')`;
      yield* importHistory(1);
      expect(writes).toHaveLength(1);
      yield* importHistory(70000);
      expect(writes).toHaveLength(1);
      phase = 3;
      yield* importHistory(140000);
      const counts = sql`SELECT imported,pending,unavailable,excluded FROM file_history_2`;
      expect(yield* counts).toEqual([{ imported: 3, pending: 1, unavailable: 2, excluded: 2 }]);
      expect(writes).toHaveLength(3);
      // Rebuild progress after restart. The middle copy is now available.
      yield* sql`DELETE FROM file_history_2`;
      yield* fs.writeFileString(attachmentsDir + "/" + pages[1]!.attachmentId + ".html", "middle");
      yield* importHistory(150000);
      expect(writes.map((q) => q.get("attachmentId"))).toEqual([
        pdf.id,
        published.id,
        ...pages.map((p) => p.attachmentId),
      ]);
      expect(writes[0]!.get("history")).toBe("1");
      expect(writes[0]!.get("name")).toBe("a b.pdf");
      expect(writes[0]!.get("messageId")).toBe(messageId);
      expect(writes[3]!.get("baseRevisionId")).toBe("r3");
      expect(writes[4]!.get("baseRevisionId")).toBe("r4");
      expect(writes.slice(3).map((q) => q.get("itemId"))).toEqual(["docr3", "docr3"]);
      expect(accepted.get(operationFor(threadId, pages[2]!.attachmentId))).toMatchObject({
        fileRef: { itemId: "docr3", currentRevisionId: "r5" },
      });
      yield* fs.writeFileString(attachmentsDir + "/" + lost.id + ".pdf", "data");
      yield* importHistory(4000000);
      expect(yield* counts).toEqual([{ imported: 6, pending: 0, unavailable: 0, excluded: 2 }]);
      expect(writes).toHaveLength(6);
      expect(yield* read).toEqual(original);
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(HostFileService, () => ({
        url: "http://127.0.0.1:1234",
        token: "test",
      })),
      Effect.provideService(FetchHttpClient.Fetch, bridge),
    );
  },
);

it.effect("files imported earlier get the day of their message and the title of their page", () => {
  let describes = false;
  const day = "2026-10-03T08:00:00.000Z";
  const imported = "2027-01-01T11:20:00.000Z";
  const known = new Map<string, { name: string; createdAt: string }>();
  const patches: Array<Record<string, string>> = [];
  const bridge: typeof fetch = async (input, init) => {
    const url = new URL(String(input));
    if (url.pathname === "/files/deliveries")
      return Response.json({ enabled: true, history: true, ...(describes && { describes }) });
    const operationId = url.pathname.split("/").at(-1)!;
    const query = Object.fromEntries(url.searchParams);
    if (init?.method === "PUT") {
      await new Response(init.body).arrayBuffer();
      known.set(operationId, { name: query.name!, createdAt: imported });
    }
    if (init?.method === "PATCH") {
      patches.push(query);
      known.set(operationId, { ...known.get(operationId)!, ...query });
    }
    const entry = known.get(operationId);
    if (!entry) return new Response(null, { status: 404 });
    return Response.json({
      operationId,
      state: "confirmed",
      fileRef: {
        version: 1,
        spaceId: "personal",
        origin: "file",
        delivery: "confirmed",
        itemId: operationId,
        revisionId: "r1",
        currentRevisionId: "r1",
      },
      ...(describes && entry),
    });
  };
  return Effect.gen(function* () {
    const { threadId, messageId, created } = yield* createThread;
    const fs = yield* FileSystem.FileSystem;
    const { attachmentsDir, stateDir } = yield* ServerConfig;
    const sql = yield* SqlClient.SqlClient;
    const photo = {
      type: "file" as const,
      id: ChatAttachmentId.make(createAttachmentId(threadId, "pdf")!),
      name: "scan.pdf",
      mimeType: "application/pdf",
      sizeBytes: 4,
    };
    yield* (yield* OrchestratorV2).dispatch({
      ...created,
      type: "message.dispatch",
      commandId: CommandId.make("send"),
      messageId,
      text: "Scan",
      attachments: [photo],
      dispatchMode: { type: "defer_start" },
    });
    const { itemId } = yield* publish(threadId, false);
    const page = createAttachmentId(threadId, "html")!;
    yield* fs.makeDirectory(attachmentsDir, { recursive: true });
    yield* fs.writeFileString(attachmentsDir + "/" + photo.id + ".pdf", "data");
    yield* fs.writeFileString(attachmentsDir + "/" + page + ".html", "page");
    yield* fs.makeDirectory(stateDir + "/html-versions", { recursive: true });
    yield* fs.writeFileString(
      `${stateDir}/html-versions/${createDeterministicAttachmentId(threadId, threadId)}.json`,
      JSON.stringify({
        threadId,
        files: [[{ attachmentId: page, bootstrapStart: 0, bootstrapLength: 1 }]],
      }),
    );
    // The page's own result is the only place that has its title.
    const result = JSON.stringify({
      htmlRender: { attachmentId: page, title: "Wiata", height: 300 },
    });
    yield* sql`UPDATE orchestration_v2_projection_turn_items SET payload_json=json_set(payload_json,
      '$.toolName','html_render','$.completedAt',${day},'$.output',json(${result})) WHERE turn_item_id=${itemId}`;
    yield* sql`UPDATE orchestration_v2_projection_messages SET created_at=${day}`;
    // Before this, the same page arrived without a title and on the day of the import.
    known.set(operationFor(threadId, page), { name: "HTML.html", createdAt: imported });
    yield* importHistory(1);
    expect(patches).toEqual([]);
    describes = true;
    yield* importHistory(2);
    expect(patches).toHaveLength(2);
    expect(known.get(operationFor(threadId, photo.id))).toEqual({
      name: "scan.pdf",
      createdAt: day,
    });
    expect(known.get(operationFor(threadId, page))).toEqual({ name: "Wiata.html", createdAt: day });
    yield* sql`DELETE FROM file_history_2_described`;
    yield* importHistory(3);
    expect(patches).toHaveLength(2);
  }).pipe(
    Effect.provide(layer),
    Effect.provideService(HostFileService, () => ({
      url: "http://127.0.0.1:1234",
      token: "test",
    })),
    Effect.provideService(FetchHttpClient.Fetch, bridge),
  );
});

it.effect(
  "imports publications from before the version indexes, and nothing else they name",
  () => {
    const day = "2026-12-12T08:00:00.000Z";
    const writes: Array<Record<string, string>> = [];
    const accepted = new Map<string, unknown>();
    const bridge: typeof fetch = async (input, init) => {
      const url = new URL(String(input));
      if (url.pathname === "/files/deliveries")
        return Response.json({ enabled: true, history: true });
      const operationId = url.pathname.split("/").at(-1)!;
      if (init?.method === "PUT") {
        await new Response(init.body).arrayBuffer();
        writes.push(Object.fromEntries(url.searchParams));
        accepted.set(operationId, {
          operationId,
          state: "confirmed",
          fileRef: {
            version: 1,
            spaceId: "personal",
            origin: "file",
            delivery: "confirmed",
            itemId: operationId,
            revisionId: "r1",
            currentRevisionId: "r1",
          },
        });
      }
      const answer = accepted.get(operationId);
      return answer ? Response.json(answer) : new Response(null, { status: 404 });
    };
    return Effect.gen(function* () {
      const { threadId, messageId, created } = yield* createThread;
      const fs = yield* FileSystem.FileSystem;
      const { attachmentsDir } = yield* ServerConfig;
      const sql = yield* SqlClient.SqlClient;
      const sent = {
        type: "file" as const,
        id: ChatAttachmentId.make(createAttachmentId(threadId, "pdf")!),
        name: "guest.pdf",
        mimeType: "application/pdf",
        sizeBytes: 4,
      };
      yield* (yield* OrchestratorV2).dispatch({
        ...created,
        type: "message.dispatch",
        commandId: CommandId.make("send"),
        messageId,
        text: "From somebody else",
        attachments: [sent],
        dispatchMode: { type: "defer_start" },
      });
      yield* sql`UPDATE orchestration_v2_projection_messages SET payload_json=json_set(payload_json,'$.senderSubject','guest')`;
      const { itemId } = yield* publish(threadId, false);
      yield* fs.remove((yield* ServerConfig).stateDir + "/attachment-versions", {
        recursive: true,
      });
      const report = createAttachmentId(threadId, "pdf")!;
      const page = createAttachmentId(threadId, "html")!;
      const source = createAttachmentId(ThreadId.make("source"), "pdf")!;
      const indexed = createAttachmentId(threadId, "pdf")!;
      yield* fs.makeDirectory(attachmentsDir, { recursive: true });
      for (const id of [sent.id, report, source, indexed])
        yield* fs.writeFileString(`${attachmentsDir}/${id}.pdf`, "data");
      yield* fs.writeFileString(`${attachmentsDir}/${page}.html`, "page");
      const file = (id: string) => ({
        publishedFile: { id, name: "report.pdf", mimeType: "application/pdf", sizeBytes: 4 },
      });
      const results = [
        ["seszat_attachment_publish", file(report)],
        ["html_render", { htmlRender: { attachmentId: page, title: "Wiata", height: 300 } }],
        ["seszat_attachment_publish", file(sent.id)],
        ["seszat_attachment_publish", file(source)],
        [
          "seszat_attachment_publish",
          { publishedFile: { ...file(indexed).publishedFile, fileId: indexed, version: 1 } },
        ],
        ["other_tool", file(indexed)],
      ] as const;
      for (const [n, [toolName, output]] of results.entries())
        yield* sql`INSERT INTO orchestration_v2_projection_turn_items
        (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
        SELECT ${"old-" + n}, thread_id, 'run', ${100 + n}, type, status, updated_at,
          json_set(payload_json, '$.toolName', ${toolName}, '$.completedAt', ${day},
            '$.output', json(${JSON.stringify(output)}))
        FROM orchestration_v2_projection_turn_items WHERE turn_item_id=${itemId}`;
      yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE turn_item_id=${itemId}`;
      yield* sql`INSERT INTO orchestration_v2_projection_runs
      (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES ('run', ${threadId}, 99, 'codex', 'completed', ${day},
        ${JSON.stringify({ userMessageId: messageId })})`;
      yield* importHistory(1);
      expect(writes.map((w) => [w.attachmentId, w.name, w.messageId]).sort()).toEqual(
        [
          [report, "report.pdf", messageId],
          [page, "Wiata.html", messageId],
        ].sort(),
      );
      // Nothing is sent twice, also when the local progress is gone.
      yield* sql`DELETE FROM file_history_2`;
      yield* importHistory(2);
      expect(writes).toHaveLength(2);
      expect(yield* sql`SELECT imported,pending,unavailable,excluded FROM file_history_2`).toEqual([
        { imported: 2, pending: 0, unavailable: 0, excluded: 0 },
      ]);
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(HostFileService, () => ({
        url: "http://127.0.0.1:1234",
        token: "test",
      })),
      Effect.provideService(FetchHttpClient.Fetch, bridge),
    );
  },
);

it.effect(
  "resumes a batch after restart, skips deleted threads and notices older client writes",
  () =>
    Effect.gen(function* () {
      yield* createThread;
      const sql = yield* SqlClient.SqlClient;
      yield* sql`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<33)
      INSERT INTO orchestration_v2_projection_threads
        (thread_id,title,default_provider,provider_instance_id,runtime_mode,interaction_mode,
         created_at,updated_at,deleted_at,payload_json)
      SELECT 'old-'||i,title,default_provider,provider_instance_id,runtime_mode,interaction_mode,
        created_at,updated_at,CASE WHEN i=33 THEN updated_at END,json_set(payload_json,'$.id','old-'||i)
      FROM orchestration_v2_projection_threads,n WHERE thread_id='files'`;
      expect(yield* importHistory(1)).toBe(true);
      expect(yield* sql`SELECT count(*) n FROM file_history_2`).toEqual([{ n: 32 }]);
      expect(yield* importHistory(2)).toBe(false);
      expect(yield* sql`SELECT count(*) n FROM file_history_2`).toEqual([{ n: 33 }]);
      expect(yield* sql`SELECT * FROM file_history_2 WHERE thread_id='old-33'`).toEqual([]);
      yield* sql`UPDATE orchestration_v2_projection_threads SET updated_at='2026-01-02T00:00:00Z' WHERE thread_id='old-4'`;
      yield* importHistory(70000);
      expect(yield* sql`SELECT thread_id FROM file_history_2 WHERE checked=70000`).toEqual([
        { thread_id: "old-4" },
      ]);
    }).pipe(
      Effect.provide(layer),
      Effect.provideService(HostFileService, () => ({
        url: "http://127.0.0.1:1234",
        token: "test",
      })),
      Effect.provideService(FetchHttpClient.Fetch, async () =>
        Response.json({ enabled: true, history: true }),
      ),
    ),
);

it.effect("retries one failed file on every record that shows it, also after a restart", () => {
  let online = true;
  let known = true;
  const states = new Map<string, unknown>();
  const retried: string[] = [];
  const writes: URL[] = [];
  const bridge: typeof fetch = async (input, init) => {
    if (!online) throw new Error("offline");
    const url = new URL(String(input));
    if (url.pathname === "/files/deliveries") return Response.json({ enabled: true });
    const [, , , operationId, again] = url.pathname.split("/");
    if (again) {
      expect(init?.method).toBe("POST");
      expect(new Headers(init?.headers).get("x-seszat-thread-id")).toBe("files");
      retried.push(operationId!);
      if (!known) return new Response(null, { status: 404 });
      states.set(operationId!, { operationId, state: "pending" });
    } else if (init?.method === "PUT") {
      await new Response(init.body).arrayBuffer();
      writes.push(url);
      states.set(operationId!, { operationId, state: "pending" });
    }
    return states.has(operationId!)
      ? Response.json(states.get(operationId!))
      : new Response(null, { status: 404 });
  };
  const fileRef = {
    version: 1,
    spaceId: "space",
    origin: "file",
    delivery: "confirmed",
    itemId: "doc",
    revisionId: "r1",
    currentRevisionId: "r1",
  };
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const sink = yield* EventSinkV2;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    const { threadId, messageId, created } = yield* createThread;
    const fs = yield* FileSystem.FileSystem;
    const { attachmentsDir, stateDir } = yield* ServerConfig;
    yield* fs.makeDirectory(attachmentsDir, { recursive: true });
    const failed = (id: string, reason = "refused") => ({
      operationId: operationFor(threadId, id),
      state: "failed" as const,
      reason,
    });
    const doc = (rest: object = {}) => {
      const id = ChatAttachmentId.make(createAttachmentId(threadId, "pdf")!);
      return {
        type: "file" as const,
        id,
        name: "doc.pdf",
        mimeType: "application/pdf",
        sizeBytes: 4,
        ...rest,
      };
    };
    const sent = doc({ reuse: { itemId: "doc", revisionId: "r1" }, forwarded: true });
    const other = doc();
    const answer = doc({ forwarded: true });
    const vanished = doc({ forwarded: true });
    yield* (yield* OrchestratorV2).dispatch({
      ...created,
      type: "message.dispatch",
      commandId: CommandId.make("send"),
      messageId,
      text: "docs",
      attachments: [sent, other],
      dispatchMode: { type: "defer_start" },
    });
    for (const file of [sent, other]) {
      yield* fs.writeFileString(`${attachmentsDir}/${file.id}.pdf`, "data");
      states.set(operationFor(threadId, file.id), failed(file.id));
    }
    yield* updateDeliveries();

    const published = yield* publish(threadId, true);
    states.set(published.op, failed(published.id));
    yield* updateDeliveries();
    const publication = (yield* store.getTurnItem({ threadId, itemId: published.itemId }))!;
    if (publication.type !== "dynamic_tool") throw new Error("unexpected item");
    const { output: _output, toolName: _tool, input: _input, ...base } = publication;
    const pageId = createAttachmentId(threadId, "html")!;
    yield* fs.makeDirectory(`${stateDir}/html-versions`, { recursive: true });
    yield* fs.writeFileString(
      `${stateDir}/html-versions/${createDeterministicAttachmentId(threadId, threadId)}.json`,
      JSON.stringify({
        threadId,
        files: [[{ attachmentId: pageId, bootstrapStart: 0, bootstrapLength: 1 }]],
      }),
    );
    const forgedId = createAttachmentId(threadId, "pdf")!;
    const items = {
      page: TurnItemId.make("page"),
      forged: TurnItemId.make("forged"),
      answer: TurnItemId.make("answer"),
    };
    const tool = (id: TurnItemId, toolName: string, output: object) => ({
      ...base,
      id,
      type: "dynamic_tool" as const,
      toolName,
      input: {},
      output,
    });
    const payloads = [
      tool(items.page, "html_render", {
        htmlRender: { attachmentId: pageId, title: "Page", height: 240, delivery: failed(pageId) },
      }),
      tool(items.forged, "seszat_attachment_publish", {
        publishedFile: {
          id: forgedId,
          name: "passwd",
          mimeType: "text/plain",
          sizeBytes: 1,
          sourcePath: "/etc/passwd",
          delivery: failed(forgedId),
        },
      }),
      {
        ...base,
        id: items.answer,
        type: "user_input_request" as const,
        requestId: RuntimeRequestId.make("request"),
        questions: [],
        questionAnswer: {
          requestId: "request",
          answers: {},
          attachmentsByQuestionId: {
            q: [{ ...answer, delivery: failed(answer.id) }],
            second: [{ ...vanished, delivery: failed(vanished.id) }],
          },
        },
      },
    ];
    for (const payload of payloads)
      yield* sink.write({
        events: [
          {
            id: EventId.make(`event-${payload.id}`),
            type: "turn-item.updated",
            threadId,
            occurredAt: yield* DateTime.now,
            payload: payload as never,
          },
        ],
      });
    expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(0);
    const show = Effect.gen(function* () {
      const { messages, turnItems } = yield* store.getThreadRecords(threadId, [
        "messages",
        "turnItems",
      ]);
      const attachments = messages[0]!.attachments;
      expect(turnItems.find((item) => item.type === "user_message")!.attachments).toEqual(
        attachments,
      );
      return { attachments, turnItems: JSON.stringify(turnItems) };
    });
    const retry = (id: string, thread = threadId) =>
      retryDelivery({ threadId: thread, operationId: operationFor(threadId, id) });

    // Nothing changes while the host is away.
    const before = yield* show;
    online = false;
    expect(yield* retry(sent.id).pipe(Effect.flip)).toMatchObject({ reason: "unavailable" });
    online = true;
    expect(yield* show).toEqual(before);
    for (const refused of [retry(forgedId), retry(sent.id, ThreadId.make("another"))])
      expect(yield* refused.pipe(Effect.flip)).toMatchObject({ reason: "not_found" });
    expect(retried).toEqual([]);

    expect(yield* retry(sent.id)).toEqual({ ok: true });
    expect(yield* retry(sent.id)).toEqual({ ok: true });
    expect(retried).toEqual([operationFor(threadId, sent.id)]);
    expect((yield* show).attachments).toMatchObject([
      { delivery: { state: "pending" } },
      { delivery: { state: "failed" } },
    ]);
    // Older servers discarded the selected revision after failure. Only the host can still know it.
    known = false;
    yield* fs.writeFileString(`${attachmentsDir}/${answer.id}.pdf`, "data");
    const refused = yield* retry(answer.id).pipe(Effect.result);
    yield* updateDeliveries();
    expect(writes).toHaveLength(0);
    expect(refused).toMatchObject({ failure: { reason: "not_retryable" } });
    expect(yield* store.getTurnItem({ threadId, itemId: items.answer })).toMatchObject({
      questionAnswer: { attachmentsByQuestionId: { q: [{ delivery: failed(answer.id) }] } },
    });
    expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(1);
    known = true;
    for (const id of [answer.id, published.id, pageId]) yield* retry(id);
    // The rows are all that a restarted server has.
    expect(yield* sql`SELECT item_id FROM file_delivery_items ORDER BY item_id`).toEqual(
      [messageId, items.answer, items.page, published.itemId]
        .sort()
        .map((item_id) => ({ item_id })),
    );
    for (const id of [sent.id, answer.id, published.id, pageId]) {
      const operationId = operationFor(threadId, id);
      states.set(operationId, { operationId, state: "confirmed", fileRef });
    }
    yield* updateDeliveries();
    expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(0);
    expect((yield* show).attachments).toMatchObject([
      { delivery: { state: "confirmed" }, fileRef },
      { delivery: { state: "failed" } },
    ]);
    expect(yield* store.getTurnItem({ threadId, itemId: items.answer })).toMatchObject({
      questionAnswer: { attachmentsByQuestionId: { q: [{ delivery: { state: "confirmed" } }] } },
    });
    expect(yield* store.getTurnItem({ threadId, itemId: items.page })).toMatchObject({
      output: { htmlRender: { delivery: { state: "confirmed" }, fileRef } },
    });
    expect(yield* store.getTurnItem({ threadId, itemId: published.itemId })).toMatchObject({
      output: { publishedFile: { fileRef, sourcePath: "/trusted/work.pdf" } },
    });
    expect(writes).toHaveLength(0);

    // Even an accepted retry can lose its host record before the worker reads it.
    yield* fs.writeFileString(`${attachmentsDir}/${vanished.id}.pdf`, "data");
    yield* retry(vanished.id);
    states.delete(operationFor(threadId, vanished.id));
    yield* updateDeliveries();
    expect(writes).toHaveLength(0);
    expect(yield* store.getTurnItem({ threadId, itemId: items.answer })).toMatchObject({
      questionAnswer: { attachmentsByQuestionId: { second: [{ delivery: { state: "failed" } }] } },
    });
    expect(yield* sql`SELECT * FROM file_delivery_items`).toHaveLength(0);

    // The host never took this one, so its retained copy is handed over again.
    known = false;
    states.delete(operationFor(threadId, other.id));
    yield* retry(other.id);
    yield* updateDeliveries();
    expect(writes.map((url) => url.searchParams.get("attachmentId"))).toEqual([other.id]);
    states.set(operationFor(threadId, other.id), failed(other.id, "conflict"));
    yield* updateDeliveries();
    expect(yield* retry(other.id).pipe(Effect.flip)).toMatchObject({ reason: "not_retryable" });
  }).pipe(
    Effect.provide(layer),
    Effect.provideService(HostFileService, () => ({ url: "http://127.0.0.1:1234", token: "test" })),
    Effect.provideService(FetchHttpClient.Fetch, bridge),
  );
});
