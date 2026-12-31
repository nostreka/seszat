import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { FetchHttpClient } from "effect/http";
import { HostFileService } from "./HostExtension.ts";
import { createAttachmentId } from "./attachmentStore.ts";
import { ServerConfig } from "./config.ts";
import { deliverFile, deliveryEnabled, operationFor } from "./fileDelivery.ts";
import { publications } from "./mcp/toolkits/attachment/publications.ts";

it.effect("disables delivery on a standalone server", () =>
  Effect.gen(function* () {
    expect(yield* deliveryEnabled({ threadId: ThreadId.make("local") })).toBe(false);
  }),
);

it.effect("restores a chain in order and starts fresh only for an absent retained copy", () => {
  const threadId = ThreadId.make("local");
  const ids = [1, 2, 3].map(() => createAttachmentId(threadId, "txt")!);
  const writes: URLSearchParams[] = [];
  let response = () => Response.json({}, { status: 404 });
  const bridge: typeof fetch = async (input, init) => {
    const url = new URL(String(input));
    if (url.pathname === "/files/deliveries") return Response.json({ enabled: true });
    const operationId = url.pathname.split("/").at(-1)!;
    if (init?.method !== "PUT")
      return operationId === operationFor(threadId, ids[0]!)
        ? response()
        : Response.json({}, { status: 404 });
    await new Response(init.body).arrayBuffer();
    writes.push(url.searchParams);
    const revisionId = `r${writes.length}`;
    return Response.json({
      operationId,
      state: "confirmed",
      fileRef: {
        version: 1,
        spaceId: "personal",
        origin: "file",
        delivery: "confirmed",
        itemId: "doc",
        revisionId,
        currentRevisionId: revisionId,
      },
    });
  };
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const { attachmentsDir } = yield* ServerConfig;
    yield* fs.makeDirectory(attachmentsDir, { recursive: true });
    for (const [i, id] of ids.entries()) {
      yield* fs.writeFileString(`${attachmentsDir}/${id}.txt`, "data");
      yield* (yield* publications(threadId)).append({
        fingerprint: id,
        scope: "report",
        messageId: i === 1 ? undefined : `msg${i}`,
        file: {
          id,
          fileId: ids[0]!,
          name: `${i}.txt`,
          mimeType: "text/plain",
          version: i + 1,
          sizeBytes: 4,
          revisionOf: ids[i - 1],
        },
      });
    }
    const index = yield* publications(threadId);
    const file = index.deliveryFile(index.entries[2]!);
    const caller = { threadId, messageId: "retry" };
    const send = deliverFile(caller, attachmentsDir, file);
    for (const reason of ["refused", "deleted", "access"]) {
      response = () =>
        Response.json({ operationId: operationFor(threadId, ids[0]!), state: "failed", reason });
      expect((yield* send)?.delivery.state).toBe("failed");
    }
    response = () => Response.json({}, { status: 403 });
    expect((yield* send)?.delivery.state).toBe("failed");
    response = () => Response.json({}, { status: 503 });
    expect((yield* send)?.delivery.state).toBe("pending");
    response = () => Response.json({}, { status: 404 });
    for (const revisionOf of [file.id, "../escape", createAttachmentId("other", "txt")!]) {
      const result = yield* deliverFile(caller, attachmentsDir, { ...file, revisionOf });
      expect(result?.delivery.state).toBe("failed");
    }
    expect(writes).toHaveLength(0);
    expect((yield* send)?.fileRef?.revisionId).toBe("r3");
    expect(writes.map((q) => [q.get("name"), q.get("messageId"), q.get("baseRevisionId")])).toEqual(
      [
        ["0.txt", "msg0", null],
        ["1.txt", null, "r1"],
        ["2.txt", "msg2", "r2"],
      ],
    );
    writes.length = 0;
    const original = `${attachmentsDir}/${ids[1]}.txt`;
    yield* fs.remove(original);
    yield* fs.symlink(`${attachmentsDir}/${ids[0]}.txt`, original);
    expect((yield* send)?.delivery.state).toBe("failed");
    expect(writes).toHaveLength(0);
    yield* fs.remove(original);
    expect((yield* send)?.delivery.state).toBe("confirmed");
    expect(writes).toHaveLength(1);
    expect(writes[0]!.get("name")).toBe("2.txt");
    expect(writes[0]!.has("itemId")).toBe(false);
  }).pipe(
    Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "seszat-history-" })),
    Effect.provide(NodeServices.layer),
    Effect.provideService(HostFileService, () => ({ url: "http://127.0.0.1:1234", token: "test" })),
    Effect.provideService(FetchHttpClient.Fetch, bridge),
  );
});

it.effect("accepts a regrouped attachment only for the selected revision", () => {
  const threadId = ThreadId.make("local");
  const id = createAttachmentId(threadId, "txt")!;
  const bridge: typeof fetch = async (input) => {
    const url = new URL(String(input));
    if (url.pathname === "/files/deliveries") return Response.json({ enabled: true });
    return Response.json({
      operationId: operationFor(threadId, id),
      state: "confirmed",
      fileRef: {
        version: 1,
        spaceId: "personal",
        origin: "file",
        delivery: "confirmed",
        itemId: "separated",
        revisionId: "selected",
        currentRevisionId: "newer",
      },
    });
  };
  return Effect.gen(function* () {
    const { attachmentsDir } = yield* ServerConfig;
    const send = (revisionId: string) =>
      deliverFile({ threadId }, attachmentsDir, {
        id,
        name: "note.txt",
        mimeType: "text/plain",
        reuse: { itemId: "original", revisionId },
      });
    expect((yield* send("selected"))?.fileRef?.itemId).toBe("separated");
    expect((yield* send("other"))?.delivery).toMatchObject({ state: "failed", reason: "invalid" });
  }).pipe(
    Effect.provide(ServerConfig.layerTest(process.cwd(), { prefix: "seszat-reuse-" })),
    Effect.provide(NodeServices.layer),
    Effect.provideService(HostFileService, () => ({ url: "http://127.0.0.1:1234", token: "test" })),
    Effect.provideService(FetchHttpClient.Fetch, bridge),
  );
});
