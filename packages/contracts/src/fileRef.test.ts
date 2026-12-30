import { describe, expect, it } from "vite-plus/test";
import * as Schema from "effect/Schema";

import { ChatAttachment, ChatAttachmentInput } from "./chatAttachment.ts";
import { ExecutionEnvironmentCapabilities } from "./environment.ts";
import { readFileRef } from "./fileRef.ts";
import { OrchestrationV2Command } from "./orchestrationV2.ts";

// The example every client checks its own reader against.
const fileRef = {
  version: 1,
  spaceId: "s1",
  itemId: "doc1",
  revisionId: "r1",
  currentRevisionId: "r2",
  origin: "attachment",
  delivery: "confirmed",
};
const image = { type: "image", id: "a1", name: "a.png", mimeType: "image/png", sizeBytes: 3 };
const file = { type: "file", id: "a2", name: "a.pdf", mimeType: "application/pdf", sizeBytes: 3 };
const audio = { type: "audio", id: "a3", name: "a.ogg", mimeType: "audio/ogg", sizeBytes: 3 };

const decode = Schema.decodeUnknownSync(ChatAttachment);
const encode = Schema.encodeSync(ChatAttachment);

describe("fileRef", () => {
  it.each([image, file, audio])("reads $type attachments with and without one", (attachment) => {
    expect(decode(attachment)).toEqual(attachment);
    const current = { ...attachment, fileRef };
    expect(encode(decode(current))).toEqual(current);
    // The input shape is the one older clients read with.
    expect(Schema.decodeUnknownSync(ChatAttachmentInput)(current)).toEqual(attachment);
  });

  it("keeps the real size of a large file beside it", () => {
    const large = { ...file, sizeBytes: 60 * 1024 * 1024, fileRef };
    const wire = encode(decode({ ...large, sizeBytes: 1, fullSizeBytes: large.sizeBytes }));
    expect(wire).toMatchObject({ fullSizeBytes: large.sizeBytes, fileRef });
    expect(decode(wire)).toEqual(large);
  });

  it.each([
    null,
    "doc1",
    { ...fileRef, version: 2 },
    { ...fileRef, itemId: "" },
    { ...fileRef, revisionId: undefined },
    { ...fileRef, origin: "mail" },
    { ...fileRef, delivery: "sent" },
    { ...fileRef, projectId: "" },
  ])("falls back to the attachment alone for %j", (unreadable) => {
    expect(readFileRef(unreadable)).toBeUndefined();
    for (const attachment of [image, file, audio]) {
      expect(decode({ ...attachment, fileRef: unreadable })).toEqual(attachment);
    }
  });

  it("takes an optional project", () => {
    expect(readFileRef({ ...fileRef, projectId: "p1" })).toEqual({ ...fileRef, projectId: "p1" });
  });

  it("drops one a client sends in a command", () => {
    const command = Schema.decodeUnknownSync(OrchestrationV2Command)({
      type: "message.dispatch",
      commandId: "c1",
      threadId: "t1",
      messageId: "m1",
      text: "",
      attachments: [{ ...image, fileRef }],
      dispatchMode: { type: "defer_start" },
      createdBy: "user",
      creationSource: "web",
    });
    expect(command).toMatchObject({ attachments: [image] });
    expect(JSON.stringify(command)).not.toContain("fileRef");
  });

  it("keeps a selection apart from the status a client cannot set", () => {
    const reuse = { itemId: "doc1", revisionId: "r1" };
    const delivery = { operationId: "operation", state: "pending", sent: 1 };
    for (const attachment of [file, image]) {
      expect(
        Schema.decodeUnknownSync(ChatAttachmentInput)({ ...attachment, forwarded: true }),
      ).toMatchObject({ forwarded: true });
      const current = { ...attachment, reuse, delivery };
      expect(Schema.decodeUnknownSync(ChatAttachmentInput)({ ...current, fileRef })).toEqual({
        ...attachment,
        reuse,
      });
      expect(encode(decode(current))).toEqual(current);
    }
  });

  it("advertises its version, and an older server advertises none", () => {
    const capabilities = Schema.decodeUnknownSync(ExecutionEnvironmentCapabilities);
    expect(capabilities({ fileRefVersion: 1 }).fileRefVersion).toBe(1);
    expect(capabilities({}).fileRefVersion).toBeUndefined();
    expect(capabilities({ fileRefVersion: "x" }).fileRefVersion).toBeUndefined();
  });
});
