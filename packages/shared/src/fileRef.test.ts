import { describe, expect, it } from "vite-plus/test";
import type { FileRef } from "@seszat/contracts";

import { attachmentFileRef, htmlFileRef, legacyFileKey, legacyFileRef } from "./fileRef.ts";
import { htmlRenderReferencesEqual, readHtmlRenderReference } from "./htmlRender.ts";
import { compactDynamicToolOutput } from "./toolOutput.ts";

const fileRef: FileRef = {
  version: 1,
  spaceId: "s1",
  itemId: "doc1",
  revisionId: "r1",
  currentRevisionId: "r2",
  origin: "attachment",
  delivery: "confirmed",
};
const page = (attachmentId: string, chain: object = {}) =>
  readHtmlRenderReference({ attachmentId, title: "Report", height: 200, ...chain })!;

describe("file references", () => {
  it("keeps a stored reference and maps an older attachment without claiming delivery", () => {
    expect(attachmentFileRef("s1", { id: "a1", fileRef })).toBe(fileRef);
    expect(attachmentFileRef("s1", { id: "a1" })).toEqual({
      version: 1,
      spaceId: "s1",
      itemId: legacyFileKey("s1", "attachment", "a1"),
      revisionId: "a1",
      currentRevisionId: "a1",
      origin: "attachment",
      delivery: "unknown",
    });
  });

  it("keeps the original and the current revision through repeated tool compaction", () => {
    const first = {
      id: "a1",
      name: "list.pdf",
      mimeType: "application/pdf",
      sizeBytes: 4,
      fileId: "a1",
      version: 1,
    };
    const revision = { ...first, id: "a2", name: "final.pdf", revisionOf: "a1", version: 2 };
    const output = compactDynamicToolOutput(compactDynamicToolOutput({ publishedFile: revision }));
    expect(output?.publishedFile).toEqual(revision);
    const known = [first, output!.publishedFile!, { ...first, fileId: "b", id: "b" }];
    expect(attachmentFileRef("s1", first, known)).toMatchObject({
      itemId: attachmentFileRef("s1", revision).itemId,
      revisionId: "a1",
      currentRevisionId: "a2",
      delivery: "unknown",
    });
  });

  it("separates legacy keys by Space, origin and exact id", () => {
    const keys = [
      legacyFileKey("s1", "attachment", "a"),
      legacyFileKey("s2", "attachment", "a"),
      legacyFileKey("s1", "html", "a"),
      legacyFileKey("s1", "attachment", "A"),
      legacyFileKey('s1","attachment', "attachment", "a"),
    ];
    expect(new Set(keys).size).toBe(keys.length);
    expect(legacyFileRef({ spaceId: "s1", origin: "html", legacyId: "a" }).itemId).toBe(keys[2]);
  });

  it.each(["saved", "file"] as const)("keeps the catalog id of a %s item", (origin) => {
    expect(
      legacyFileRef({ spaceId: "s1", origin, legacyId: "doc 1", revisionId: "r1" }),
    ).toMatchObject({ spaceId: "s1", itemId: "doc 1", revisionId: "r1", delivery: "unknown" });
  });

  it("groups pages by their explicit chain only", () => {
    const first = page("h1", { fileId: "h1", version: 1 });
    const second = page("h2", { fileId: "h1", version: 2, revisionOf: "h1" });
    const twin = page("h3", { fileId: "h3", version: 1 });
    const unversioned = page("h4");
    const known = [first, second, twin, unversioned];
    const [a, b, c, d] = known.map((reference) => htmlFileRef("s1", reference, known));
    expect(a).toMatchObject({ revisionId: "h1", currentRevisionId: "h2", delivery: "unknown" });
    expect(b).toMatchObject({ itemId: a!.itemId, revisionId: "h2", currentRevisionId: "h2" });
    expect(c).toMatchObject({ revisionId: "h3", currentRevisionId: "h3" });
    expect(d).toMatchObject({ revisionId: "h4", currentRevisionId: "h4" });
    expect(new Set([a, c, d].map((ref) => ref!.itemId)).size).toBe(3);
  });

  it("reads the reference of a page and a published file, and drops an unreadable one", () => {
    const html = { ...fileRef, origin: "html" };
    const stored = page("h1", { fileRef: html });
    expect(htmlFileRef("s1", stored)).toEqual(html);
    expect(htmlRenderReferencesEqual(stored, page("h1", { fileRef: { ...html } }))).toBe(true);
    expect(htmlRenderReferencesEqual(stored, page("h1"))).toBe(false);
    expect(page("h1", { fileRef: { ...html, version: 2 } })).toEqual(page("h1"));

    const publishedFile = { id: "a1", name: "a.pdf", mimeType: "application/pdf", sizeBytes: 3 };
    const read = (ref: unknown) =>
      compactDynamicToolOutput({ publishedFile: { ...publishedFile, fileRef: ref } })
        ?.publishedFile;
    expect(read(fileRef)).toEqual({ ...publishedFile, fileRef });
    expect(read({ ...fileRef, spaceId: "" })).toEqual(publishedFile);
  });
});
