// oxlint-disable effecttsgo/node-builtin-import -- fixtures need FIFOs, sparse files and synchronous edits mid-capture
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  PROVIDER_SEND_TURN_MAX_IMAGE_BYTES,
} from "@seszat/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import { resolveAttachmentPath } from "../../../attachmentStore.ts";
import * as ServerConfig from "../../../config.ts";
import { claimPendingAttachments } from "../../../orchestration-v2/AttachmentClaims.ts";
import * as DocumentText from "../../../provider/DocumentText.ts";
import { capture } from "./capture.ts";

const layerTest = Layer.mergeAll(
  ServerConfig.layerTest(process.cwd(), { prefix: "seszat-capture-" }),
  Layer.succeed(
    DocumentText.DocumentText,
    DocumentText.DocumentText.of({ ensure: () => Effect.succeed(undefined) }),
  ),
).pipe(Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)));

const setup = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  // The system temp directory may itself be behind a symlink.
  const root = NodeFS.realpathSync(yield* fileSystem.makeTempDirectoryScoped());
  const write = (name: string, content: string | Uint8Array) => {
    const path = NodePath.join(root, name);
    NodeFS.writeFileSync(path, content);
    return path;
  };
  const stored = () =>
    NodeFS.existsSync(attachmentsDir) ? NodeFS.readdirSync(attachmentsDir) : [];
  return { attachmentsDir, fileSystem, root, write, stored };
});

it.layer(layerTest)("attachment capture", (it) => {
  it.effect("stores exact bytes as a pending upload that a thread can claim", () =>
    Effect.gen(function* () {
      const { attachmentsDir, write } = yield* setup;
      // Larger than one read chunk.
      const bytes = new Uint8Array(200_000).map((_, index) => index % 251);
      for (const [name, type, mimeType] of [
        ["report.pdf", "file", "application/pdf"],
        ["picture.PNG", "image", "image/png"],
        ["drawing.svg", "file", "image/svg+xml"],
        ["drawing.svgz", "file", "application/octet-stream"],
        ["Makefile", "file", "application/octet-stream"],
      ] as const) {
        const attachment = yield* capture(write(name, bytes));
        assert.deepInclude(attachment, { type, name, mimeType, sizeBytes: bytes.length });
        const path = resolveAttachmentPath({ attachmentsDir, attachment })!;
        assert.isTrue(NodeFS.readFileSync(path).equals(bytes));
        const claimed = yield* claimPendingAttachments({
          threadId: "thread-capture",
          attachments: [attachment],
        });
        assert.equal(claimed.attachments[0]?.name, name);
      }
    }).pipe(Effect.scoped),
  );

  it.effect("keeps the existing size limits", () =>
    Effect.gen(function* () {
      const { stored, write } = yield* setup;
      const image = write("large.png", "x");
      NodeFS.truncateSync(image, PROVIDER_SEND_TURN_MAX_IMAGE_BYTES + 1);
      assert.equal((yield* capture(image)).type, "file");

      const before = stored();
      const large = write("large.bin", "x");
      NodeFS.truncateSync(large, PROVIDER_SEND_TURN_MAX_FILE_BYTES + 1);
      assert.include((yield* Effect.flip(capture(large))).message, "larger than 50 MB");
      assert.include((yield* Effect.flip(capture(write("empty.txt", "")))).message, "empty");
      assert.deepEqual(stored(), before);
    }).pipe(Effect.scoped),
  );

  it.effect("refuses links, special files and relative or missing paths", () =>
    Effect.gen(function* () {
      const { root, stored, write } = yield* setup;
      const before = stored();
      const target = write("target.txt", "secret");
      const link = NodePath.join(root, "link.txt");
      NodeFS.symlinkSync(target, link);
      const linkedDirectory = NodePath.join(root, "linked");
      NodeFS.symlinkSync(root, linkedDirectory);
      const paths = [
        link,
        NodePath.join(linkedDirectory, "target.txt"),
        root,
        "target.txt",
        NodePath.join(root, "missing.txt"),
        `${target}\0`,
      ];
      if (process.platform !== "win32") {
        const fifo = NodePath.join(root, "fifo");
        NodeChildProcess.execFileSync("mkfifo", [fifo]);
        paths.push(fifo);
      }
      for (const path of paths) {
        assert.equal((yield* Effect.flip(capture(path))).code, "invalid_request");
      }
      assert.deepEqual(stored(), before);
    }).pipe(Effect.scoped),
  );

  for (const [change, edit] of [
    ["grows", (path: string) => NodeFS.appendFileSync(path, "more")],
    ["shrinks", (path: string) => NodeFS.truncateSync(path, 3)],
    ["is rewritten", (path: string) => NodeFS.writeFileSync(path, "changed!")],
    [
      "is replaced",
      (path: string) => {
        NodeFS.writeFileSync(`${path}.new`, "replaced");
        NodeFS.renameSync(`${path}.new`, path);
      },
    ],
  ] as const) {
    it.effect(`fails and leaves nothing behind when the source ${change}`, () =>
      Effect.gen(function* () {
        const { fileSystem, stored, write } = yield* setup;
        const before = stored();
        const path = write("source.txt", "original");
        // An old time keeps a same-size edit visible on coarse file system clocks.
        NodeFS.utimesSync(path, 1, 1);
        // The store makes its directory after the source is opened and before it is read.
        const editing = FileSystem.FileSystem.of({
          ...fileSystem,
          makeDirectory: (...args) =>
            Effect.sync(() => edit(path)).pipe(Effect.andThen(fileSystem.makeDirectory(...args))),
        });
        const error = yield* capture(path).pipe(
          Effect.provideService(FileSystem.FileSystem, editing),
          Effect.flip,
        );
        assert.include(error.message, "changed while it was being read");
        assert.deepEqual(stored(), before);
      }).pipe(Effect.scoped),
    );
  }

  it.effect("removes the stored copy when interrupted before returning it", () =>
    Effect.gen(function* () {
      const { stored, write } = yield* setup;
      const before = stored();
      const published = yield* Deferred.make<void>();
      const fiber = yield* capture(write("source.txt", "original")).pipe(
        Effect.provideService(
          DocumentText.DocumentText,
          DocumentText.DocumentText.of({
            ensure: () => Deferred.succeed(published, undefined).pipe(Effect.andThen(Effect.never)),
          }),
        ),
        Effect.forkChild,
      );
      // A capture that fails early must fail the test instead of leaving it waiting.
      yield* Effect.raceFirst(Deferred.await(published), Fiber.join(fiber));
      assert.isAbove(stored().length, before.length);
      yield* Fiber.interrupt(fiber);
      assert.deepEqual(stored(), before);
    }).pipe(Effect.scoped),
  );
});
