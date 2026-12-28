import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it, vi } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  LocationId,
  OrchestratorMcpThreadImportInput,
  type ProjectId,
  ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";

import { makeMcpTestBaseLayer } from "../../../testkit/McpToolkitSupport.ts";
import { PendingUploadOwners } from "../../assets/PendingUploadOwners.ts";
import { createPendingAttachmentId } from "../../attachmentStore.ts";
import { ServerConfig } from "../../config.ts";
import * as Locations from "../../conversationLocations/ConversationLocationStore.ts";
import { idleThreadProjection, liveThreadShell } from "../../mcp/McpToolAccess.testkit.ts";
import { EventSinkV2 } from "../../orchestration-v2/EventSink.ts";
import { importedMessageEvents } from "../../orchestration-v2/importedHistory.ts";
import { OwnerUsers, ownerScratchRoot } from "../../orchestration-v2/OwnerUsers.ts";
import { ThreadImportService } from "../../orchestration-v2/ThreadImportService.ts";
import { ThreadManagementService } from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../../processRunner.ts";
import { ManagedProjectFolders } from "../../project/ManagedProjectFolders.ts";
import * as Sources from "../../sourceRecording/SourceLocationStore.ts";
import { PeerForwarding } from "../PeerForwarding.ts";
import { PeerLinks } from "../PeerLinks.ts";
import { HandoffImport } from "./HandoffImport.ts";
import * as ThreadHandoff from "./ThreadHandoff.ts";

const mappedOwner = Layer.effect(
  OwnerUsers,
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const home = yield* fs.makeTempDirectoryScoped({ prefix: "handoff-owner-" });
    const owner = { user: "owner", home };
    const runner = yield* ProcessRunner.make();
    return OwnerUsers.of({
      configured: true,
      forOwner: (subject) =>
        Effect.succeed(subject == null ? owner : { user: "other", home: home + "/other" }),
      run: vi.fn<OwnerUsers["Service"]["run"]>((user, input) => {
        assert.strictEqual(user, owner);
        return runner.run({ ...input, cwd: "/" });
      }),
      claimFolder: (_, root, folder) => {
        assert.strictEqual(root, ownerScratchRoot(owner));
        return fs.makeDirectory(folder, { recursive: true }).pipe(Effect.orDie, Effect.as(true));
      },
      ensurePrivateFolder: () => Effect.die("unused"),
    });
  }),
).pipe(Layer.provide(NodeServices.layer));

it.effect.each(["server", "mapped owner"] as const)(
  "offers and moves a projectless conversation in the %s scratch folder",
  (account) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const folders = yield* ManagedProjectFolders;
      const sink = yield* EventSinkV2;
      const threads = yield* ThreadManagementService;
      const threadId = ThreadId.make("no-folder");
      const folder = Option.getOrThrow(
        yield* folders.folderForThread({ projectId: null, threadId, text: "notes" }),
      );
      yield* fs.makeDirectory(path.join(folder, "docs"));
      yield* fs.writeFileString(path.join(folder, "docs/notes.txt"), "keep");
      yield* fs.writeFile(path.join(folder, "docs/data.bin"), Uint8Array.of(0, 0xff, 0x80));
      const now = yield* DateTime.now;
      const message = {
        role: "user",
        text: "Compare offers",
        createdAt: DateTime.formatIso(now),
      } as const;
      const seed = (
        id: ThreadId,
        workspaceRoot: string,
        projectId: ProjectId | null = null,
        ownerSubject: string | null = null,
      ) =>
        sink.write({
          events: [
            {
              id: EventId.make(`seed:${id}`),
              type: "thread.created",
              threadId: id,
              occurredAt: now,
              payload: idleThreadProjection({
                ...liveThreadShell(id),
                ownerSubject,
                projectId,
                worktreePath: projectId === null ? null : workspaceRoot,
                workspaceRoot,
              }).thread,
            },
            ...importedMessageEvents({ prefix: "seed", threadId: id, index: 0, message }),
          ],
        });
      yield* seed(threadId, folder);
      const outside = ThreadId.make("outside");
      yield* seed(outside, yield* fs.makeTempDirectoryScoped());

      // Only the link is simulated. Feed the uploaded archive and import request to the receiver.
      const environmentId = EnvironmentId.make("other");
      const link = {
        environmentId,
        label: "Other",
        urls: [],
        access: "full-access",
        linkedAt: now,
        expiresAt: DateTime.add(now, { days: 1 }),
        lastReachedAt: now,
        lastError: null,
        status: "reachable",
      } as const;
      const { attachmentsDir } = yield* ServerConfig;
      yield* fs.makeDirectory(attachmentsDir, { recursive: true });
      const attachmentId = createPendingAttachmentId("tar");
      yield* (yield* PendingUploadOwners).record(attachmentId, "peer");
      const http = HttpClient.make((request) =>
        Effect.gen(function* () {
          if (request.body._tag !== "Uint8Array") return yield* Effect.die("Missing archive");
          yield* fs
            .writeFile(path.join(attachmentsDir, `${attachmentId}.tar`), request.body.body)
            .pipe(Effect.orDie);
          return HttpClientResponse.fromWeb(request, new Response(null, { status: 204 }));
        }),
      );
      const requests: OrchestratorMcpThreadImportInput[] = [];
      const moves = yield* Layer.build(ThreadHandoff.layer).pipe(
        Effect.map(Context.get(ThreadHandoff.ThreadHandoff)),
        Effect.provide(
          Layer.mock(PeerLinks)({
            list: Effect.succeed([link]),
            get: () => Effect.succeedSome(link),
            resolve: () =>
              Effect.succeed({
                link,
                url: "https://peer.invalid",
                token: "",
                capabilities: { repositoryIdentity: true },
              }),
          }),
        ),
        Effect.provide(
          Layer.mock(PeerForwarding)({
            call: (_, tool, __, args) => {
              if (tool.name === "t3_attachment_prepare_upload")
                return Effect.succeed({ attachmentId, relativeUrl: "/upload" } as never);
              assert.strictEqual(tool.name, "t3_thread_import");
              requests.push(Schema.decodeUnknownSync(OrchestratorMcpThreadImportInput)(args));
              return Effect.succeed({ threadId: "moved" } as never);
            },
          }),
        ),
        Effect.provideService(HttpClient.HttpClient, http),
      );
      assert.strictEqual((yield* moves.options(outside)).options[0]?.reasonCode, "no_commit");
      if (account === "mapped owner") {
        assert.notStrictEqual(path.dirname(folder), Option.getOrThrow(yield* folders.scratchRoot));
        const foreign = ThreadId.make("foreign");
        yield* seed(foreign, folder, null, "other");
        assert.isFalse((yield* moves.options(foreign)).scratch);
        const nested = ThreadId.make("nested");
        yield* fs.makeDirectory(path.join(folder, "nested"));
        yield* seed(nested, path.join(folder, "nested"));
        assert.isFalse((yield* moves.options(nested)).scratch);
      }
      assert.deepStrictEqual(yield* moves.options(threadId), {
        scratch: true,
        options: [{ environmentId, label: "Other", projectId: null, reason: null }],
      });
      assert.strictEqual((yield* moves.start({ threadId, environmentId })).state, "departed");
      assert.lengthOf(requests, 1);
      const input = requests[0]!;
      assert.strictEqual(input.scratch, attachmentId);
      assert.isUndefined(input.projectId);
      assert.deepStrictEqual(input.messages, [message]);
      const destination = yield* (yield* HandoffImport).destination(input, "peer");
      const importer = yield* ThreadImportService;
      const receive = importer.importThread({
        ...input,
        ...destination,
        runtimeMode: "full-access",
        interactionMode: "default",
        linkOrigin: { sessionId: "peer", label: "Source", access: link.access },
      });
      const result = yield* receive;
      const copy = yield* threads.getThreadShell(result.threadId);
      assert.strictEqual(copy?.projectId, null);
      assert.strictEqual(copy?.worktreePath, null);
      assert.notEqual(copy?.workspaceRoot, folder);
      assert.strictEqual(path.dirname(copy!.workspaceRoot!), path.dirname(folder));
      assert.strictEqual(
        yield* fs.readFileString(path.join(copy!.workspaceRoot!, "docs/notes.txt")),
        "keep",
      );
      assert.deepStrictEqual(
        [...(yield* fs.readFile(path.join(copy!.workspaceRoot!, "docs/data.bin")))],
        [0, 0xff, 0x80],
      );
      assert.deepStrictEqual(yield* receive, { ...result, created: false });
      if (account === "mapped owner") {
        const users = Option.getOrThrow(yield* Effect.serviceOption(OwnerUsers));
        assert.deepStrictEqual(
          vi.mocked(users.run).mock.calls.map(([, input]) => input.args.at(-2)),
          ["__pack-scratch", "__unpack-scratch"],
        );
      }
      assert.isTrue((yield* moves.options(result.threadId)).scratch);
      const legacy = ThreadId.make("old-scratch");
      yield* seed(legacy, folder, destination.projectId);
      assert.isTrue((yield* moves.options(legacy)).scratch);

      // Another checkout attached to a neutral conversation is outside the archive.
      const locationId = LocationId.make("attached");
      const at = DateTime.formatIso(now);
      const sources = yield* Sources.SourceLocationStore.pipe(Effect.provide(Sources.layer));
      yield* sources.register({
        location: {
          id: locationId,
          environmentId,
          cwd: folder,
          directoryIdentity: "other",
          kind: "directory",
          gitDirectory: null,
          gitCommonDirectory: null,
          gitCommonDirectoryIdentity: null,
          registeredAt: at,
        },
        health: {
          locationId,
          state: "not-git",
          checkedAt: at,
          error: null,
          hasCoverageGaps: false,
        },
      });
      const locations = yield* Locations.ConversationLocationStore.pipe(
        Effect.provide(Locations.layer),
      );
      yield* locations.preserveExistingBinding({
        id: CommandId.make("attach"),
        threadId: result.threadId,
        locationId,
        role: "working",
        projectId: null,
        baselineId: null,
        worktreePath: null,
        attachedAt: at,
        detachedAt: null,
      });
      assert.include(
        (yield* Effect.flip(moves.options(result.threadId))).message,
        "Attached working folders",
      );
      assert.include(
        (yield* Effect.flip(moves.start({ threadId: result.threadId, environmentId }))).message,
        "Attached working folders",
      );
      assert.lengthOf(requests, 1);
    }).pipe(
      Effect.scoped,
      Effect.provide(makeMcpTestBaseLayer({ name: "move-no-folder" })),
      Effect.provide(account === "mapped owner" ? mappedOwner : Layer.empty),
    ),
);
