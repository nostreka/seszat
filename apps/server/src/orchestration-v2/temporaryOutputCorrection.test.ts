import { assert, it } from "@effect/vitest";
import { CommandId, MessageId, ProviderInstanceId, RunId, ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import {
  correctionRequest,
  temporaryOutputWarning,
  trackTemporaryOutput,
} from "./temporaryOutputCorrection.ts";

const root = "/host/tmp/abc";
const answer = (text: string) =>
  ({ type: "assistant_message", status: "completed", streaming: false, text }) as const;

it("looks only at the settled answer and never reissues the correction", () => {
  const tracker = trackTemporaryOutput(MessageId.make("initial"))!;
  const draft = answer(`[report](${root}/report.txt)`);
  tracker.observe({ ...draft, streaming: true });
  tracker.observe({ ...draft, phase: "commentary" });
  tracker.observe({ ...draft, delivery: "async" });
  assert.isFalse(tracker.needsCorrection(root));
  tracker.observe(draft);
  tracker.observe(answer("No files."));
  assert.isFalse(tracker.needsCorrection(root));
  tracker.observe(answer(`[a](${root}/A%20B.pdf) [b](${root}/result.xlsx)`));
  assert.isTrue(tracker.needsCorrection(root));
  const request = correctionRequest(RunId.make("original"));
  assert.isUndefined(trackTemporaryOutput(request.messageId));
  assert.notInclude(request.detail, root);
});

it("ignores examples, code, other threads, traversal, private originals and web URLs", () => {
  const tracker = trackTemporaryOutput(MessageId.make("links"))!;
  for (const href of [
    "/home/user/private.pdf",
    `${root}2/other.pdf`,
    `${root}/code.ts`,
    `${root}/.private/report.txt`,
    `${root}/%2e%2e/out.pdf`,
    `https://example.org${root}/x.pdf`,
  ]) {
    tracker.observe(answer(`[ref](${href})`));
    assert.isFalse(tracker.needsCorrection(root), href);
  }
  tracker.observe(answer("```md\n[x](/host/tmp/abc/test.pdf)\n```"));
  assert.isFalse(tracker.needsCorrection(root));
});

it("a failed tool or a successful publication of a namesake leaves the link uncovered", () => {
  const tracker = trackTemporaryOutput(MessageId.make("publication"))!;
  const tool = {
    type: "dynamic_tool",
    status: "completed",
    toolName: "seszat_attachment_publish",
    input: { path: `${root}/a b.pdf` },
    output: {
      publishedFile: { id: "id", name: "a b.pdf", sizeBytes: 10, mimeType: "application/pdf" },
    },
  } as const;
  tracker.observe(answer(`[file](${root}/a%20b.pdf)`));
  tracker.observe({ ...tool, output: { isError: true } });
  tracker.observe({ ...tool, input: { path: `${root}/other/a b.pdf` } });
  assert.isTrue(tracker.needsCorrection(root));
  tracker.observe(tool);
  assert.isFalse(tracker.needsCorrection(root));
});

it.live(
  "commits a local warning and sends one follow-up even if the agent repeats the link",
  () =>
    Effect.gen(function* () {
      const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
      const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
      let response = "";
      const adapter = makeCapturingCodexAdapter(turns, {
        modelSelection,
        get response() {
          return response;
        },
        failStartTurn: (turn) =>
          Effect.sync(() => {
            response = `[file](${turn.runtimePolicy.cwd}/report.txt)`;
          }),
      });
      yield* Effect.gen(function* () {
        const o = yield* OrchestratorV2;
        const threadId = ThreadId.make("thread:temporary-output");
        yield* o.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId,
          createdBy: "user",
          creationSource: "web",
          projectId: null,
          title: "Output",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          workspaceRoot: null,
          worktreePath: null,
        });
        yield* o.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("send"),
          threadId,
          messageId: MessageId.make("request"),
          text: "Make a PDF",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        const projection = yield* o.getThreadProjection(threadId).pipe(
          Effect.filterOrFail(
            (p) => p.runs.length >= 2 && p.runs[1]?.status === "completed",
            () => "waiting" as const,
          ),
          Effect.retry({ times: 300, schedule: Schedule.spaced("25 millis") }),
        );
        const captured = yield* Ref.get(turns);
        assert.lengthOf(captured, 2);
        assert.include(captured[1]!.text, "seszat_attachment_publish");
        assert.include(captured[1]!.text, "publishTool");
        assert.include(captured[1]!.text, "html_render");
        assert.lengthOf(
          projection.turnItems.filter(
            (item) => item.type === "system_notice" && item.message === temporaryOutputWarning,
          ),
          1,
        );
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry(
            { name: "temporary-output" },
            ProviderAdapterRegistry.layerFromAdapters([adapter]),
            { managedFolders: scratchFolders, runContinuationWorker: true },
          ),
        ),
      );
    }).pipe(Effect.scoped),
  20000,
);
