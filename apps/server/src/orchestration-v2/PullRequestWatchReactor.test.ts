import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ProviderInstanceId,
  ThreadId,
  type PullRequestCheck,
  type PullRequestDetail,
  type PullRequestRef,
  type PullRequestSummary,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import * as PullRequestWatchService from "../pullRequest/PullRequestWatchService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as PullRequestWatchReactor from "./PullRequestWatchReactor.ts";

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const check = (status: PullRequestCheck["status"]): PullRequestCheck => ({
  name: "build",
  status,
  description: null,
  url: null,
});

// regression: a thread without a project could not watch a PR, and a watch ended at the merge
// before the base branch's CI had run
it.live("watches from a thread without a project until the merge commit's checks finish", () =>
  Effect.gen(function* () {
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    const refs: Array<PullRequestRef> = [];
    let state: "open" | "merged" = "open";
    let mergeChecks: ReadonlyArray<PullRequestCheck> = [check("pending")];
    const detail = () =>
      ({
        provider: "github",
        state,
        baseBranch: "main",
        headSha: "a".repeat(40),
        checks: [check("pending")],
        mergeability: "mergeable",
        capabilities: {},
        viewer: null,
        author: null,
        mergedAt: state === "merged" ? "2026-01-01T00:00:00.000Z" : null,
        ...(state === "merged" ? { mergeCommitSha: "b".repeat(40) } : {}),
      }) as unknown as PullRequestDetail;
    const layerPullRequests = Layer.mock(PullRequestService.PullRequestService)({
      summary: (ref) => {
        refs.push(ref);
        return Effect.succeed({
          provider: "github",
          state,
          checksState: "pending",
        } as unknown as PullRequestSummary);
      },
      detail: (ref) => {
        refs.push(ref);
        return Effect.succeed(detail());
      },
      activity: () =>
        Effect.succeed({
          comments: [],
          commentCount: 0,
          commentsTruncated: false,
          reviewThreads: [],
          commits: [],
        }),
      watchFingerprint: () => Effect.succeed(null),
      invalidate: () => Effect.void,
      changes: () => Effect.succeed(Stream.empty),
      pollsChecks: () => false,
      withSharedProjectReads: (effect) => effect,
      readsMergeCommitChecks: () => true,
      mergeCommitChecks: ({ mergeCommitSha }) =>
        Effect.succeed({ commitSha: mergeCommitSha!, checks: mergeChecks }),
    });

    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const watches = yield* PullRequestWatchService.PullRequestWatchService;
      const reactor = yield* PullRequestWatchReactor.PullRequestWatchReactor;
      const threadId = ThreadId.make("thread:watch");
      yield* orchestrator.dispatch({
        type: "thread.create",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make("command:create"),
        threadId,
        projectId: null,
        title: "Release",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        workspaceRoot: null,
        worktreePath: null,
      });
      const started = yield* watches.setWatching({
        threadId,
        target: { url: "https://github.com/nostreka/seszat/pull/7" },
        watching: true,
        until: "merge-checks",
      });
      assert.isTrue(started.watching);
      const watch = orchestrator
        .getThreadShell(threadId)
        .pipe(Effect.map((thread) => thread?.pullRequests?.[0]?.watch));
      const wakes = orchestrator
        .getThreadProjection(threadId)
        .pipe(Effect.map(({ messages }) => messages.filter((m) => m.role === "user")));

      yield* reactor.sweep;
      assert.isTrue((yield* watch)?.checksPending);

      state = "merged";
      yield* reactor.sweep;
      assert.isDefined(yield* watch);
      assert.lengthOf(yield* wakes, 0);

      mergeChecks = [check("success")];
      yield* reactor.sweep;
      assert.isUndefined(yield* watch);
      const [wake, ...others] = yield* wakes;
      assert.lengthOf(others, 0);
      assert.include(wake?.text, "was merged into main as bbbbbbb");
      assert.include(wake?.text, "All 1 check on the merge commit passed");
      assert.deepEqual(
        [...new Set(refs.map((ref) => `${ref.projectId} ${ref.host} ${ref.repository}`))],
        [`${PullRequestService.HOST_PULL_REQUESTS_PROJECT_ID} github.com nostreka/seszat`],
      );
    }).pipe(
      Effect.provide(
        Layer.mergeAll(PullRequestWatchService.layer, PullRequestWatchReactor.layer).pipe(
          Layer.provide(Layer.merge(layerPullRequests, NodeCrypto.layer)),
          Layer.provideMerge(
            ProviderReplayHarness.layerWithRegistry(
              { name: "pull-request-watch" },
              ProviderAdapterRegistry.layerFromAdapters([
                makeCapturingCodexAdapter(turns, { response: "Done", modelSelection }),
              ]),
              { managedFolders: scratchFolders },
            ),
          ),
        ),
      ),
    );
  }).pipe(Effect.scoped),
);
