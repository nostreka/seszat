import { expect, it } from "vite-plus/test";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import {
  OrchestrationProjectShell,
  PullRequestActionInput,
  PullRequestDispatchReleaseInput,
  PullRequestReleaseStateInput,
  PullRequestRerunChecksInput,
  SourceControlProviderKind,
} from "@seszat/contracts";
import {
  PullRequestProviderError,
  type PullRequestProviderApi,
} from "@seszat/source-control-core/server/PullRequestProvider";
import * as SourceControlRateLimit from "@seszat/source-control-core/server/SourceControlRateLimit";
import * as PullRequestFilesViewed from "../persistence/PullRequestFilesViewed.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as PullRequestProviderRegistry from "./PullRequestProviderRegistry.ts";
import * as PullRequestReadCache from "./PullRequestReadCache.ts";
import * as PullRequestService from "./PullRequestService.ts";
import { confirmedGitHubMerge, selectGitHubRetry } from "./PullRequestService.ts";

const input = Schema.decodeUnknownSync(PullRequestRerunChecksInput)({
  projectId: "test",
  host: "github.com",
  repository: "example/project",
  number: 3,
  expectedAccountId: "12",
  expectedHeadSha: "a".repeat(40),
  expectedBaseBranch: "main",
  checkUrl: "https://github.com/example/project/actions/runs/42/job/19",
});
const check = { name: "test", url: input.checkUrl, status: "failure" as const, description: null };
const current = {
  state: "open" as const,
  isDraft: false,
  baseBranch: "main",
  headSha: input.expectedHeadSha,
  canRerunChecks: true,
  checks: [check, { ...check, url: "another" }],
};

it("requires an account, full revision and exact job rather than a display name", () => {
  for (const change of [
    { expectedAccountId: undefined },
    { expectedHeadSha: "abcdef" },
    { checkUrl: undefined },
    { host: undefined },
    { expectedBaseBranch: undefined },
  ]) {
    expect(Schema.is(PullRequestRerunChecksInput)({ ...input, ...change })).toBe(false);
  }
});
it("selects only the failed job for the verified writer and current PR", () => {
  expect(selectGitHubRetry(input, "12", current)).toBe(check);
  expect(selectGitHubRetry(input, "13", current)).toBeUndefined();
  for (const patch of [
    { canRerunChecks: false },
    { isDraft: true },
    { headSha: "old" },
    { baseBranch: "other" },
    { checks: [] },
    { checks: [check, check] },
    { checks: [{ ...check, status: "success" as const }] },
    { state: "closed" as const },
  ]) {
    expect(selectGitHubRetry(input, "12", { ...current, ...patch })).toBeUndefined();
  }
});

it("only confirms a lost merge response for the requested revision and base", () => {
  const merged = { state: "merged" as const, baseBranch: "main", headSha: input.expectedHeadSha };
  expect(confirmedGitHubMerge(input, merged)).toBe(true);
  for (const patch of [
    { state: "open" as const },
    { headSha: "other" },
    { baseBranch: "other" },
    { headSha: null },
  ]) {
    expect(confirmedGitHubMerge(input, { ...merged, ...patch })).toBe(false);
  }
});

const project = Schema.decodeUnknownSync(OrchestrationProjectShell)({
  id: "test",
  title: "Test",
  workspaceRoot: "/repo",
  repositoryIdentity: {
    canonicalKey: "github.com/example/project",
    locator: {
      source: "git-remote",
      remoteName: "origin",
      remoteUrl: "https://github.com/example/project.git",
    },
    provider: "github",
    owner: "example",
    name: "project",
  },
  defaultModelSelection: null,
  scripts: [],
  createdAt: "2026-12-27T10:00:00.000Z",
  updatedAt: "2026-12-27T10:00:00.000Z",
});

const serviceLayer = (github: PullRequestProviderApi) =>
  PullRequestService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.succeed(
          PullRequestProviderRegistry.PullRequestProviderRegistry,
          PullRequestProviderRegistry.fromProviders([github]),
        ),
        Layer.mock(ProjectService.ProjectService)({
          topologyRevision: Effect.succeed(1),
          getShell: () => Effect.succeed(Option.some(project)),
          listShells: () => Effect.succeed([project]),
        }),
        Layer.mock(RepositoryIdentityResolver.RepositoryIdentityResolver)({}),
        Layer.mock(SourceControlProviderRegistry.SourceControlProviderRegistry)({
          get: () => Effect.succeed({} as never),
        }),
        Layer.mock(PullRequestFilesViewed.PullRequestFilesViewedRepository)({}),
        Layer.mock(PullRequestReadCache.PullRequestReadCache)({ invalidate: () => Effect.void }),
        SourceControlRateLimit.layer,
        ServerSettings.layerTest(),
      ),
    ),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

function mergeWithLostReply(headAfter: string) {
  let state: "open" | "merged" = "open";
  let merges = 0;
  const summary = () => ({
    number: 3,
    title: "Change",
    url: "https://github.com/example/project/pull/3",
    state,
    headBranch: "change",
    baseBranch: "main",
    updatedAt: "2026-12-27T10:00:00Z",
    closedAt: null,
    mergedAt: state === "merged" ? "2026-12-27T10:00:00Z" : null,
    isDraft: false,
  });
  const github = {
    kind: "github",
    capabilities: { actions: ["merge"], mergeMethods: ["merge"] },
    getViewerPermissions: () => Effect.succeed({ actions: ["merge"] }),
    // Like GitHub's, this summary carries no head commit.
    getChangeRequestSummary: () => Effect.sync(summary),
    getChangeRequest: () =>
      Effect.sync(() => ({
        ...summary(),
        headSha: state === "merged" ? headAfter : input.expectedHeadSha,
      })),
    runAction: () =>
      Effect.suspend(() => {
        merges += 1;
        state = "merged";
        return Effect.fail(
          new PullRequestProviderError({
            provider: SourceControlProviderKind.make("github"),
            operation: "runAction",
            reason: "failed",
            detail: "The connection closed before GitHub replied.",
          }),
        );
      }),
  } as unknown as PullRequestProviderApi;
  const action = Schema.decodeUnknownSync(PullRequestActionInput)({
    projectId: "test",
    host: "github.com",
    repository: "example/project",
    number: 3,
    expectedAccountId: "12",
    expectedHeadSha: input.expectedHeadSha,
    expectedBaseBranch: "main",
    action: "merge",
    replyWithSummary: true,
  });
  return PullRequestService.PullRequestService.pipe(
    Effect.flatMap((service) => service.runAction(action)),
    Effect.result,
    Effect.map((result) => ({ result, merges })),
    Effect.provide(serviceLayer(github)),
    Effect.scoped,
    Effect.runPromise,
  );
}

// regression: GitHub's summary read has no head commit, so a landed merge was reported as failed
it("confirms a merge whose reply was lost, without sending it again", async () => {
  const { result, merges } = await mergeWithLostReply(input.expectedHeadSha);
  expect(result).toMatchObject({
    _tag: "Success",
    success: { state: "merged", headSha: input.expectedHeadSha },
  });
  expect(merges).toBe(1);
});
it("keeps the error when another commit was merged", async () => {
  const { result, merges } = await mergeWithLostReply("b".repeat(40));
  expect(result._tag).toBe("Failure");
  expect(merges).toBe(1);
});

it("follows and starts releases only as the named account in the named repository", async () => {
  const calls: string[] = [];
  const answer = (name: string, value: object) => () =>
    Effect.sync(() => {
      calls.push(name);
      return value;
    });
  const github = {
    kind: "github",
    capabilities: { actions: [], mergeMethods: [] },
    readsPublicHostWithoutCheckout: true,
    withVerifiedCredential: (_: unknown, use: (identity: object) => Effect.Effect<unknown>) =>
      use({ viewer: "kacper", accountId: "12", credentialFingerprint: "one" }),
    getReleaseOptions: answer("options", { runs: [], environments: [] }),
    getReleaseStatus: answer("status", { state: "published" }),
    dispatchRelease: answer("dispatch", { runId: 42 }),
  } as unknown as PullRequestProviderApi;
  const target = {
    projectId: "test",
    host: "github.com",
    repository: "example/project",
    expectedAccountId: "12",
    base: "main",
  };
  const followed = {
    ...target,
    mergeSha: "a".repeat(40),
    selection: { workflowId: 5, job: "publish", step: "Publish", asset: "app.zip" },
  };
  const started = { ...target, workflowId: 5, inputs: {}, expectedSha: "a".repeat(40) };
  const run = (input: object, pinned = true) =>
    PullRequestService.PullRequestService.pipe(
      Effect.flatMap((service) => {
        const call =
          "expectedSha" in input
            ? service.dispatchRelease(
                Schema.decodeUnknownSync(PullRequestDispatchReleaseInput)(input),
              )
            : service.releaseState(Schema.decodeUnknownSync(PullRequestReleaseStateInput)(input));
        return pinned
          ? service.withRoutingCredential(
              Schema.decodeUnknownSync(PullRequestReleaseStateInput)(input),
              call as Effect.Effect<object, PullRequestService.PullRequestError>,
            )
          : (call as Effect.Effect<object, PullRequestService.PullRequestError>);
      }),
      Effect.result,
      Effect.provide(serviceLayer(github)),
      Effect.scoped,
      Effect.runPromise,
    );

  expect(await run(target)).toMatchObject({ _tag: "Success", success: { runs: [] } });
  expect(await run(followed)).toMatchObject({ _tag: "Success", success: { state: "published" } });
  expect(await run(started)).toMatchObject({ _tag: "Success", success: { runId: 42 } });
  expect(calls).toEqual(["options", "status", "dispatch"]);
  for (const input of [target, followed, started]) {
    expect((await run({ ...input, expectedAccountId: "13" }))._tag).toBe("Failure");
    expect((await run({ ...input, host: "github.example.com" }))._tag).toBe("Failure");
    expect((await run(input, false))._tag).toBe("Failure");
  }
  // Half a request must not be answered as if it asked for the options.
  expect((await run({ ...target, mergeSha: "a".repeat(40) }))._tag).toBe("Failure");
  expect(calls).toHaveLength(3);
});
