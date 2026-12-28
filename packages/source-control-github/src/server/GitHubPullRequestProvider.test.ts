import { expect, it } from "vite-plus/test";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as GitHubPullRequestApi from "./GitHubPullRequestApi.ts";
import * as GitHubPullRequestProvider from "./GitHubPullRequestProvider.ts";
import * as GitHubRequestPolicy from "./GitHubRequestPolicy.ts";

// regression: GitHub reports viewerCanUpdateBranch=false to the owner unless the repository always suggests updates
it("lets a writer of the head branch update it when GitHub does not suggest that", async () => {
  const actions = (canDeleteBranch: boolean, state: "open" | "closed" = "open") => {
    const viewerAccess = {
      autoMergeAllowed: false,
      canWrite: true,
      canDeleteBranch,
      canTriage: true,
      canUpdate: true,
      didAuthor: true,
    };
    return GitHubPullRequestProvider.make.pipe(
      Effect.flatMap((provider) =>
        provider.getViewerPermissions({
          cwd: "/repo",
          host: "github.com",
          repository: "example/project",
          number: 3,
          includeUpdateBranch: true,
        }),
      ),
      Effect.map((permissions) => permissions.actions),
      Effect.provide(
        Layer.mergeAll(
          Layer.mock(GitHubPullRequestApi.GitHubPullRequestApi)({
            getViewerAccess: () => Effect.succeed(viewerAccess),
            getPullRequestDetail: () =>
              Effect.succeed({
                state,
                viewerAccess,
                comparison: { behindBy: 2, viewerCanUpdate: false },
              } as never),
          }),
          Layer.mock(GitHubRequestPolicy.GitHubRequestPolicy)({
            withRepositoryAccount: (_, effect) => effect as never,
          }),
        ),
      ),
      Effect.scoped,
      Effect.runPromise,
    );
  };
  expect(await actions(true)).toContain("update-branch");
  expect(await actions(false)).not.toContain("update-branch");
  expect(await actions(true, "closed")).not.toContain("update-branch");
});
