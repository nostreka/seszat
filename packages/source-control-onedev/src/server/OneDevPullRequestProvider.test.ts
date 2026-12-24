import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import { expect, it } from "vite-plus/test";

import { OneDevCli, type OneDevBuild } from "./OneDevCli.ts";
import { make } from "./OneDevPullRequestProvider.ts";

const build = (jobName: string, status: string): OneDevBuild => ({
  number: 1,
  jobName,
  status,
  url: "https://forge.example/project/~builds/1",
  submittedAt: Option.none(),
});

// A watch reads its initial CI state from the PR summary. Its first sweep skips old results.
it("reports OneDev checks that finish before a watch starts", async () => {
  const ref = { cwd: ".", repository: "project", host: "forge.example", number: 1 };
  let head: OneDevBuild[] = [];
  let merge: OneDevBuild[] = [];
  const cli = Layer.mock(OneDevCli)({
    getPullRequest: () =>
      Effect.succeed({
        number: ref.number,
        title: "Test",
        description: "",
        url: "https://forge.example/project/~pulls/1",
        baseRefName: "main",
        headRefName: "feature",
        state: "open",
        author: null,
        sourceProject: null,
        targetProject: null,
        createdAt: Option.none(),
        updatedAt: Option.none(),
        baseCommit: null,
        headCommit: "a".repeat(40),
        mergeStrategy: null,
      }),
    listCommitBuilds: () => Effect.succeed(head),
    getPullRequestBuilds: () => Effect.succeed(merge),
  });
  const provider = await Effect.runPromise(make.pipe(Effect.provide(cli)));
  const read = () => Effect.runPromise(provider.getChangeRequest(ref));

  merge = [build("verify", "SUCCESSFUL")];
  expect((await read()).checksState).toBe("passing");
  head = [build("lint", "RUNNING")];
  expect((await read()).checksState).toBe("pending");
  head = [build("lint", "FAILED")];
  expect((await read()).checksState).toBe("failing");
  head = [];
  merge = [];
  expect((await read()).checksState).toBeNull();
});
