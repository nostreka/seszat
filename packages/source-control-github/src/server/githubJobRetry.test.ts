import { expect, it } from "vite-plus/test";
import * as Effect from "effect/Effect";
import { makeGitHubJobRetry } from "./GitHubPullRequestApi.ts";
import { GitHubApiResponseError } from "./GitHubRequestPolicy.ts";

const host = "github.com";
const head = "a".repeat(40);
const root = "repos/example/project/actions";
const url = "https://github.com/example/project/actions/runs/42/job/19";

function fixture(options: { job?: object; run?: object; response?: number; after?: object } = {}) {
  const posts: string[] = [];
  let reads = 0;
  const retry = makeGitHubJobRetry(({ path, method, operation }) =>
    Effect.suspend(() => {
      if (method === "POST") {
        posts.push(path);
        if (options.response)
          return Effect.fail(
            new GitHubApiResponseError({ host, operation, status: options.response }),
          );
      }
      const body =
        path === root + "/jobs/19"
          ? {
              html_url: url,
              run_id: 42,
              run_attempt: 1,
              head_sha: head,
              conclusion: "failure",
              ...options.job,
            }
          : path === root + "/runs/42"
            ? {
                run_attempt: 1,
                head_sha: head,
                status: "completed",
                conclusion: "failure",
                ...options.run,
                ...(++reads > 1 ? options.after : {}),
              }
            : {};
      return Effect.succeed({
        status: 200,
        body: JSON.stringify(body),
        headers: {},
        truncated: false,
        invalidUtf8: false,
      });
    }),
  );
  return {
    posts,
    reads: () => reads,
    execute: () => Effect.runPromise(retry(host, root, "19", head, url)),
  };
}

it("submits only the selected job once even before GitHub reflects the retry", async () => {
  const f = fixture();
  const results = await Promise.allSettled([f.execute(), f.execute()]);
  expect(results.map((r) => r.status).sort()).toEqual(["fulfilled", "rejected"]);
  expect(f.posts).toEqual([root + "/jobs/19/rerun"]);
});

it("refuses a stale job, commit or workflow attempt before writing", async () => {
  for (const options of [
    { job: { html_url: "another" } },
    { job: { head_sha: "old" } },
    { job: { run_attempt: 2 } },
    { job: { conclusion: "success" } },
    { run: { status: "queued" } },
    { run: { head_sha: "old" } },
    { run: { run_attempt: 2 } },
  ]) {
    const f = fixture(options);
    await expect(f.execute()).rejects.toThrow();
    expect(f.posts).toEqual([]);
  }
});

it("keeps a GitHub refusal even when someone else retried", async () => {
  const f = fixture({ response: 403, after: { run_attempt: 2 } });
  await expect(f.execute()).rejects.toThrow("403");
  expect(f.reads()).toBe(1);
});

it("reads back an ambiguous response and never retries the POST", async () => {
  for (const after of [
    { run_attempt: 2 },
    { run_attempt: 1 },
    { run_attempt: 2, head_sha: "old" },
  ]) {
    const f = fixture({ response: 502, after });
    if (after.run_attempt === 2 && !after.head_sha) await f.execute();
    else await expect(f.execute()).rejects.toThrow("did not confirm");
    expect(f.reads()).toBe(2);
    await expect(f.execute()).rejects.toThrow();
    expect(f.posts).toHaveLength(1);
  }
});
