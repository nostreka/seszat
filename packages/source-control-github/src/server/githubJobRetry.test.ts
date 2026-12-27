import { expect, it } from "vite-plus/test";
import * as Effect from "effect/Effect";
import { makeGitHubJobRetry } from "./GitHubPullRequestApi.ts";
import { GitHubApiNotFoundError, GitHubApiResponseError } from "./GitHubRequestPolicy.ts";

const host = "github.com";
const head = "a".repeat(40);
const root = "repos/example/project/actions";
const url = "https://github.com/example/project/actions/runs/42/job/19";

const a = { started_at: "2026-12-27T10:00:00Z", id: 19, name: "A", run_attempt: 1, head_sha: head };
const b = { ...a, id: 20, name: "B" };
const retriedA = { ...a, id: 21, run_attempt: 2, started_at: "2026-12-27T10:05:00Z" };
const retriedB = { ...b, id: 22, run_attempt: 2, started_at: "2026-12-27T10:05:00Z" };

type AttemptJob = Omit<typeof a, "started_at"> & { started_at: string | null };

function fixture(
  options: {
    first?: AttemptJob[];
    second?: AttemptJob[];
    job?: object;
    run?: object;
    response?: number;
    after?: object;
  } = {},
) {
  const posts: string[] = [];
  let reads = 0;
  const retry = makeGitHubJobRetry(({ path, method, operation }) =>
    Effect.suspend(() => {
      if (method === "POST") {
        posts.push(path);
        if (options.response)
          return Effect.fail(
            options.response === 404
              ? new GitHubApiNotFoundError({ host, operation })
              : new GitHubApiResponseError({ host, operation, status: options.response }),
          );
      }
      const jobs =
        path === root + "/runs/42/attempts/1/jobs?per_page=100"
          ? (options.first ?? [a, b])
          : path === root + "/runs/42/attempts/2/jobs?per_page=100"
            ? (options.second ?? [retriedA])
            : undefined;
      const body = jobs
        ? { total_count: jobs.length, jobs }
        : path === root + "/jobs/19"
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

it("preserves a 404 without consulting a concurrent retry", async () => {
  const f = fixture({ response: 404, after: { run_attempt: 2 } });
  await expect(f.execute()).rejects.toThrow("could not find");
  expect(f.reads()).toBe(1);
});

it("does not confirm A when only independent job B ran again", async () => {
  const f = fixture({
    response: 502,
    after: { run_attempt: 2 },
    second: [retriedB, { ...retriedA, started_at: a.started_at }],
  });
  await expect(f.execute()).rejects.toThrow("did not confirm");
  expect(f.posts).toHaveLength(1);
});

it("requires a unique match in both attempts on the same head", async () => {
  for (const options of [
    { first: [a, { ...b, name: "A" }] },
    { second: [retriedA, { ...retriedB, name: "A" }] },
    { first: [{ ...a, started_at: null }] },
    { second: [{ ...retriedA, started_at: null }] },
    { second: [{ ...retriedA, started_at: "" }] },
    { second: [{ ...retriedA, started_at: "2026-12-27T09:59:59Z" }] },
    { second: [retriedB] },
    { second: [] },
    { second: [a] },
    { second: [{ ...retriedA, head_sha: "old" }] },
  ]) {
    const f = fixture({ response: 502, after: { run_attempt: 2 }, ...options });
    await expect(f.execute()).rejects.toThrow("did not confirm");
    expect(f.posts).toHaveLength(1);
  }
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
