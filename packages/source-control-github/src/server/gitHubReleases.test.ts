import { expect, it } from "vite-plus/test";
import * as Effect from "effect/Effect";
import {
  GitHubApiNotFoundError,
  GitHubApiRequestError,
  GitHubApiResponseError,
} from "./GitHubRequestPolicy.ts";
import type * as GitHubRest from "./GitHubRest.ts";
import {
  dispatchGitHubRelease,
  gitHubReleaseRepository,
  readGitHubReleaseOptions,
  readGitHubReleaseStatus,
} from "./gitHubReleases.ts";

const host = "github.com";
const A = "a".repeat(40);
const B = "b".repeat(40);
const C = "c".repeat(40);
const D = "d".repeat(40);
const OWN = "e".repeat(40);
const at = (minute: number, second = 0) => new Date(Date.UTC(2026, 11, 28, 10, minute, second));
const time = (minute: number, second = 0) => at(minute, second).toISOString().replace(".000Z", "Z");

const commit = (sha: string, message: string, parents = [D]) => ({
  sha,
  parents: parents.map((parent) => ({ sha: parent })),
  commit: { message, author: { date: time(0) } },
});
const compared = (...commits: object[]) => ({
  status: "ahead",
  total_commits: commits.length,
  commits,
});
const run = (id: number, sha: string, minute: number, change: object = {}) => ({
  id,
  workflow_id: 5,
  name: "Release",
  head_sha: sha,
  head_branch: "main",
  event: "push",
  status: "completed",
  conclusion: "success",
  created_at: time(minute),
  ...change,
});
const runs = (...list: object[]) => ({ total_count: list.length, workflow_runs: list });
const step = (name: string, minute: number, conclusion = "success") => ({
  name,
  conclusion,
  started_at: time(minute),
  completed_at: time(minute, 30),
});
const jobs = (...steps: object[]) => ({
  total_count: 1,
  jobs: [{ name: "publish", conclusion: "success", steps }],
});
const release = (id: number, tag: string, name: string, minute: number, change: object = {}) => ({
  id,
  tag_name: tag,
  draft: false,
  assets: [{ id: id * 10, name, state: "uploaded", created_at: time(minute, 10) }],
  ...change,
});
const ref = (sha: string, type = "commit") => ({ object: { sha, type } });

/** A was merged at 10:01 and its push run published v1.2.0 with one file at 10:03. */
const published = {
  [`commits/${A}/pulls`]: [
    {
      number: 7,
      title: "Add A",
      merged_at: time(1),
      merge_commit_sha: A,
      base: { ref: "main" },
    },
  ],
  [`git/commits/${A}`]: { message: "Add A (#7)", author: { date: time(1) }, parents: [{ sha: D }] },
  "pulls/7/commits": [commit(OWN, "Add A")],
  "actions/workflows/5/runs": runs(run(1, A, 1)),
  "actions/runs/1": run(1, A, 1),
  "actions/runs/1/jobs": jobs(step("Build", 2), step("Publish", 3)),
  releases: [release(9, "v1.2.0", "app-1.2.0.zip", 3)],
  "git/ref/tags/v1.2.0": ref(A),
  "git/ref/heads/main": ref(A),
};

function github(changes: Record<string, unknown>, failPost?: Error | object) {
  const answers: Record<string, unknown> = { ...published, ...changes };
  const sent: Array<{ path: string; body: unknown }> = [];
  const rest = ((input: GitHubRest.GitHubRestInput) =>
    Effect.suspend(() => {
      const { operation } = input;
      const key = input.path.replace("repos/example/project/", "").replace(/\?.*$/, "");
      if (input.method === "POST") sent.push({ path: key, body: input.body });
      if (input.method === "POST" && failPost !== undefined) return Effect.fail(failPost);
      const answer = answers[key];
      return answer === undefined
        ? Effect.fail(new GitHubApiNotFoundError({ host, operation }))
        : Effect.succeed({
            status: 200,
            body: typeof answer === "string" ? answer : JSON.stringify(answer),
            headers: {},
            truncated: false,
            invalidUtf8: false,
          });
    })) as GitHubRest.GitHubRest["Service"]["rest"];
  return {
    sent,
    repository: gitHubReleaseRepository(rest, {
      host,
      operation: "test",
      repository: "example/project",
    }),
  };
}

const status = (
  changes: Record<string, unknown> = {},
  options: { runId?: number; environment?: string; asset?: string } = {},
) =>
  Effect.runPromise(
    readGitHubReleaseStatus({
      ...github(changes).repository,
      base: "main",
      mergeSha: A,
      runId: options.runId,
      selection: {
        workflowId: 5,
        job: "publish",
        step: "Publish",
        asset: options.asset ?? "app-{version}.zip",
        ...(options.environment === undefined ? {} : { environment: options.environment }),
      },
    }),
  );

it("confirms the file that the chosen step published from the merge", async () => {
  expect(await status()).toEqual({
    state: "published",
    runId: 1,
    sha: A,
    assetId: 90,
    releaseId: 9,
  });
  // An annotated tag names the commit through another object.
  const annotated = { "git/ref/tags/v1.2.0": ref(C, "tag"), [`git/tags/${C}`]: ref(A) };
  expect((await status(annotated)).state).toBe("published");
  expect((await status({}, { asset: "other.zip" })).reason).toBe("asset-missing");
});

const later = {
  "actions/workflows/5/runs": runs(run(2, B, 10)),
  "actions/runs/2/jobs": jobs(step("Publish", 11)),
  releases: [release(9, "v1.3.0", "app-1.3.0.zip", 11)],
  "git/ref/tags/v1.3.0": ref(B),
  "git/ref/heads/main": ref(B),
};

it("counts a release built at B for A, and not one built before A", async () => {
  expect(await status({ ...later, [`compare/${A}...${B}`]: compared(commit(B, "Add B")) })).toEqual(
    {
      state: "published",
      runId: 2,
      sha: B,
      assetId: 90,
      releaseId: 9,
    },
  );
  const behind = { status: "behind", total_commits: 0, commits: [] };
  expect(
    await status({ ...later, "git/ref/heads/main": ref(A), [`compare/${A}...${B}`]: behind }),
  ).toEqual({ state: "missing", reason: "no-run", baseSha: A });
});

it("follows explicit reverts, also of a revert, and stops at an unclear one", async () => {
  const after = async (...commits: object[]) => {
    const { state, reason } = await status({
      ...later,
      [`compare/${A}...${B}`]: compared(...commits),
    });
    return [state, reason];
  };
  const revert = commit(C, `Revert "Add A (#7)"\n\nThis reverts commit ${A}.`);
  expect(await after(revert)).toEqual(["superseded", "reverted"]);
  expect(await after(commit(C, 'Revert "Add A" (#8)\n\nReverts example/project#7'))).toEqual([
    "superseded",
    "reverted",
  ]);
  expect(
    await after(revert, commit(B, `Reapply "Add A (#7)"\n\nThis reverts commit ${C}.`)),
  ).toEqual(["published", undefined]);
  expect(await after(commit(C, "Tidy\n\nReverts another/project#7"))).toEqual([
    "published",
    undefined,
  ]);
  expect(await after(commit(C, 'Revert "Add A"'))).toEqual(["unknown", "revert-unclear"]);
  // Reverting the merge of a revert may bring the change back.
  const merge = commit(D, "Merge pull request #8 from example/revert", [A, C]);
  expect(await after(revert, merge, commit(B, `Undo\n\nThis reverts commit ${D}.`))).toEqual([
    "unknown",
    "revert-unclear",
  ]);
});

it("keeps a release that went out before the change was reverted", async () => {
  const reverted = compared(commit(B, `Revert "Add A"\n\nThis reverts commit ${A}.`));
  const both = {
    "actions/workflows/5/runs": runs(run(2, B, 10), run(1, A, 1)),
    "git/ref/heads/main": ref(B),
    [`compare/${A}...${B}`]: reverted,
  };
  expect(await status(both)).toMatchObject({ state: "published", runId: 1 });
  expect(await status({ ...both, releases: [] })).toEqual({
    state: "superseded",
    reason: "reverted",
  });
});

it("does not take a skipped publishing step for a release", async () => {
  const skipped = { "actions/runs/1/jobs": jobs(step("Build", 2), step("Publish", 3, "skipped")) };
  expect(await status(skipped)).toEqual({ state: "missing", reason: "step-skipped", baseSha: A });
  // The run that was started for this release has nothing to add any more.
  expect(await status(skipped, { runId: 1 })).toMatchObject({
    state: "failed",
    reason: "step-skipped",
  });
});

it("does not trust a moved tag or a file from another time", async () => {
  expect(await status({ "git/ref/tags/v1.2.0": ref(B) })).toMatchObject({
    state: "unknown",
    reason: "tag-moved",
  });
  expect(await status({ releases: [release(9, "v1.2.0", "app-1.2.0.zip", 4)] })).toMatchObject({
    state: "unknown",
    reason: "asset-missing",
  });
});

it("never allows a dispatch while a run is unfinished or the source is unclear", async () => {
  for (const [changes, state, reason] of [
    [
      { "actions/workflows/5/runs": runs(run(1, A, 1, { status: "queued", conclusion: null })) },
      "waiting",
      "run-in-progress",
    ],
    [
      { "actions/workflows/5/runs": runs(run(1, A, 1, { conclusion: "failure" })) },
      "failed",
      "run-failed-after-publishing",
    ],
    [{ "actions/runs/1/jobs": jobs(step("Renamed", 3)) }, "unknown", "step-missing"],
    [{ "actions/workflows/5/runs": { ...runs(), total_count: 300 } }, "unknown", "too-many-runs"],
    [later, "unknown", "source-missing"],
    [
      { ...later, [`compare/${A}...${B}`]: { ...compared(), total_commits: 9000 } },
      "unknown",
      "history-incomplete",
    ],
    [{ [`commits/${A}/pulls`]: [] }, "unknown", "merge-not-found"],
  ] as const) {
    const result = await status(changes);
    expect([result.state, result.reason]).toEqual([state, reason]);
    expect(result.baseSha).toBeUndefined();
  }
});

it("accepts a given run only from the chosen workflow and branch", async () => {
  expect(await status({}, { runId: 1 })).toMatchObject({ state: "published", runId: 1 });
  for (const change of [{ workflow_id: 6 }, { head_branch: "other" }, { event: "pull_request" }]) {
    expect(await status({ "actions/runs/1": run(1, A, 1, change) }, { runId: 1 })).toMatchObject({
      state: "unknown",
      reason: "run-mismatch",
    });
  }
});

it("reports what is deployed apart from what was published", async () => {
  const deployed = (sha: string, state: string) => ({
    ...later,
    releases: [],
    [`compare/${A}...${B}`]: compared(commit(B, "Add B")),
    deployments: [
      { id: 3, sha: D, created_at: time(2) },
      { id: 4, sha, created_at: time(20) },
    ],
    "deployments/4/statuses": [
      { state: "in_progress", created_at: time(20) },
      { state, created_at: time(21) },
    ],
  });
  const environment = "production";
  const live = await status(deployed(B, "success"), { environment });
  expect(live).toMatchObject({ state: "unknown", live: true, deploymentSha: B });
  const failed = await status(deployed(B, "failure"), { environment });
  expect(failed.live).toBe(false);
  expect(failed.deploymentSha).toBeUndefined();
  // GitHub no longer knows C, so nothing can be said about it.
  expect(await status(deployed(C, "success"), { environment })).not.toHaveProperty("live");
  expect(await status({}, {})).not.toHaveProperty("live");
});

it("offers the steps of earlier runs with the files that each published", async () => {
  const options = await Effect.runPromise(
    readGitHubReleaseOptions({
      ...github({
        environments: { environments: [{ name: "production" }] },
        "actions/runs": runs(run(1, A, 1), run(2, A, 1, { event: "pull_request" })),
        "actions/runs/1/jobs": jobs(step("Build", 2), step("Publish", 3), step("Sources", 5)),
        releases: [
          release(8, "draft", "draft.zip", 3, { draft: true }),
          release(9, "v1.2.0", "app-1.2.0.zip", 3, {
            assets: [
              ...release(9, "v1.2.0", "app-1.2.0.zip", 3).assets,
              ...release(10, "v1.2.0", `source-${A}.tar`, 5).assets,
            ],
          }),
        ],
      }).repository,
      base: "main",
    }),
  );
  expect(options).toEqual({
    runs: [
      {
        runId: 1,
        workflowId: 5,
        name: "Release",
        sha: A,
        steps: [
          { job: "publish", step: "Publish", assets: ["app-{version}.zip"] },
          { job: "publish", step: "Sources", assets: ["source-{sha}.tar"] },
        ],
        assets: ["app-{version}.zip", "source-{sha}.tar"],
      },
    ],
    environments: ["production"],
  });
});

const dispatch = async (changes: Record<string, unknown> = {}, failPost?: object) => {
  const { sent, repository } = github(
    {
      "actions/workflows/5": { state: "active" },
      "actions/workflows/5/dispatches": { workflow_run_id: 42 },
      ...changes,
    },
    failPost,
  );
  const [result] = await Promise.allSettled([
    Effect.runPromise(
      dispatchGitHubRelease({
        ...repository,
        base: "main",
        workflowId: 5,
        expectedSha: A,
        inputs: { channel: "beta" },
      }),
    ),
  ]);
  return { sent, result };
};

it("starts the chosen workflow once with the approved inputs", async () => {
  const { sent, result } = await dispatch();
  expect(result).toMatchObject({ status: "fulfilled", value: { runId: 42 } });
  expect(sent).toEqual([
    {
      path: "actions/workflows/5/dispatches",
      body: { ref: "main", inputs: { channel: "beta" }, return_run_details: true },
    },
  ]);
});

it("sends nothing when the base moved, the workflow is off or a tag shares the name", async () => {
  for (const changes of [
    { "git/ref/heads/main": ref(B) },
    { "actions/workflows/5": { state: "disabled_manually" } },
    { "git/ref/tags/main": ref(A) },
  ]) {
    const { sent, result } = await dispatch(changes);
    expect(result.status).toBe("rejected");
    expect(sent).toEqual([]);
  }
});

it("reports a lost reply without a run and never sends again", async () => {
  const context = { host, operation: "test" };
  for (const [changes, failure] of [
    [{}, new GitHubApiRequestError({ ...context, cause: new Error("closed") })],
    [{}, new GitHubApiResponseError({ ...context, status: 502 })],
    [{ "actions/workflows/5/dispatches": "" }, undefined],
  ] as const) {
    const { sent, result } = await dispatch(changes, failure);
    expect(result).toEqual({ status: "fulfilled", value: {} });
    expect(sent).toHaveLength(1);
  }
  const { sent, result } = await dispatch(
    {},
    new GitHubApiResponseError({ ...context, status: 403 }),
  );
  expect(result.status).toBe("rejected");
  expect(sent).toHaveLength(1);
});
