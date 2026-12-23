import { expect, it } from "vite-plus/test";

import { toCommitChecks } from "./gitHubPullRequestJson.ts";

// regression: between two jobs joined by `needs`, a commit's checks read as all passed
it("keeps a commit pending while a workflow has jobs left to start", () => {
  const run = {
    name: "test",
    status: "completed",
    conclusion: "success",
    check_suite: { id: 1 },
  };
  const actions = (status: string) => ({
    status,
    latest_check_runs_count: 1,
    app: { slug: "github-actions", name: "GitHub Actions" },
  });
  const idleApp = {
    status: "queued",
    latest_check_runs_count: 0,
    app: { slug: "some-app", name: "Some app" },
  };
  const statuses = (suite: string) =>
    toCommitChecks({ runs: [run], suites: [idleApp, actions(suite)], statuses: [] }).map(
      (check) => check.status,
    );
  expect(statuses("in_progress")).toEqual(["success", "pending"]);
  expect(statuses("completed")).toEqual(["success"]);
});
