import { expect, it } from "vite-plus/test";
import * as Schema from "effect/Schema";
import { PullRequestRerunChecksInput } from "@seszat/contracts";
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
    { headSha: undefined },
  ]) {
    expect(confirmedGitHubMerge(input, { ...merged, ...patch })).toBe(false);
  }
});
