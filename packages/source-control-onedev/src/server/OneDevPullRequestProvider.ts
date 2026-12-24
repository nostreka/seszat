import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import {
  SourceControlProviderKind,
  type PullRequestCapabilities,
  type PullRequestCheckStatus,
  type PullRequestComment,
  type PullRequestViewerPermissions,
} from "@seszat/contracts";

import * as OneDevCli from "./OneDevCli.ts";
import { parseDiffFileRevisions } from "@seszat/source-control-core/server/diffFileRevisions";
import {
  dedupeChecks,
  rollupCheckStatuses,
} from "@seszat/source-control-core/server/pullRequestChecks";
import {
  PullRequestProviderError,
  type ProviderChangeRequest,
  type ProviderChangeRequestActivity,
  type ProviderChangeRequestDetail,
  type PullRequestProviderApi,
} from "@seszat/source-control-core/server/PullRequestProvider";

const CAPABILITIES: PullRequestCapabilities = {
  diff: true,
  viewedFiles: "environment",
  comment: false,
  actions: [],
  mergeMethods: [],
  search: true,
  reactions: false,
  review: { inlineComment: false, reply: false, resolve: false, verdicts: [] },
  reviewers: { request: false, listCandidates: false },
  edit: { changeRequest: false, comment: false },
};

const VIEWER_PERMISSIONS: PullRequestViewerPermissions = {
  actions: [],
  comment: false,
  resolve: false,
  verdicts: [],
  requestReviewers: false,
};

function timestamp(value: Option.Option<DateTime.Utc>, fallback?: string): string {
  return Option.match(value, {
    onNone: () => fallback ?? "1970-01-01T00:00:00.000Z",
    onSome: DateTime.formatIso,
  });
}

function toChangeRequest(pullRequest: OneDevCli.OneDevPullRequestSummary): ProviderChangeRequest {
  const createdAt = timestamp(pullRequest.createdAt);
  return {
    number: pullRequest.number,
    title: pullRequest.title,
    url: pullRequest.url,
    author: pullRequest.author ? { login: pullRequest.author, name: null, avatarUrl: null } : null,
    headBranch: pullRequest.headRefName,
    baseBranch: pullRequest.baseRefName,
    state: pullRequest.state,
    isDraft: false,
    mergeability: "unknown",
    additions: 0,
    deletions: 0,
    createdAt,
    updatedAt: timestamp(pullRequest.updatedAt, createdAt),
    reviewRequestLogins: [],
    labels: [],
  };
}

function checkStatus(status: string): PullRequestCheckStatus {
  switch (status) {
    case "SUCCESSFUL":
      return "success";
    case "FAILED":
    case "TIMED_OUT":
      return "failure";
    case "CANCELLED":
      return "cancelled";
    default:
      // WAITING, PENDING and RUNNING have not finished.
      return "pending";
  }
}

function remark(
  id: string,
  comment: OneDevCli.OneDevComment,
  path: string | null,
): PullRequestComment {
  return {
    id,
    kind: path === null ? "issue-comment" : "review-comment",
    author: { login: comment.user, name: null, avatarUrl: null },
    body: comment.content,
    createdAt: DateTime.formatIso(comment.date),
    url: null,
    path,
    reviewState: null,
  };
}

const checkEntries = (builds: ReadonlyArray<OneDevCli.OneDevBuild>, workflowName: string | null) =>
  builds.map((build) => ({
    workflowName,
    sequence: build.number,
    at: Option.match(build.submittedAt, {
      onNone: () => null,
      onSome: DateTime.formatIso,
    }),
    check: {
      name: build.jobName,
      status: checkStatus(build.status),
      description: `Build #${build.number}`,
      url: build.url,
    },
  }));

export const make = Effect.gen(function* () {
  const cli = yield* OneDevCli.OneDevCli;

  const fail = (operation: string) => (error: OneDevCli.OneDevCliError) =>
    new PullRequestProviderError({
      provider: SourceControlProviderKind.make("onedev"),
      operation,
      reason: error.reason,
      detail: error.detail,
      cause: error,
    });

  const unsupported = (operation: string) =>
    Effect.fail(
      new PullRequestProviderError({
        provider: SourceControlProviderKind.make("onedev"),
        operation,
        reason: "failed",
        detail: "This OneDev review operation is not available in Seszat yet.",
      }),
    );

  const provider: PullRequestProviderApi = {
    kind: SourceControlProviderKind.make("onedev"),
    capabilities: CAPABILITIES,
    readsPublicHostWithoutCheckout: true,
    unavailableRequirement: {
      missing: "Install OneDev's `tod` command on the Seszat server.",
      unauthenticated:
        "Give the Seszat server a valid OneDev access token in ONEDEV_ACCESS_TOKEN, or a file holding one in ONEDEV_TOKEN_FILE.",
    },
    getViewer: (input) => cli.getViewer(input).pipe(Effect.mapError(fail("getViewer"))),
    listChangeRequests: (input) => {
      const count = Math.min(input.limit + 1, 100);
      return cli
        .listPullRequests({
          cwd: input.cwd,
          repository: input.repository,
          state: input.state,
          limit: count,
          offset: input.cursor?.delivered ?? 0,
          ...(input.query ? { query: input.query } : {}),
          involvement: { kind: input.involvement, viewer: input.viewer },
        })
        .pipe(
          Effect.mapError(fail("listChangeRequests")),
          Effect.map((items) => ({
            items: items.slice(0, input.limit).map(toChangeRequest),
            truncated: items.length > input.limit || (count === 100 && items.length === 100),
            cursorAdvance: items.slice(0, input.limit).length,
            continues: true,
          })),
        );
    },
    getChangeRequest: Effect.fn("OneDevPullRequestProvider.getChangeRequest")(
      function* (input) {
        const pullRequest = yield* cli.getPullRequest({
          cwd: input.cwd,
          reference: `${input.repository}#${input.number}`,
        });
        // Branch-update builds run on the head commit, in the project the branch is in; pull
        // request builds run on the current merge preview. Neither includes an earlier head's.
        const [headBuilds, mergeBuilds] = yield* Effect.all(
          [
            pullRequest.headCommit === null
              ? Effect.succeed([])
              : cli.listCommitBuilds({
                  cwd: input.cwd,
                  repository: pullRequest.sourceProject ?? input.repository,
                  commit: pullRequest.headCommit,
                }),
            cli.getPullRequestBuilds({
              cwd: input.cwd,
              reference: `${input.repository}#${input.number}`,
            }),
          ],
          { concurrency: 2 },
        );
        // The same build can appear in both reads. Distinct builds with the same job name
        // on the head and merge preview must both pass.
        const previewUrls = new Set(mergeBuilds.map((build) => build.url));
        const checks = dedupeChecks([
          ...checkEntries(
            headBuilds.filter((build) => !previewUrls.has(build.url)),
            "Head",
          ),
          ...checkEntries(mergeBuilds, "Merge preview"),
        ]);
        const closedAt = pullRequest.state === "open" ? null : timestamp(pullRequest.updatedAt);
        return {
          ...toChangeRequest(pullRequest),
          ...(pullRequest.headCommit === null ? {} : { headSha: pullRequest.headCommit }),
          body: pullRequest.description,
          changedFiles: 0,
          mergedAt: pullRequest.state === "merged" ? closedAt : null,
          closedAt: pullRequest.state === "closed" ? closedAt : null,
          reviewers: [],
          checks,
          checksState: rollupCheckStatuses(checks.map((check) => check.status)),
          mergeCapabilities: { merge: false, squash: false, rebase: false },
          viewerPermissions: VIEWER_PERMISSIONS,
        } satisfies ProviderChangeRequestDetail;
      },
      Effect.mapError(fail("getChangeRequest")),
    ),
    getMergeCommitChecks: Effect.fn("OneDevPullRequestProvider.getMergeCommitChecks")(
      function* (input) {
        const commitSha = yield* cli.getMergeCommit(input);
        if (commitSha === null) return null;
        const builds = yield* cli.listCommitBuilds({
          cwd: input.cwd,
          repository: input.repository,
          commit: commitSha,
        });
        return { commitSha, checks: dedupeChecks(checkEntries(builds, null)) };
      },
      Effect.mapError(fail("getMergeCommitChecks")),
    ),
    getChangeRequestActivity: Effect.fn("OneDevPullRequestProvider.getChangeRequestActivity")(
      function* (input) {
        const reference = `${input.repository}#${input.number}`;
        const [comments, codeComments] = yield* Effect.all(
          [
            cli.getPullRequestComments({ cwd: input.cwd, reference }),
            cli.getPullRequestCodeComments({ cwd: input.cwd, reference }),
          ],
          { concurrency: 2 },
        ).pipe(Effect.mapError(fail("getChangeRequestActivity")));
        // tod gives conversation remarks no id; it lists them in creation order, so position names one.
        const remarks = [
          ...comments.map((comment, index) => remark(`comment:${index + 1}`, comment, null)),
          ...codeComments.flatMap((comment) => [
            remark(`code-comment:${comment.id}`, comment, comment.filePath),
            ...comment.replies.map((reply, index) =>
              remark(`code-comment:${comment.id}:reply:${index + 1}`, reply, comment.filePath),
            ),
          ]),
        ].toSorted((left, right) => left.createdAt.localeCompare(right.createdAt));
        return {
          comments: remarks,
          commentCount: remarks.length,
          commentsTruncated: false,
          reviewThreads: [],
          commits: [],
        } satisfies ProviderChangeRequestActivity;
      },
    ),
    getViewerPermissions: () => Effect.succeed(VIEWER_PERMISSIONS),
    getDiff: (input) =>
      cli
        .getPatch({
          cwd: input.cwd,
          reference: `${input.repository}#${input.number}`,
        })
        .pipe(
          Effect.mapError(fail("getDiff")),
          Effect.map((patch) => ({ patch, truncated: false, nextCursor: null })),
        ),
    getFileRevisions: Effect.fn("OneDevPullRequestProvider.getFileRevisions")(function* (input) {
      const patch = yield* cli
        .getPatch({
          cwd: input.cwd,
          reference: `${input.repository}#${input.number}`,
        })
        .pipe(Effect.mapError(fail("getFileRevisions")));
      const revisions = new Map(parseDiffFileRevisions(patch));
      for (const path of input.paths) {
        if (!revisions.has(path)) revisions.set(path, "");
      }
      return { revisions, complete: true };
    }),
    runAction: () => unsupported("runAction"),
    comment: () => unsupported("comment"),
    submitReview: () => unsupported("submitReview"),
    listReviewerCandidates: () => unsupported("listReviewerCandidates"),
    setReviewerRequest: () => unsupported("setReviewerRequest"),
    replyToThread: () => unsupported("replyToThread"),
    setReaction: () => unsupported("setReaction"),
    setThreadResolution: () => unsupported("setThreadResolution"),
  };

  return provider;
});
