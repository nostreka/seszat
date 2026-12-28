import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type {
  PullRequestReleaseOptions,
  PullRequestReleaseSelection,
  PullRequestReleaseStatus,
} from "@seszat/contracts";
import type * as GitHubRequestPolicy from "./GitHubRequestPolicy.ts";
import type * as GitHubRest from "./GitHubRest.ts";

const Run = Schema.Struct({
  id: Schema.Int,
  workflow_id: Schema.Int,
  name: Schema.NullOr(Schema.String),
  head_sha: Schema.String,
  head_branch: Schema.NullOr(Schema.String),
  event: Schema.String,
  status: Schema.NullOr(Schema.String),
  conclusion: Schema.NullOr(Schema.String),
  created_at: Schema.String,
});
type Run = typeof Run.Type;
const Runs = Schema.Struct({ total_count: Schema.Int, workflow_runs: Schema.Array(Run) });
const Step = Schema.Struct({
  name: Schema.String,
  conclusion: Schema.NullOr(Schema.String),
  started_at: Schema.optional(Schema.NullOr(Schema.String)),
  completed_at: Schema.optional(Schema.NullOr(Schema.String)),
});
const Jobs = Schema.Struct({
  total_count: Schema.Int,
  jobs: Schema.Array(
    Schema.Struct({
      name: Schema.String,
      conclusion: Schema.NullOr(Schema.String),
      steps: Schema.optional(Schema.Array(Step)),
    }),
  ),
});
const Releases = Schema.Array(
  Schema.Struct({
    id: Schema.Int,
    tag_name: Schema.String,
    draft: Schema.Boolean,
    assets: Schema.Array(
      Schema.Struct({
        id: Schema.Int,
        name: Schema.String,
        state: Schema.String,
        created_at: Schema.String,
      }),
    ),
  }),
);
type Release = (typeof Releases.Type)[number];
const GitObject = Schema.Struct({
  object: Schema.Struct({ sha: Schema.String, type: Schema.String }),
});
const Parents = Schema.Array(Schema.Struct({ sha: Schema.String }));
const Author = Schema.NullOr(Schema.Struct({ date: Schema.optional(Schema.String) }));
const GitCommit = Schema.Struct({ message: Schema.String, author: Author, parents: Parents });
const Commit = Schema.Struct({
  sha: Schema.String,
  parents: Parents,
  commit: Schema.Struct({ message: Schema.String, author: Author }),
});
type Commit = typeof Commit.Type;
const Commits = Schema.Array(Commit);
const Comparison = Schema.Struct({
  status: Schema.String,
  total_commits: Schema.Int,
  commits: Commits,
});
const Pulls = Schema.Array(
  Schema.Struct({
    number: Schema.Int,
    title: Schema.String,
    merged_at: Schema.NullOr(Schema.String),
    merge_commit_sha: Schema.NullOr(Schema.String),
    base: Schema.Struct({ ref: Schema.String }),
  }),
);
const Deployments = Schema.Array(
  Schema.Struct({ id: Schema.Int, sha: Schema.String, created_at: Schema.String }),
);
const DeploymentStatuses = Schema.Array(
  Schema.Struct({ state: Schema.String, created_at: Schema.String }),
);
const Environments = Schema.Struct({
  environments: Schema.Array(Schema.Struct({ name: Schema.String })),
});
const Workflow = Schema.Struct({ state: Schema.String });
const Dispatched = Schema.Struct({ workflow_run_id: Schema.Int });

/** A pull request's run says nothing about what is on the base branch. */
const RELEASE_EVENTS = new Set(["push", "workflow_dispatch", "schedule"]);
const RECENT_RELEASES = 10;
/** Reading a run's jobs costs a request each, and this read is repeated while a release is due. */
const EXAMINED_RUNS = 20;
const MAX_PAGES = 5;

export class GitHubReleaseRefusedError extends Schema.TaggedError<GitHubReleaseRefusedError>()(
  "GitHubReleaseRefusedError",
  { detail: Schema.String },
) {
  override get message() {
    return this.detail;
  }
}

type GitHubApiError = GitHubRequestPolicy.GitHubApiError;

export interface GitHubReleaseRepository {
  /** `owner/name` */
  readonly repository: string;
  /** The answer's body, or null where GitHub has nothing at this path. */
  readonly read: (path: string) => Effect.Effect<string | null, GitHubApiError>;
  /** The answer's body, or null when it is not known whether GitHub took the request. */
  readonly post: (path: string, body: unknown) => Effect.Effect<string | null, GitHubApiError>;
}

export const gitHubReleaseRepository = (
  rest: GitHubRest.GitHubRest["Service"]["rest"],
  { host, operation, repository }: Record<"host" | "operation" | "repository", string>,
): GitHubReleaseRepository => ({
  repository,
  read: (path) =>
    rest({ host, operation, path }).pipe(
      Effect.map(({ body }) => body),
      Effect.catchTags({
        GitHubApiNotFoundError: () => Effect.succeed(null),
        // GitHub's answer for a commit that is not in the repository.
        GitHubApiResponseError: (error) =>
          error.status === 422 ? Effect.succeed(null) : Effect.fail(error),
      }),
    ),
  post: (path, body) =>
    rest({ host, operation, method: "POST", path, body }).pipe(
      Effect.map((response) => response.body),
      Effect.catchTags({
        GitHubApiRequestError: () => Effect.succeed(null),
        GitHubApiResponseError: (error) =>
          error.status >= 500 ? Effect.succeed(null) : Effect.fail(error),
      }),
    ),
});

const segments = (name: string) => name.split("/").map(encodeURIComponent).join("/");
const subjectOf = (message: string) => message.split("\n", 1)[0]!.trim();
const newestFirst = <A extends { readonly created_at: string }>(items: ReadonlyArray<A>) =>
  items.toSorted((a, b) => Date.parse(b.created_at) - Date.parse(a.created_at));

const reader = ({ repository, read }: GitHubReleaseRepository) => {
  const get = <S extends Schema.Top>(schema: S, path: string) =>
    read(`repos/${repository}/${path}`).pipe(
      Effect.flatMap((body) =>
        body === null
          ? Effect.succeed(null)
          : Schema.decodeUnknownEffect(Schema.fromJsonString(schema))(body),
      ),
    );
  const tags = new Map<string, string | null>();
  /** The commit a tag names now, also through an annotated tag. */
  const tagCommit = Effect.fnUntraced(function* (tag: string) {
    const known = tags.get(tag);
    if (known !== undefined) return known;
    let found = yield* get(GitObject, `git/ref/tags/${segments(tag)}`);
    for (let depth = 0; found?.object.type === "tag" && depth < 3; depth += 1) {
      found = yield* get(GitObject, `git/tags/${found.object.sha}`);
    }
    const sha = found?.object.type === "commit" ? found.object.sha : null;
    tags.set(tag, sha);
    return sha;
  });
  const jobsOf = Effect.fnUntraced(function* (runId: number) {
    const jobs: Array<(typeof Jobs.Type)["jobs"][number]> = [];
    for (let page = 1; page <= MAX_PAGES; page += 1) {
      const answer = yield* get(Jobs, `actions/runs/${runId}/jobs?per_page=100&page=${page}`);
      jobs.push(...(answer?.jobs ?? []));
      if (answer === null || answer.jobs.length === 0 || jobs.length >= answer.total_count) break;
    }
    return jobs;
  });
  return { get, tagCommit, jobsOf };
};

/** GitHub does not say which run uploaded a file. The times of the step and the file do. */
const createdDuring = (step: typeof Step.Type, createdAt: string) => {
  const at = Date.parse(createdAt);
  return (
    !!step.started_at &&
    !!step.completed_at &&
    Date.parse(step.started_at) <= at &&
    at <= Date.parse(step.completed_at)
  );
};

/** `ai-v1.2.0` carries version `1.2.0`. A lone number is too common in file names to stand for one. */
const versionOf = (tag: string) => /\d+\.\d.*$/.exec(tag)?.[0];

/** What stays the same in a file's name from one release to the next. */
export function gitHubAssetPattern(name: string, tag: string, sha: string) {
  const version = versionOf(tag);
  const named = name.replaceAll(sha, "{sha}").replaceAll(tag, "{tag}");
  return version === undefined ? named : named.replaceAll(version, "{version}");
}

const assetName = (pattern: string, tag: string, sha: string) =>
  pattern
    .replaceAll("{sha}", () => sha)
    .replaceAll("{tag}", () => tag)
    .replaceAll("{version}", () => versionOf(tag) ?? "{version}");

/** Earlier runs that published a file, for the owner to pick the step and the file from. */
export const readGitHubReleaseOptions = Effect.fn("readGitHubReleaseOptions")(function* (
  input: GitHubReleaseRepository & { readonly base: string },
) {
  const { get, tagCommit, jobsOf } = reader(input);
  const environments = yield* get(Environments, "environments?per_page=100");
  const releases = ((yield* get(Releases, "releases?per_page=30")) ?? [])
    .filter((release) => !release.draft && release.assets.length > 0)
    .slice(0, RECENT_RELEASES);
  const bySha = new Map<string, Array<Release>>();
  for (const release of releases) {
    const sha = yield* tagCommit(release.tag_name);
    if (sha !== null) bySha.set(sha, [...(bySha.get(sha) ?? []), release]);
  }
  const found = yield* Effect.forEach(
    bySha,
    Effect.fnUntraced(function* ([sha, released]) {
      const listed = yield* get(
        Runs,
        `actions/runs?head_sha=${sha}&branch=${encodeURIComponent(input.base)}&status=success&per_page=20`,
      );
      const options: Array<PullRequestReleaseOptions["runs"][number]> = [];
      for (const run of listed?.workflow_runs ?? []) {
        if (!RELEASE_EVENTS.has(run.event) || run.head_branch !== input.base) continue;
        const steps: Array<{ job: string; step: string; assets: ReadonlyArray<string> }> = [];
        const assets = new Set<string>();
        for (const job of yield* jobsOf(run.id)) {
          for (const step of job.steps ?? []) {
            if (step.conclusion !== "success") continue;
            const created = released.flatMap((release) =>
              release.assets
                .filter(
                  (asset) => asset.state === "uploaded" && createdDuring(step, asset.created_at),
                )
                .map((asset) => gitHubAssetPattern(asset.name, release.tag_name, sha)),
            );
            if (created.length === 0) continue;
            steps.push({ job: job.name, step: step.name, assets: [...new Set(created)] });
            for (const name of created) assets.add(name);
          }
        }
        if (steps.length === 0) continue;
        options.push({
          runId: run.id,
          workflowId: run.workflow_id,
          name: run.name ?? "",
          sha,
          steps,
          assets: [...assets],
        });
      }
      return options;
    }),
    { concurrency: 3 },
  );
  const options: PullRequestReleaseOptions = {
    runs: found.flat(),
    environments: (environments?.environments ?? []).map(({ name }) => name),
  };
  return options;
});

interface Change {
  readonly repository: string;
  readonly number: number;
  /** Reverting one of these undoes the whole change. */
  readonly whole: ReadonlySet<string>;
  /** Reverting one of these undoes only a part of it. */
  readonly parts: ReadonlySet<string>;
  readonly subjects: ReadonlySet<string>;
}

/**
 * Whether the commits after a change, oldest first, take it back. "unclear" when a revert may
 * concern the change but does not say so well enough to act on.
 */
export function gitHubRevertOf(
  change: Change,
  commits: ReadonlyArray<Commit>,
): "none" | "unclear" | "reverted" {
  const named = (shas: Iterable<string>, prefix: string) =>
    [...shas].find((sha) => sha.startsWith(prefix));
  // A merge brings in commits under their own hashes, so reverting it cannot be followed further.
  const target = (commit: Commit | undefined) =>
    commit === undefined || commit.parents.length > 1 ? "unsure" : commit.sha;
  const targetsOf = ({ commit: { message } }: Commit) => {
    const targets: Array<string> = [];
    for (const [, found = ""] of message.matchAll(/\bThis reverts commit ([0-9a-f]{7,40})\b/gi)) {
      const sha = found.toLowerCase();
      if (named(change.whole, sha)) targets.push("change");
      else if (named(change.parts, sha)) targets.push("part");
      else targets.push(target(commits.find((commit) => commit.sha.startsWith(sha))));
    }
    for (const [, repository, number] of message.matchAll(
      /\bReverts ([\w.-]+\/[\w.-]+)?#(\d+)\b/gi,
    )) {
      if (
        repository !== undefined &&
        repository.toLowerCase() !== change.repository.toLowerCase()
      ) {
        continue;
      }
      if (Number(number) === change.number) targets.push("change");
      else {
        targets.push(
          target(commits.find(({ commit }) => subjectOf(commit.message).endsWith(`(#${number})`))),
        );
      }
    }
    const title = /^Revert "(.+)"(?: \(#\d+\))?$/.exec(subjectOf(message))?.[1];
    if (targets.length === 0 && title !== undefined && change.subjects.has(title)) {
      targets.push("part");
    }
    return targets;
  };

  // Newest first, so that a revert which was itself reverted no longer counts.
  const undone = new Set<string>();
  let unsure = false;
  for (const commit of commits.toReversed()) {
    if (undone.has(commit.sha)) continue;
    const targets = targetsOf(commit);
    if (targets.includes("unsure")) unsure = true;
    if (targets.includes("part")) return "unclear";
    if (targets.includes("change")) return unsure ? "unclear" : "reverted";
    for (const sha of targets) undone.add(sha);
  }
  return "none";
}

/** A successful run that left the chosen step out published nothing, and nothing went wrong. */
type RunOutcome =
  | PullRequestReleaseStatus
  | (Omit<PullRequestReleaseStatus, "state"> & { readonly state: "skipped" });

type Source = "included" | "absent" | "reverted" | { readonly unknown: string };

/** What became of a merged change: published by the chosen step, still due, or taken back. */
export const readGitHubReleaseStatus = Effect.fn("readGitHubReleaseStatus")(function* (
  input: GitHubReleaseRepository & {
    readonly base: string;
    readonly mergeSha: string;
    readonly selection: PullRequestReleaseSelection;
    readonly runId?: number | undefined;
  },
) {
  const { get, tagCommit, jobsOf } = reader(input);
  const { base, mergeSha, selection } = input;

  const pulls = yield* get(Pulls, `commits/${mergeSha}/pulls?per_page=100`);
  const pull = pulls?.find(
    (candidate) =>
      candidate.merged_at !== null &&
      candidate.merge_commit_sha === mergeSha &&
      candidate.base.ref === base,
  );
  const merge = pull && (yield* get(GitCommit, `git/commits/${mergeSha}`));
  if (!pull?.merged_at || !merge) {
    return { state: "unknown", reason: "merge-not-found" } satisfies PullRequestReleaseStatus;
  }

  const own: Array<Commit> = [];
  for (let page = 1; page <= 3; page += 1) {
    const listed =
      (yield* get(Commits, `pulls/${pull.number}/commits?per_page=100&page=${page}`)) ?? [];
    own.push(...listed);
    if (listed.length < 100) break;
  }
  // A rebase puts each commit on the branch by itself, and the merge commit is just the last one.
  const rebased =
    own.length > 1 &&
    own.some(
      ({ commit }) =>
        commit.message === merge.message && commit.author?.date === merge.author?.date,
    );
  const whole = [...(rebased ? [] : [mergeSha]), ...(own.length === 1 ? [own[0]!.sha] : [])];
  const change: Change = {
    repository: input.repository,
    number: pull.number,
    whole: new Set(whole),
    parts: new Set([mergeSha, ...own.map(({ sha }) => sha)].filter((sha) => !whole.includes(sha))),
    subjects: new Set([
      pull.title,
      subjectOf(merge.message),
      ...own.map(({ commit }) => subjectOf(commit.message)),
    ]),
  };

  const sources = new Map<string, Source>([[mergeSha, "included"]]);
  const sourceOf = Effect.fnUntraced(function* (sha: string) {
    const known = sources.get(sha);
    if (known !== undefined) return known;
    const read = Effect.gen(function* (): Effect.gen.Return<
      Source,
      GitHubApiError | Schema.SchemaError
    > {
      const commits: Array<Commit> = [];
      for (let page = 1; page <= MAX_PAGES; page += 1) {
        const compared = yield* get(
          Comparison,
          `compare/${mergeSha}...${sha}?per_page=250&page=${page}`,
        );
        if (compared === null) return { unknown: "source-missing" };
        if (compared.status !== "ahead" && compared.status !== "identical") return "absent";
        commits.push(...compared.commits);
        if (commits.length >= compared.total_commits) {
          const revert = gitHubRevertOf(change, commits);
          return revert === "none"
            ? "included"
            : revert === "reverted"
              ? "reverted"
              : { unknown: "revert-unclear" };
        }
        if (compared.commits.length === 0) break;
      }
      return { unknown: "history-incomplete" };
    });
    const source = yield* read;
    sources.set(sha, source);
    return source;
  });

  /** Kept apart from publication: a published file says nothing about what is running. */
  const readLive = Effect.gen(function* () {
    if (selection.environment === undefined) return {};
    const deployments = yield* get(
      Deployments,
      `deployments?environment=${encodeURIComponent(selection.environment)}&per_page=30`,
    );
    if (deployments === null) return {};
    const latest = newestFirst(deployments)[0];
    if (latest === undefined) return { live: false };
    const statuses = yield* get(
      DeploymentStatuses,
      `deployments/${latest.id}/statuses?per_page=100`,
    );
    if (statuses === null) return {};
    if (newestFirst(statuses)[0]?.state !== "success") return { live: false };
    const source = yield* sourceOf(latest.sha);
    if (typeof source === "object") return {};
    return source === "included" ? { live: true, deploymentSha: latest.sha } : { live: false };
  });

  let releases: ReadonlyArray<Release> | undefined;
  const matchingAssets = Effect.fnUntraced(function* (sha: string) {
    releases ??= (yield* get(Releases, "releases?per_page=100")) ?? [];
    return releases.flatMap((release) =>
      release.assets
        .filter(
          (asset) =>
            asset.state === "uploaded" &&
            asset.name === assetName(selection.asset, release.tag_name, sha),
        )
        .map((asset) => ({ release, asset })),
    );
  });

  const published = Effect.fnUntraced(function* (run: Run) {
    const jobs = (yield* jobsOf(run.id)).filter(({ name }) => name === selection.job);
    const steps = jobs.flatMap((job) =>
      (job.steps ?? []).filter(({ name }) => name === selection.step),
    );
    const step = steps[0];
    if (step === undefined) {
      return jobs.length > 0 && jobs.every(({ conclusion }) => conclusion === "skipped")
        ? ({ state: "skipped", reason: "step-skipped" } as const)
        : ({ state: "unknown", reason: "step-missing" } as const);
    }
    if (steps.length > 1) return { state: "unknown", reason: "step-ambiguous" } as const;
    if (step.conclusion === "skipped") return { state: "skipped", reason: "step-skipped" } as const;
    if (step.conclusion !== "success") return { state: "failed", reason: "step-failed" } as const;
    const created = (yield* matchingAssets(run.head_sha)).filter(({ asset }) =>
      createdDuring(step, asset.created_at),
    );
    if (created.length === 0) return { state: "unknown", reason: "asset-missing" } as const;
    const tagged = yield* Effect.filter(created, ({ release }) =>
      release.draft
        ? Effect.succeed(true)
        : tagCommit(release.tag_name).pipe(Effect.map((sha) => sha === run.head_sha)),
    );
    const match = tagged[0];
    if (match === undefined) return { state: "unknown", reason: "tag-moved" } as const;
    if (tagged.length > 1) return { state: "unknown", reason: "asset-ambiguous" } as const;
    if (match.release.draft) return { state: "waiting", reason: "release-draft" } as const;
    return { state: "published", assetId: match.asset.id, releaseId: match.release.id } as const;
  });

  const readPublication = Effect.gen(function* (): Effect.gen.Return<
    PullRequestReleaseStatus,
    GitHubApiError | Schema.SchemaError
  > {
    const about = (run: Run) => ({ runId: run.id, sha: run.head_sha });
    const outcome = Effect.fnUntraced(function* (
      run: Run,
    ): Effect.fn.Return<RunOutcome, GitHubApiError | Schema.SchemaError> {
      if (run.status !== "completed") {
        return { state: "waiting", reason: "run-in-progress", ...about(run) };
      }
      if (run.conclusion === "skipped") {
        return { state: "skipped", reason: "step-skipped", ...about(run) };
      }
      const result = yield* published(run);
      if (run.conclusion === "success") return { ...result, ...about(run) };
      return {
        state: "failed",
        reason: result.state === "published" ? "run-failed-after-publishing" : "run-failed",
        ...about(run),
      };
    });

    if (input.runId !== undefined) {
      const run = yield* get(Run, `actions/runs/${input.runId}`);
      if (run === null) return { state: "unknown", reason: "run-not-found", runId: input.runId };
      if (
        run.workflow_id !== selection.workflowId ||
        run.head_branch !== base ||
        !RELEASE_EVENTS.has(run.event)
      ) {
        return { state: "unknown", reason: "run-mismatch", runId: run.id };
      }
      const source = yield* sourceOf(run.head_sha);
      if (source === "reverted") return { state: "superseded", reason: "reverted", ...about(run) };
      if (source !== "included") {
        return {
          state: "unknown",
          reason: source === "absent" ? "change-not-in-run" : source.unknown,
          ...about(run),
        };
      }
      const result = yield* outcome(run);
      return result.state === "skipped" ? { ...result, state: "failed" } : result;
    }

    const listed = yield* get(
      Runs,
      `actions/workflows/${selection.workflowId}/runs?branch=${encodeURIComponent(base)}` +
        `&created=${encodeURIComponent(`>=${pull.merged_at}`)}&per_page=100`,
    );
    if (listed === null) return { state: "unknown", reason: "workflow-not-found" };
    const runs = newestFirst(
      listed.workflow_runs.filter(
        (run) => RELEASE_EVENTS.has(run.event) && run.head_branch === base,
      ),
    );
    // The first release with the change is the one that delivered it, so try likely runs in order.
    const likely: Array<Run> = [];
    for (const run of runs.toReversed()) {
      const assets = yield* matchingAssets(run.head_sha);
      if (
        run.status === "completed" &&
        assets.some(({ asset }) => Date.parse(asset.created_at) >= Date.parse(run.created_at))
      ) {
        likely.push(run);
      }
    }
    const ordered = [...likely, ...runs.filter((run) => !likely.includes(run))];
    const examined = ordered.slice(0, EXAMINED_RUNS);
    const outcomes = new Map<number, RunOutcome>();
    let unknownSource: PullRequestReleaseStatus | undefined;
    for (const run of examined) {
      const source = yield* sourceOf(run.head_sha);
      if (typeof source === "object") {
        unknownSource ??= { state: "unknown", reason: source.unknown, ...about(run) };
      }
      if (source !== "included") continue;
      const result = yield* outcome(run);
      if (result.state === "published") return result;
      outcomes.set(run.id, result);
    }

    const settled = examined
      .toSorted((a, b) => runs.indexOf(a) - runs.indexOf(b))
      .flatMap((run) => outcomes.get(run.id) ?? []);
    const waiting = settled.find(({ state }) => state === "waiting");
    if (waiting?.state === "waiting") return waiting;
    const tip = yield* get(GitObject, `git/ref/heads/${segments(base)}`);
    if (tip === null) return { state: "unknown", reason: "base-not-found" };
    const baseSha = tip.object.sha;
    const source = yield* sourceOf(baseSha);
    if (source === "reverted") return { state: "superseded", reason: "reverted" };
    for (const result of settled) if (result.state !== "skipped") return result;
    if (unknownSource !== undefined) return unknownSource;
    if (listed.total_count > listed.workflow_runs.length || ordered.length > examined.length) {
      return { state: "unknown", reason: "too-many-runs" };
    }
    if (source !== "included") {
      return {
        state: "unknown",
        reason: source === "absent" ? "merge-not-on-base" : source.unknown,
      };
    }
    return {
      state: "missing",
      reason: settled.length > 0 ? "step-skipped" : "no-run",
      baseSha,
    };
  });

  const publication = yield* readPublication;
  const live = yield* readLive;
  const status: PullRequestReleaseStatus = { ...publication, ...live };
  return status;
});

/**
 * Starts the workflow once. Without `runId` GitHub may have started it: its reply was lost, and
 * another person's run would look the same, so nothing here guesses or sends again.
 */
export const dispatchGitHubRelease = Effect.fn("dispatchGitHubRelease")(function* (
  input: GitHubReleaseRepository & {
    readonly base: string;
    readonly workflowId: number;
    readonly expectedSha: string;
    readonly inputs: Readonly<Record<string, string>>;
  },
) {
  const { get } = reader(input);
  const refuse = (detail: string) => new GitHubReleaseRefusedError({ detail });
  const workflow = yield* get(Workflow, `actions/workflows/${input.workflowId}`);
  if (workflow?.state !== "active") {
    return yield* refuse("The selected workflow is not active in this repository.");
  }
  if ((yield* get(GitObject, `git/ref/tags/${segments(input.base)}`)) !== null) {
    return yield* refuse("A tag has the same name as the base branch, so the target is unclear.");
  }
  // Last, to keep the gap before the request short. GitHub takes a branch here, not a commit.
  const tip = yield* get(GitObject, `git/ref/heads/${segments(input.base)}`);
  if (tip?.object.sha !== input.expectedSha) {
    return yield* refuse("The base branch is no longer at the expected commit.");
  }
  const body = yield* input.post(
    `repos/${input.repository}/actions/workflows/${input.workflowId}/dispatches`,
    { ref: input.base, inputs: input.inputs, return_run_details: true },
  );
  const started =
    body === null
      ? Option.none()
      : Schema.decodeUnknownOption(Schema.fromJsonString(Dispatched))(body);
  return Option.match(started, {
    onNone: (): { readonly runId?: number } => ({}),
    onSome: (run) => ({ runId: run.workflow_run_id }),
  });
});
