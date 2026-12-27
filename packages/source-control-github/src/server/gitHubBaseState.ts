import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type { PullRequestBaseState, PullRequestCheck } from "@seszat/contracts";

const Pull = Schema.fromJsonString(
  Schema.Struct({
    state: Schema.Literals(["open", "closed"]),
    merged: Schema.Boolean,
    merge_commit_sha: Schema.NullOr(Schema.String),
    head: Schema.Struct({ sha: Schema.String }),
    base: Schema.Struct({ ref: Schema.String }),
  }),
);
const Parents = Schema.Array(Schema.Struct({ sha: Schema.String }));
const Tip = Schema.fromJsonString(Schema.Struct({ object: Schema.Struct({ sha: Schema.String }) }));
const GitCommit = Schema.fromJsonString(Schema.Struct({ parents: Parents }));
const Commit = Schema.Struct({
  sha: Schema.String,
  parents: Parents,
  commit: Schema.Struct({
    message: Schema.String,
    author: Schema.NullOr(Schema.Struct({ date: Schema.optional(Schema.String) })),
  }),
});
const Commits = Schema.fromJsonString(Schema.Array(Commit));
const Comparison = Schema.fromJsonString(
  Schema.Struct({
    merge_base_commit: Schema.Struct({ sha: Schema.String }),
    commits: Schema.Array(Commit),
    files: Schema.optional(
      Schema.Array(
        Schema.Struct({
          filename: Schema.String,
          previous_filename: Schema.optional(Schema.String),
        }),
      ),
    ),
  }),
);

/** GitHub lists at most this many files in a comparison, and says nothing about the rest. */
const COMPARISON_FILES = 300;

// Rebasing gives a commit another hash and keeps both of these.
const identity = ({ commit }: typeof Commit.Type) =>
  `${commit.author?.date ?? ""}\n${commit.message}`;

/**
 * Where a pull request stands against its base branch. Before the merge that is the tip of the
 * branch, afterwards the commit the merge was put on, so that `since` tells what got in between.
 */
export const readGitHubBaseState = Effect.fn("readGitHubBaseState")(function* <E, R>(input: {
  /** `owner/name` */
  readonly repository: string;
  readonly number: number;
  readonly since?: string | undefined;
  readonly read: (path: string) => Effect.Effect<string, E, R>;
  readonly checks: (sha: string) => Effect.Effect<ReadonlyArray<PullRequestCheck>, E, R>;
}) {
  const get = <S extends Schema.Top>(schema: S, path: string) =>
    input
      .read(`repos/${input.repository}/${path}`)
      .pipe(Effect.flatMap(Schema.decodeUnknownEffect(schema)));
  const compare = (from: string, to: string) =>
    get(Comparison, `compare/${from}...${to}?per_page=250`);
  const parentsOf = (sha: string) =>
    get(GitCommit, `git/commits/${sha}`).pipe(
      Effect.map(({ parents }) => parents.map((parent) => parent.sha)),
    );

  const pull = yield* get(Pull, `pulls/${input.number}`);
  const head = pull.head.sha;
  const mergeCommitSha = pull.merged ? (pull.merge_commit_sha ?? undefined) : undefined;

  let baseSha: string;
  if (mergeCommitSha === undefined) {
    const branch = pull.base.ref.split("/").map(encodeURIComponent).join("/");
    baseSha = (yield* get(Tip, `git/ref/heads/${branch}`)).object.sha;
  } else {
    const [first = mergeCommitSha, second] = yield* parentsOf(mergeCommitSha);
    baseSha = first;
    // A rebase puts every commit of the pull request on the branch. Step over those.
    if (second === undefined && input.since !== undefined) {
      const own = new Set(
        (yield* get(Commits, `pulls/${input.number}/commits?per_page=100`)).map(identity),
      );
      const landed = new Map(
        (yield* compare(input.since, mergeCommitSha)).commits.map((commit) => [commit.sha, commit]),
      );
      for (
        let commit = landed.get(baseSha);
        commit !== undefined && own.has(identity(commit));
        commit = landed.get(baseSha)
      ) {
        baseSha = commit.parents[0]?.sha ?? baseSha;
        landed.delete(commit.sha);
      }
    }
  }

  const change = yield* compare(baseSha, head);
  const from = input.since ?? change.merge_base_commit.sha;
  const moved = from === baseSha ? [] : ((yield* compare(from, baseSha)).files ?? []);
  const names = (files: typeof change.files = []) =>
    files.flatMap((file) =>
      file.previous_filename === undefined
        ? [file.filename]
        : [file.filename, file.previous_filename],
    );
  const changed = new Set(names(change.files));
  const checks = yield* Effect.all(
    {
      headParents: parentsOf(head),
      baseChecks: input.checks(baseSha),
      ...(mergeCommitSha === undefined ? {} : { mergeChecks: input.checks(mergeCommitSha) }),
    },
    { concurrency: 3 },
  );
  const state: Omit<PullRequestBaseState, "mergeState" | "mergeQueue"> = {
    state: pull.merged ? "merged" : pull.state,
    headSha: head,
    baseBranch: pull.base.ref,
    baseSha,
    overlap: [...new Set(names(moved))].filter((name) => changed.has(name)),
    overlapComplete:
      moved.length === 0 ||
      (moved.length < COMPARISON_FILES && (change.files ?? []).length < COMPARISON_FILES),
    ...(mergeCommitSha === undefined ? {} : { mergeCommitSha }),
    ...checks,
  };
  return state;
});
