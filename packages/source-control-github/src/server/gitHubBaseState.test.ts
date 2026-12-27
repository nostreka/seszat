import { expect, it } from "vite-plus/test";
import * as Effect from "effect/Effect";
import { readGitHubBaseState } from "./gitHubBaseState.ts";

const commit = (sha: string, parent: string, message: string) => ({
  sha,
  parents: [{ sha: parent }],
  commit: { message, author: { date: "2026-12-27T10:00:00Z" } },
});
const files = (...names: string[]) => names.map((filename) => ({ filename }));
const comparison = (changed: object[], commits: object[] = []) => ({
  merge_base_commit: { sha: "fork" },
  commits,
  files: changed,
});

function read(answers: Record<string, object>, since?: string) {
  const pull = {
    state: "open",
    merged: false,
    merge_commit_sha: "preview",
    head: { sha: "head" },
    base: { ref: "release/1" },
  };
  const all: Record<string, object> = {
    "pulls/7": pull,
    "git/ref/heads/release/1": { object: { sha: "tip" } },
    "git/commits/head": { parents: [{ sha: "fork" }] },
    ...answers,
  };
  return Effect.runPromise(
    readGitHubBaseState({
      repository: "example/project",
      number: 7,
      since,
      read: (path) => {
        const key = path.replace("repos/example/project/", "").replace(/\?.*$/, "");
        return all[key] === undefined
          ? Effect.fail(new Error("Unexpected " + key))
          : Effect.succeed(JSON.stringify(all[key]));
      },
      checks: (sha) =>
        Effect.succeed([{ name: sha, status: "success", description: null, url: null }]),
    }),
  );
}
const merged = { state: "closed", merged: true, merge_commit_sha: "landed", head: { sha: "head" } };

it("names the files both sides changed, also under an earlier name", async () => {
  const state = await read({
    "compare/tip...head": comparison([
      { filename: "new.ts", previous_filename: "old.ts" },
      { filename: "own.ts" },
    ]),
    "compare/fork...tip": comparison(files("old.ts", "other.ts")),
  });
  // GitHub names a preview commit before the merge, which is no merge.
  expect(state).toMatchObject({ state: "open", baseSha: "tip", overlap: ["old.ts"] });
  expect(state.mergeCommitSha).toBeUndefined();
  expect(state.baseChecks[0]?.name).toBe("tip");
});

it("says when GitHub did not list every file", async () => {
  const many = files(...Array.from({ length: 300 }, (_, i) => `${i}.ts`));
  const state = await read({
    "compare/tip...head": comparison(files("own.ts")),
    "compare/fork...tip": comparison(many),
  });
  expect(state).toMatchObject({ overlap: [], overlapComplete: false });
});

it("finds what got onto the branch right before a rebased pull request", async () => {
  const state = await read(
    {
      "pulls/7": { ...merged, base: { ref: "main" } },
      "git/commits/landed": { parents: [{ sha: "first" }] },
      "pulls/7/commits": [commit("a", "fork", "One"), commit("head", "a", "Two")],
      "compare/checked...landed": comparison(
        [],
        [
          commit("intruder", "checked", "Other"),
          commit("first", "intruder", "One"),
          commit("landed", "first", "Two"),
        ],
      ),
      "compare/intruder...head": comparison(files("own.ts")),
      "compare/checked...intruder": comparison(files("own.ts")),
    },
    "checked",
  );
  expect(state).toMatchObject({
    state: "merged",
    baseSha: "intruder",
    mergeCommitSha: "landed",
    overlap: ["own.ts"],
  });
  expect(state.mergeChecks?.[0]?.name).toBe("landed");
});

it("reports nothing when the merge went onto the base that was checked", async () => {
  const state = await read(
    {
      "pulls/7": { ...merged, base: { ref: "main" } },
      "git/commits/landed": { parents: [{ sha: "checked" }, { sha: "head" }] },
      "compare/checked...head": comparison(files("own.ts")),
    },
    "checked",
  );
  expect(state).toMatchObject({ baseSha: "checked", overlap: [], overlapComplete: true });
});
