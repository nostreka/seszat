// @effect-diagnostics nodeBuiltinImport:off
// Node crypto hashes patch identity exactly like the live review preview does.
import * as NodeCrypto from "node:crypto";
import {
  type ConversationRangeDiffInput,
  type ConversationRangeDiffResult,
  type LocationId,
  type SourceBaseline,
  type SourceLocation,
  type ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { PATCH_RENDER_PREFIX_ARGS, parseReviewNumstat } from "../vcs/GitVcsDriverCore.ts";
import { gitRecordingRefPrefix } from "./GitRecordingHooks.ts";
import { SourceLocationRegistry, SourceLocationRegistryError } from "./SourceLocationRegistry.ts";
import { SourceLocationStore } from "./SourceLocationStore.ts";

export class SourceHistoryReadError extends Schema.TaggedError<SourceHistoryReadError>()(
  "SourceHistoryReadError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}

export interface SourceRangeInspection {
  /** The live worktree head; null once the directory is gone or was never a worktree. */
  readonly headCommit: string | null;
  /** The recorded target ref as it resolves in the retained repository now. */
  readonly targetCommit: string | null;
  readonly ranges: ReadonlyArray<{
    readonly commitCount: number | null;
    readonly mergeCount: number | null;
    /** Whether `to` is already an ancestor of the target; null without a resolvable target. */
    readonly integrated: boolean | null;
  }>;
  readonly ancestry: ReadonlyArray<boolean | null>;
}

/**
 * Read-only facts and lazy patches over objects the recorder retained. Objects retained by
 * any location of the same repository qualify for ancestry questions, so a child worktree's
 * head can be tested against its parent's; anything unretained answers null rather than
 * resolving arbitrary revisions.
 */
export class SourceHistoryReader extends Context.Service<
  SourceHistoryReader,
  {
    /** The earliest baseline this thread recorded for the location, regardless of how many followed. */
    readonly origin: (input: {
      readonly threadId: ThreadId;
      readonly locationId: LocationId;
    }) => Effect.Effect<SourceBaseline | null, SourceHistoryReadError>;
    readonly inspect: (input: {
      readonly threadId: ThreadId;
      readonly locationId: LocationId;
      readonly targetRef: string | null;
      readonly ranges: ReadonlyArray<{
        readonly from: string;
        readonly to: string | null;
        /** When true, substitute the live worktree HEAD resolved by this inspect call if available. */
        readonly preferLiveHead?: boolean;
      }>;
      readonly ancestry: ReadonlyArray<{ readonly ancestor: string; readonly descendant: string }>;
    }) => Effect.Effect<SourceRangeInspection, SourceHistoryReadError>;
    readonly rangeDiff: (
      input: ConversationRangeDiffInput,
    ) => Effect.Effect<ConversationRangeDiffResult, SourceHistoryReadError>;
  }
>()("@seszat/server/sourceRecording/SourceHistoryReader") {}

const isRegistryError = Schema.is(SourceLocationRegistryError);
const isSourceHistoryReadError = Schema.is(SourceHistoryReadError);
const oidPattern = /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/;
const isOid = (value: string): boolean => oidPattern.test(value) && !/^0+$/.test(value);
const hash = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");
const RANGE_PATCH_MAX_OUTPUT_BYTES = 120_000;
const RANGE_FILE_PATCH_MAX_OUTPUT_BYTES = 1024 * 1024;

export const layer = Layer.effect(
  SourceHistoryReader,
  Effect.gen(function* () {
    const store = yield* SourceLocationStore;
    const registry = yield* SourceLocationRegistry;
    const git = yield* GitVcsDriver;
    const wrap = <A, E, R>(action: Effect.Effect<A, E, R>) =>
      action.pipe(
        Effect.mapError((cause) =>
          isSourceHistoryReadError(cause)
            ? cause
            : new SourceHistoryReadError({
                message: isRegistryError(cause) ? cause.message : "Source history read failed.",
                cause,
              }),
        ),
      );
    const authorizedLocation = Effect.fn("SourceHistoryReader.authorizedLocation")(function* (
      threadId: ThreadId,
      locationId: LocationId,
    ) {
      const item = yield* store.getForThread(threadId, locationId);
      if (!item)
        return yield* new SourceHistoryReadError({
          message: "This source location is not attached to the requested conversation history.",
        });
      return item.location;
    });
    const runRepositoryGit = (
      location: SourceLocation,
      args: ReadonlyArray<string>,
      options: { readonly allowNonZeroExit?: boolean; readonly maxOutputBytes?: number } = {},
    ) =>
      git.execute({
        operation: "SourceHistoryReader",
        cwd: location.gitCommonDirectory!,
        args: [`--git-dir=${location.gitCommonDirectory}`, ...args],
        maxOutputBytes: options.maxOutputBytes ?? 8 * 1024 * 1024,
        ...(options.allowNonZeroExit ? { allowNonZeroExit: true } : {}),
      });
    const repositoryCommand = Effect.fn("SourceHistoryReader.repositoryCommand")(function* (
      location: SourceLocation,
      args: ReadonlyArray<string>,
      options: { readonly allowNonZeroExit?: boolean; readonly maxOutputBytes?: number } = {},
    ) {
      yield* registry.validateRepository(location);
      return yield* runRepositoryGit(location, args, options);
    });
    // Null when the retained repository itself is gone: missing coverage, not an empty diff.
    const retainedObjects = (location: SourceLocation, repositoryWide: boolean) =>
      repositoryCommand(location, [
        "for-each-ref",
        "--format=%(objectname)",
        repositoryWide
          ? gitRecordingRefPrefix("").replace(/\/+$/, "")
          : gitRecordingRefPrefix(location.id),
      ]).pipe(
        Effect.map((result) => new Set(result.stdout.trim().split("\n").filter(Boolean))),
        Effect.catchIf(isRegistryError, () => Effect.succeed(null)),
      );
    const resolveCommit = (location: SourceLocation, ref: string, cwd: string) =>
      git
        .execute({
          operation: "SourceHistoryReader.resolve",
          cwd,
          args: [
            ...(cwd === location.gitCommonDirectory ? [`--git-dir=${cwd}`] : []),
            "rev-parse",
            "--verify",
            "--quiet",
            "--end-of-options",
            `${ref}^{commit}`,
          ],
          allowNonZeroExit: true,
        })
        .pipe(
          Effect.map((result) =>
            result.exitCode === 0 && isOid(result.stdout.trim()) ? result.stdout.trim() : null,
          ),
          Effect.orElseSucceed(() => null),
        );

    return SourceHistoryReader.of({
      origin: Effect.fn("SourceHistoryReader.origin")(function* (input) {
        yield* authorizedLocation(input.threadId, input.locationId);
        return yield* store.oldestBaseline(input.threadId, input.locationId);
      }, wrap),
      inspect: Effect.fn("SourceHistoryReader.inspect")(function* (input) {
        const location = yield* authorizedLocation(input.threadId, input.locationId);
        const empty: SourceRangeInspection = {
          headCommit: null,
          targetCommit: null,
          ranges: input.ranges.map(() => ({
            commitCount: null,
            mergeCount: null,
            integrated: null,
          })),
          ancestry: input.ancestry.map(() => null),
        };
        if (location.kind !== "git-worktree") return empty;
        const retained = yield* retainedObjects(location, true);
        if (retained === null) return empty;
        const live = (yield* Effect.result(registry.validate(location)))._tag === "Success";
        const headCommit = live ? yield* resolveCommit(location, "HEAD", location.cwd) : null;
        const targetCommit = input.targetRef
          ? yield* resolveCommit(location, input.targetRef, location.gitCommonDirectory!)
          : null;
        const known = (oid: string) =>
          isOid(oid) && (retained.has(oid) || oid === targetCommit || oid === headCommit);
        const count = (args: ReadonlyArray<string>) =>
          runRepositoryGit(location, ["rev-list", "--count", ...args]).pipe(
            Effect.map((result) => Number(result.stdout.trim())),
            Effect.map((value) => (Number.isFinite(value) ? value : null)),
            Effect.orElseSucceed(() => null),
          );
        const isAncestor = (ancestor: string, descendant: string) =>
          !known(ancestor) || !known(descendant)
            ? Effect.succeed(null)
            : runRepositoryGit(location, ["merge-base", "--is-ancestor", ancestor, descendant], {
                allowNonZeroExit: true,
              }).pipe(
                Effect.map((result) =>
                  result.exitCode === 0 ? true : result.exitCode === 1 ? false : null,
                ),
                Effect.orElseSucceed(() => null),
              );
        const ranges = yield* Effect.forEach(
          input.ranges,
          (range) => {
            const to = range.preferLiveHead && headCommit !== null ? headCommit : range.to;
            if (to === null || to === range.from || !known(range.from) || !known(to)) {
              return Effect.succeed({ commitCount: null, mergeCount: null, integrated: null });
            }
            return Effect.all(
              {
                commitCount: count([`${range.from}..${to}`]),
                mergeCount: count(["--merges", `${range.from}..${to}`]),
                integrated:
                  targetCommit === null ? Effect.succeed(null) : isAncestor(to, targetCommit),
              },
              { concurrency: 3 },
            );
          },
          { concurrency: 4 },
        );
        const ancestry = yield* Effect.forEach(
          input.ancestry,
          (pair) => isAncestor(pair.ancestor, pair.descendant),
          { concurrency: 4 },
        );
        return { headCommit, targetCommit, ranges, ancestry };
      }, wrap),
      rangeDiff: Effect.fn("SourceHistoryReader.rangeDiff")(function* (input) {
        const location = yield* authorizedLocation(input.threadId, input.locationId);
        if (location.kind !== "git-worktree")
          return yield* new SourceHistoryReadError({
            message: "This location has no Git source coverage.",
          });
        if (!isOid(input.fromCommit) || !isOid(input.toCommit))
          return yield* new SourceHistoryReadError({
            message: "Source diff revisions must be recorded full object IDs.",
          });
        const retained = yield* retainedObjects(location, false);
        if (retained === null)
          return yield* new SourceHistoryReadError({
            message: "The retained repository for this source location is unavailable.",
          });
        if (!retained.has(input.fromCommit) || !retained.has(input.toCommit))
          return yield* new SourceHistoryReadError({
            message: "The requested revisions are not retained for this source location.",
          });
        const pathArgs = input.file
          ? [input.file.path, ...(input.file.previousPath ? [input.file.previousPath] : [])].map(
              (path) => `:(top,literal)${path}`,
            )
          : [];
        const diffArgs = [
          "diff",
          "--find-renames",
          "--no-color",
          "--no-ext-diff",
          "--no-textconv",
          "--minimal",
          ...PATCH_RENDER_PREFIX_ARGS,
          ...(input.ignoreWhitespace ? ["--ignore-all-space"] : []),
        ];
        const stat = yield* runRepositoryGit(location, [
          ...diffArgs,
          "--numstat",
          "-z",
          input.fromCommit,
          input.toCommit,
          "--",
          ...pathArgs,
        ]);
        const files = parseReviewNumstat(stat.stdout);
        const patch =
          files.length === 0
            ? { stdout: "", stdoutTruncated: false }
            : yield* git.execute({
                operation: "SourceHistoryReader.rangeDiff",
                cwd: location.gitCommonDirectory!,
                args: [
                  `--git-dir=${location.gitCommonDirectory}`,
                  ...diffArgs,
                  "--patch",
                  input.fromCommit,
                  input.toCommit,
                  "--",
                  ...pathArgs,
                ],
                maxOutputBytes: input.file
                  ? RANGE_FILE_PATCH_MAX_OUTPUT_BYTES
                  : RANGE_PATCH_MAX_OUTPUT_BYTES,
                appendTruncationMarker: true,
              });
        return {
          diff: patch.stdout,
          diffHash: hash(
            [
              patch.stdout,
              ...files.map(
                (file) =>
                  `${file.path}\0${file.previousPath ?? ""}\0${file.additions}\0${file.deletions}`,
              ),
            ].join("\n\0"),
          ),
          truncated: patch.stdoutTruncated,
          files,
        };
      }, wrap),
    });
  }),
);
