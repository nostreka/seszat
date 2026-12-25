import {
  ConversationChangesError,
  type ConversationChangeDelivery,
  type ConversationChangeLocation,
  type ConversationChangeRange,
  type ConversationChangeRepository,
  type ConversationChangesInput,
  type ConversationChangesResult,
  type ConversationRangeDiffInput,
  type ConversationRangeDiffResult,
  type OrchestrationV2ThreadShell,
  type SourceBaseline,
  type ThreadId,
} from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { OneDevCli } from "@seszat/source-control-onedev/server/OneDevCli";
import { SourceHistoryReader } from "../sourceRecording/SourceHistoryReader.ts";
import { sameGitCommonDirectory } from "../sourceRecording/SourceLocationRegistry.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import {
  SourceLocationStore,
  type StoredSourceLocation,
} from "../sourceRecording/SourceLocationStore.ts";

/**
 * Whole-conversation Changes composed from retained source evidence of the thread and its
 * subagent descendants. Ranges come from recorded baselines and observed ref motion, never
 * from the conversation's latest cwd; patch text stays behind `rangeDiff`.
 */
export class ConversationChangesService extends Context.Service<
  ConversationChangesService,
  {
    readonly read: (
      input: ConversationChangesInput,
      /** An operator may only inspect this thread's local repositories, without querying remotes. */
      allowLocal?: (cwd: string) => Effect.Effect<boolean>,
    ) => Effect.Effect<ConversationChangesResult, ConversationChangesError>;
    readonly rangeDiff: (
      input: ConversationRangeDiffInput,
    ) => Effect.Effect<ConversationRangeDiffResult, ConversationChangesError>;
  }
>()("@seszat/server/review/ConversationChangesService") {}

interface Observation {
  readonly oid: string;
  readonly at: string;
}

interface Participant {
  readonly threadId: ThreadId;
  readonly origin: ConversationChangeLocation["origin"];
  readonly shell: OrchestrationV2ThreadShell | undefined;
}

interface LocationEvidence {
  readonly threadId: ThreadId;
  readonly origin: ConversationChangeLocation["origin"];
  readonly stored: StoredSourceLocation;
  /** The thread's earliest attachment observation; later run baselines refine turns only. */
  readonly baseline: SourceBaseline | null;
  readonly latestHead: Observation | null;
  readonly latestSnapshot: Observation | null;
}

/** Mutable while ancestry answers arrive; published as a contract range afterwards. */
interface RangeDraft {
  readonly threadId: ThreadId;
  readonly origin: ConversationChangeLocation["origin"];
  readonly locationId: ConversationChangeLocation["locationId"];
  readonly range: {
    -readonly [Key in keyof ConversationChangeRange]: ConversationChangeRange[Key];
  };
}

const ONEDEV_RECEIPT_LIMIT =
  "OneDev merge results (target tip before the merge and the resulting commit) are not exposed by the tod CLI; linked pull requests contribute their base, source head and merge strategy only.";

const fail = (message: string) => new ConversationChangesError({ message });

const emptyRange = (
  locationId: ConversationChangeLocation["locationId"],
  kind: ConversationChangeRange["kind"],
  title: string,
  from: Observation | string,
  to: Observation,
): RangeDraft["range"] => ({
  id: `${kind}:${locationId}:${typeof from === "string" ? from : from.oid}:${to.oid}`,
  kind,
  title,
  fromCommit: typeof from === "string" ? from : from.oid,
  toCommit: to.oid,
  observedAt: to.at,
  commitCount: null,
  mergeCount: null,
  integration: null,
  includedIn: null,
  delivery: null,
});

export const layer = Layer.effect(
  ConversationChangesService,
  Effect.gen(function* () {
    const recording = yield* SourceRecordingService;
    const store = yield* SourceLocationStore;
    const history = yield* SourceHistoryReader;
    const projections = yield* ProjectionStoreV2;
    const path = yield* Path.Path;
    const platform = yield* HostProcess.Platform;
    const oneDev = yield* OneDevCli;
    const oneDevHost = yield* oneDev.environment.pipe(
      Effect.map((env) => {
        try {
          return new URL(env.ONEDEV_SERVER_URL ?? "").host.toLowerCase();
        } catch {
          return null;
        }
      }),
    );
    const wrap = <A, E extends { readonly message: string }, R>(action: Effect.Effect<A, E, R>) =>
      action.pipe(Effect.mapError((error) => fail(error.message)));

    // Only subagent descendants belong to the conversation; forks are other conversations.
    const participants = Effect.fn("ConversationChangesService.participants")(function* (
      threadId: ThreadId,
    ) {
      const shell = yield* Effect.flatten(projections.readShellSnapshot({ familyOf: threadId }));
      const threads = [...shell.threads, ...shell.archivedThreads];
      const result: Array<Participant> = [
        { threadId, origin: "conversation", shell: threads.find((t) => t.id === threadId) },
      ];
      const seen = new Set<ThreadId>([threadId]);
      for (let index = 0; index < result.length; index++) {
        const parent = result[index]!.threadId;
        for (const thread of threads) {
          if (
            thread.lineage.parentThreadId === parent &&
            thread.lineage.relationshipToParent === "subagent" &&
            !seen.has(thread.id)
          ) {
            seen.add(thread.id);
            result.push({ threadId: thread.id, origin: "child", shell: thread });
          }
        }
      }
      return result;
    });

    const evidence = Effect.fn("ConversationChangesService.evidence")(function* (
      member: Participant,
      stored: StoredSourceLocation,
    ) {
      const locationId = stored.location.id;
      // Reconcile once with a zero-event read, then query only the latest head and snapshot
      // in reverse sequence order instead of paginating from sequence 0.
      const page = yield* recording.read({
        threadId: member.threadId,
        locationId,
        afterSequence: Number.MAX_SAFE_INTEGER,
        limit: 1,
      });
      const [observations, baseline] = yield* Effect.all(
        [
          store.latestObservations(locationId),
          history.origin({ threadId: member.threadId, locationId }),
        ],
        { concurrency: 2 },
      );
      return {
        threadId: member.threadId,
        origin: member.origin,
        stored: { location: page.location, health: page.health },
        baseline,
        latestHead: observations.latestHead,
        latestSnapshot: observations.latestSnapshot,
      } satisfies LocationEvidence;
    });

    const describeLocation = Effect.fn("ConversationChangesService.describeLocation")(function* (
      item: LocationEvidence,
      now: string,
    ) {
      const { location, health } = item.stored;
      const baseline = item.baseline;
      const targetRef = baseline?.targetRef ?? null;
      const from = baseline?.baseCommit ?? baseline?.headCommit ?? null;
      const fallbackHead: Observation | null =
        item.latestHead ??
        (baseline?.headCommit ? { oid: baseline.headCommit, at: baseline.capturedAt } : null);
      const facts = yield* history.inspect({
        threadId: item.threadId,
        locationId: location.id,
        targetRef,
        ranges:
          from !== null ? [{ from, to: fallbackHead?.oid ?? null, preferLiveHead: true }] : [],
        ancestry: [],
      });
      const live = facts.headCommit !== null;
      const head: Observation | null = live ? { oid: facts.headCommit!, at: now } : fallbackHead;
      const drafts: Array<RangeDraft> = [];
      const draft = (range: RangeDraft["range"]) =>
        drafts.push({
          threadId: item.threadId,
          origin: item.origin,
          locationId: location.id,
          range,
        });
      if (from && head && from !== head.oid) {
        const range = emptyRange(
          location.id,
          "committed",
          targetRef ? `Commits since ${targetRef}` : "Commits since attach",
          from,
          head,
        );
        const inspected = facts.ranges[0];
        if (inspected !== undefined) {
          range.commitCount = inspected.commitCount;
          range.mergeCount = inspected.mergeCount;
          range.integration =
            targetRef && facts.targetCommit && inspected.integrated !== null
              ? { targetRef, targetCommit: facts.targetCommit, integrated: inspected.integrated }
              : null;
        }
        draft(range);
      }
      if (baseline?.dirtyStatus && baseline.headCommit && baseline.snapshotCommit) {
        draft(
          emptyRange(
            location.id,
            "adopted",
            "Pre-existing changes at attach",
            baseline.headCommit,
            { oid: baseline.snapshotCommit, at: baseline.capturedAt },
          ),
        );
      }
      // A live working tree is served by review.getDiffPreview; retained ones keep
      // their last captured snapshot.
      if (!live && head && item.latestSnapshot) {
        draft(
          emptyRange(
            location.id,
            "uncommitted",
            "Uncommitted at last capture",
            head,
            item.latestSnapshot,
          ),
        );
      }
      const availability: ConversationChangeLocation["availability"] =
        location.kind === "forge-mirror" || health.state === "read-only"
          ? "read-only"
          : location.kind !== "git-worktree"
            ? "not-git"
            : live
              ? "live"
              : "retained";
      return { drafts, availability, branch: baseline?.branch ?? null };
    });

    const deliveriesFor = Effect.fn("ConversationChangesService.deliveriesFor")(function* (
      members: ReadonlyArray<Participant>,
      repositoryKey: string,
      cwd: string | null,
      limits: Set<string>,
    ) {
      const links = members.flatMap((member) =>
        (member.shell?.pullRequests ?? [])
          .filter((link) => repositoryKey === `${link.host.toLowerCase()}/${link.repository}`)
          .map((link) => ({ member, link })),
      );
      return yield* Effect.forEach(
        links,
        ({ member, link }) =>
          Effect.gen(function* () {
            const host = link.host.toLowerCase();
            const delivery: ConversationChangeDelivery = {
              threadId: member.threadId,
              repository: link.repository,
              number: link.number,
              url: link.url,
              state: link.snapshot?.state ?? "open",
              headCommit: null,
              baseCommit: null,
              mergeStrategy: null,
              targetHeadCommit: null,
              mergeCommit: null,
            };
            if (host !== oneDevHost) {
              limits.add(`Merge receipts are only read from OneDev; ${link.host} is not queried.`);
              return delivery;
            }
            const reference = `${link.repository}#${link.number}`;
            if (cwd === null) {
              limits.add(
                `Pull request ${reference} was not queried: no repository directory remains for it.`,
              );
              return delivery;
            }
            const summary = yield* oneDev
              .getPullRequest({ cwd, reference })
              .pipe(Effect.orElseSucceed(() => null));
            if (summary === null) {
              limits.add(`Pull request ${reference} could not be read from OneDev.`);
              return delivery;
            }
            limits.add(ONEDEV_RECEIPT_LIMIT);
            return {
              ...delivery,
              state: summary.state,
              headCommit: summary.headCommit,
              baseCommit: summary.baseCommit,
              mergeStrategy: summary.mergeStrategy,
            };
          }),
        { concurrency: 4 },
      );
    });

    const read: ConversationChangesService["Service"]["read"] = Effect.fn(
      "ConversationChangesService.read",
    )(function* (input, allowLocal) {
      const limits = new Set<string>();
      const now = DateTime.formatIso(yield* DateTime.now);
      const members: Participant[] = allowLocal
        ? [{ threadId: input.threadId, origin: "conversation", shell: undefined }]
        : yield* participants(input.threadId);
      const evidences: Array<LocationEvidence> = [];
      for (const member of members) {
        for (const stored of yield* recording.list(member.threadId)) {
          if (
            allowLocal &&
            (stored.location.kind !== "git-worktree" || !(yield* allowLocal(stored.location.cwd)))
          )
            continue;
          if (evidences.some((item) => item.stored.location.id === stored.location.id)) continue;
          evidences.push(yield* evidence(member, stored));
        }
      }
      const groups: Array<{
        id: string;
        readonly items: Array<LocationEvidence>;
      }> = [];
      for (const item of evidences) {
        const group = groups.find((candidate) =>
          candidate.items.every((existing) =>
            sameGitCommonDirectory(platform, existing.stored.location, item.stored.location),
          ),
        );
        if (group !== undefined) {
          group.items.push(item);
          if (
            item.stored.location.gitCommonDirectoryIdentity !== null &&
            /^btrfs-[0-9a-f]+:/u.test(item.stored.location.gitCommonDirectoryIdentity)
          ) {
            group.id = item.stored.location.gitCommonDirectoryIdentity;
          }
          continue;
        }
        groups.push({
          id: item.stored.location.gitCommonDirectoryIdentity ?? item.stored.location.id,
          items: [item],
        });
      }
      const repositories: Array<ConversationChangeRepository> = [];
      const claimedRepositoryKeys = new Set<string>();
      for (const { id, items } of groups) {
        const identity =
          items.find((item) => item.baseline?.repository)?.baseline?.repository ?? null;
        const repositoryKey = identity?.canonicalKey.toLowerCase() ?? null;
        if (repositoryKey) claimedRepositoryKeys.add(repositoryKey);
        const locations: Array<ConversationChangeLocation> = [];
        const drafts: Array<RangeDraft> = [];
        for (const item of items) {
          const described = yield* describeLocation(item, now);
          drafts.push(...described.drafts);
          locations.push({
            threadId: item.threadId,
            origin: item.origin,
            locationId: item.stored.location.id,
            cwd: item.stored.location.cwd,
            kind: item.stored.location.kind,
            availability: described.availability,
            branch: described.branch,
            coverage: item.stored.health,
            ranges: described.drafts.map((entry) => entry.range),
          });
        }
        // A retained repository's main checkout still lets tod infer the project.
        const receiptCwd =
          locations.find((location) => location.availability === "live")?.cwd ??
          items
            .map((item) => item.stored.location.gitCommonDirectory)
            .map((directory) =>
              directory !== null && path.basename(directory) === ".git"
                ? path.dirname(directory)
                : null,
            )
            .find((directory) => directory !== null) ??
          null;
        const deliveries = repositoryKey
          ? yield* deliveriesFor(members, repositoryKey, receiptCwd, limits)
          : [];
        const committed = drafts.filter((entry) => entry.range.kind === "committed");
        const merged = deliveries.filter(
          (delivery) => delivery.state === "merged" && delivery.headCommit !== null,
        );
        const questions: Array<{
          readonly ancestor: string;
          readonly descendant: string;
          readonly apply: (answer: boolean | null) => void;
        }> = [];
        // `includedIn` is a containment claim: B's base is at or before A's base and B's
        // head contains A's head. Identical ranges contain each other; the child (or
        // later-listed) one yields so the work is not shown twice.
        for (let i = 0; i < committed.length; i++)
          for (let j = 0; j < committed.length; j++) {
            if (i === j) continue;
            const a = committed[i]!,
              b = committed[j]!;
            const identical =
              a.range.fromCommit === b.range.fromCommit && a.range.toCommit === b.range.toCommit;
            if (identical && (a.origin === "conversation" || (b.origin === "child" && i < j)))
              continue;
            const answers = { head: identical, base: identical };
            const settle = () => {
              if (answers.head && answers.base && a.range.includedIn === null)
                a.range.includedIn = b.range.id;
            };
            if (identical) {
              settle();
              continue;
            }
            if (a.range.toCommit !== b.range.toCommit)
              questions.push({
                ancestor: a.range.toCommit,
                descendant: b.range.toCommit,
                apply: (answer) => {
                  answers.head = answer === true;
                  settle();
                },
              });
            else answers.head = true;
            if (a.range.fromCommit !== b.range.fromCommit)
              questions.push({
                ancestor: b.range.fromCommit,
                descendant: a.range.fromCommit,
                apply: (answer) => {
                  answers.base = answer === true;
                  settle();
                },
              });
            else answers.base = true;
          }
        for (const entry of committed)
          for (const delivery of merged) {
            if (delivery.headCommit === entry.range.toCommit) {
              entry.range.delivery ??= delivery;
              continue;
            }
            questions.push({
              ancestor: entry.range.toCommit,
              descendant: delivery.headCommit!,
              apply: (answer) => {
                if (answer) entry.range.delivery ??= delivery;
              },
            });
          }
        const witness = committed[0];
        if (witness && questions.length) {
          const uniquePairs: Array<{ readonly ancestor: string; readonly descendant: string }> = [];
          const pairIndices = new Map<string, number>();
          const questionIndices = questions.map((question) => {
            const key = `${question.ancestor}\0${question.descendant}`;
            let index = pairIndices.get(key);
            if (index === undefined) {
              index = uniquePairs.length;
              pairIndices.set(key, index);
              uniquePairs.push({ ancestor: question.ancestor, descendant: question.descendant });
            }
            return index;
          });
          const facts = yield* history.inspect({
            threadId: witness.threadId,
            locationId: witness.locationId,
            targetRef: null,
            ranges: [],
            ancestry: uniquePairs,
          });
          questions.forEach((question, index) =>
            question.apply(facts.ancestry[questionIndices[index]!] ?? null),
          );
        }
        const matched = new Set(committed.map((entry) => entry.range.delivery));
        repositories.push({
          id,
          name:
            identity?.displayName ??
            identity?.canonicalKey ??
            path.basename(items[0]!.stored.location.cwd),
          repository: identity,
          locations,
          unmatchedDeliveries: deliveries.filter((delivery) => !matched.has(delivery)),
        });
      }
      // A linked pull request without recorded source still names its repository.
      for (const member of members) {
        for (const link of member.shell?.pullRequests ?? []) {
          const key = `${link.host.toLowerCase()}/${link.repository}`;
          if (claimedRepositoryKeys.has(key)) continue;
          claimedRepositoryKeys.add(key);
          repositories.push({
            id: key,
            name: link.repository,
            repository: null,
            locations: [],
            unmatchedDeliveries: yield* deliveriesFor(members, key, null, limits),
          });
        }
      }
      return {
        threadId: input.threadId,
        generatedAt: yield* DateTime.now,
        repositories,
        limits: [...limits],
      };
    }, wrap);

    return ConversationChangesService.of({
      read,
      rangeDiff: Effect.fn("ConversationChangesService.rangeDiff")(
        (input) => history.rangeDiff(input),
        wrap,
      ),
    });
  }),
);
