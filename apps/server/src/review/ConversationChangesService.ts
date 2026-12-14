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
  type SourceRecordingEvent,
  type ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { OneDevCli } from "@seszat/source-control-onedev/server/OneDevCli";
import { SourceHistoryReader } from "../sourceRecording/SourceHistoryReader.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import type { StoredSourceLocation } from "../sourceRecording/SourceLocationStore.ts";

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

const observedHead = (event: SourceRecordingEvent): string | null => {
  switch (event.payload.type) {
    case "reflog":
      return event.payload.newOid;
    case "checkpoint":
      return event.payload.headCommit;
    case "reference-transaction": {
      if (event.payload.phase !== "committed") return null;
      const head = event.payload.updates.find((update) => update.ref === "HEAD");
      // A symbolic update (ref:<target>) attaches HEAD without naming a commit.
      return head && !/^0+$/.test(head.newOid) && !head.newOid.startsWith("ref:")
        ? head.newOid
        : null;
    }
    default:
      return null;
  }
};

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
    const history = yield* SourceHistoryReader;
    const projections = yield* ProjectionStoreV2;
    const path = yield* Path.Path;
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
      const shell = yield* projections.getShellSnapshot();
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
      let page = yield* recording.read({ threadId: member.threadId, locationId, limit: 200 });
      const baseline = yield* history.origin({ threadId: member.threadId, locationId });
      let latestHead: Observation | null = null;
      let latestSnapshot: Observation | null = null;
      for (;;) {
        for (const event of page.events) {
          const head = observedHead(event);
          if (head !== null) latestHead = { oid: head, at: event.observedAt };
          if (
            event.payload.type === "checkpoint" &&
            event.payload.error === null &&
            event.payload.snapshotCommit !== null
          )
            latestSnapshot = { oid: event.payload.snapshotCommit, at: event.observedAt };
        }
        if (page.nextSequence === null) break;
        page = yield* recording.read({
          threadId: member.threadId,
          locationId,
          afterSequence: page.nextSequence,
          limit: 200,
        });
      }
      return {
        threadId: member.threadId,
        origin: member.origin,
        stored: { location: page.location, health: page.health },
        baseline,
        latestHead,
        latestSnapshot,
      } satisfies LocationEvidence;
    });

    const describeLocation = Effect.fn("ConversationChangesService.describeLocation")(function* (
      item: LocationEvidence,
      now: string,
    ) {
      const { location, health } = item.stored;
      const baseline = item.baseline;
      const targetRef = baseline?.targetRef ?? null;
      const probe = yield* history.inspect({
        threadId: item.threadId,
        locationId: location.id,
        targetRef,
        ranges: [],
        ancestry: [],
      });
      const live = probe.headCommit !== null;
      const head: Observation | null = live
        ? { oid: probe.headCommit!, at: now }
        : (item.latestHead ??
          (baseline?.headCommit ? { oid: baseline.headCommit, at: baseline.capturedAt } : null));
      const drafts: Array<RangeDraft> = [];
      const draft = (range: RangeDraft["range"]) =>
        drafts.push({
          threadId: item.threadId,
          origin: item.origin,
          locationId: location.id,
          range,
        });
      const from = baseline?.baseCommit ?? baseline?.headCommit ?? null;
      if (from && head && from !== head.oid) {
        draft(
          emptyRange(
            location.id,
            "committed",
            targetRef ? `Commits since ${targetRef}` : "Commits since attach",
            from,
            head,
          ),
        );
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
      const committed = drafts.filter((entry) => entry.range.kind === "committed");
      if (committed.length) {
        const facts = yield* history.inspect({
          threadId: item.threadId,
          locationId: location.id,
          targetRef,
          ranges: committed.map((entry) => ({
            from: entry.range.fromCommit,
            to: entry.range.toCommit,
          })),
          ancestry: [],
        });
        committed.forEach((entry, index) => {
          const range = facts.ranges[index]!;
          entry.range.commitCount = range.commitCount;
          entry.range.mergeCount = range.mergeCount;
          entry.range.integration =
            targetRef && facts.targetCommit && range.integrated !== null
              ? { targetRef, targetCommit: facts.targetCommit, integrated: range.integrated }
              : null;
        });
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
      const deliveries: Array<ConversationChangeDelivery> = [];
      for (const member of members) {
        for (const link of member.shell?.pullRequests ?? []) {
          const host = link.host.toLowerCase();
          if (repositoryKey !== `${host}/${link.repository}`) continue;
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
            deliveries.push(delivery);
            continue;
          }
          const reference = `${link.repository}#${link.number}`;
          if (cwd === null) {
            limits.add(
              `Pull request ${reference} was not queried: no repository directory remains for it.`,
            );
            deliveries.push(delivery);
            continue;
          }
          const summary = yield* oneDev
            .getPullRequest({ cwd, reference })
            .pipe(Effect.orElseSucceed(() => null));
          if (summary === null) {
            limits.add(`Pull request ${reference} could not be read from OneDev.`);
            deliveries.push(delivery);
            continue;
          }
          limits.add(ONEDEV_RECEIPT_LIMIT);
          deliveries.push({
            ...delivery,
            state: summary.state,
            headCommit: summary.headCommit,
            baseCommit: summary.baseCommit,
            mergeStrategy: summary.mergeStrategy,
          });
        }
      }
      return deliveries;
    });

    const read: ConversationChangesService["Service"]["read"] = Effect.fn(
      "ConversationChangesService.read",
    )(function* (input) {
      const limits = new Set<string>();
      const now = DateTime.formatIso(yield* DateTime.now);
      const members = yield* participants(input.threadId);
      const evidences: Array<LocationEvidence> = [];
      for (const member of members) {
        for (const stored of yield* recording.list(member.threadId)) {
          if (evidences.some((item) => item.stored.location.id === stored.location.id)) continue;
          evidences.push(yield* evidence(member, stored));
        }
      }
      const groups = new Map<string, Array<LocationEvidence>>();
      for (const item of evidences) {
        const key = item.stored.location.gitCommonDirectoryIdentity ?? item.stored.location.id;
        groups.set(key, [...(groups.get(key) ?? []), item]);
      }
      const repositories: Array<ConversationChangeRepository> = [];
      const claimedRepositoryKeys = new Set<string>();
      for (const [id, items] of groups) {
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
          const facts = yield* history.inspect({
            threadId: witness.threadId,
            locationId: witness.locationId,
            targetRef: null,
            ranges: [],
            ancestry: questions,
          });
          questions.forEach((question, index) => question.apply(facts.ancestry[index] ?? null));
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
