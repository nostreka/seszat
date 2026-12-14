import { assert, it } from "@effect/vitest";
import { CommandId, RunId, ThreadId, type ConversationLocationOperation } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ConversationLocationStore, layer as storeLayer } from "./ConversationLocationStore.ts";

const threadId = ThreadId.make("thread:location-revisions");
const runId = RunId.make("run:location-revisions:1");
const layer = storeLayer.pipe(Layer.provide(SqlitePersistence.layerMemory));
const at = (second: number) => `2026-12-14T10:00:${String(second).padStart(2, "0")}.000Z`;
const publish = (store: ConversationLocationStore["Service"], revision: number) =>
  store.publish({
    attachments: [],
    snapshot: {
      threadId,
      revision,
      createdAt: at(0),
      executionCwd: "/neutral",
      locations: [],
    },
  });

// Catches: a fork, an instruction read or a checkpoint restore adopting a revision that was
// selected or bound during a run but that the run's agent had not received at that moment.
it.effect("separates the desired, delivered and checkpoint revisions of a run", () =>
  Effect.gen(function* () {
    const store = yield* ConversationLocationStore;
    yield* publish(store, 1);
    yield* store.bindRun({ threadId, runId, revision: 1 });
    // A checkpoint taken before the provider accepted the turn still belongs to its start context.
    assert.equal((yield* store.deliveredForRun(threadId, runId, Date.parse(at(5))))?.revision, 1);
    yield* store.markApplied({ threadId, runId, revision: 1, appliedAt: at(10) });

    // Bound for a resume of the same run, but not handed to its agent yet.
    yield* publish(store, 2);
    yield* store.bindRun({ threadId, runId, revision: 2 });
    // Selected for later turns only.
    yield* publish(store, 3);
    assert.equal((yield* store.current(threadId))?.revision, 3);
    assert.equal((yield* store.forRun(threadId, runId))?.revision, 2);
    assert.equal((yield* store.deliveredForRun(threadId, runId))?.revision, 1);

    yield* store.markApplied({ threadId, runId, revision: 2, appliedAt: at(30) });
    assert.equal((yield* store.deliveredForRun(threadId, runId))?.revision, 2);
    assert.equal((yield* store.deliveredForRun(threadId, runId, Date.parse(at(20))))?.revision, 1);
    assert.equal((yield* store.deliveredForRun(threadId, runId, Date.parse(at(30))))?.revision, 2);
    assert.isNull(yield* store.deliveredForRun(threadId, RunId.make("run:other")));
  }).pipe(Effect.provide(layer)),
);

// Catches: a change that failed after its revision was published scrolling out of the listed
// operations, where it keeps blocking file restore but can no longer be seen or retried.
it.effect("keeps a failure after publication listed behind newer operations", () =>
  Effect.gen(function* () {
    const store = yield* ConversationLocationStore;
    const operation = (id: string, second: number): ConversationLocationOperation => ({
      commandId: CommandId.make(id),
      threadId,
      change: { type: "refresh" },
      requestedAt: at(second),
      status: "pending",
      preparation: null,
      revision: null,
      attachmentId: null,
      sourceRunId: null,
      continuationRunId: null,
      error: null,
    });
    const published = operation("published-then-failed", 0);
    const unpublished = operation("failed-before-publication", 1);
    yield* store.createOperation(published);
    yield* store.createOperation(unpublished);
    yield* store.updateOperation({ ...published, status: "failed", revision: 1, error: "sync" });
    yield* store.updateOperation({ ...unpublished, status: "failed", error: "setup" });
    for (let index = 0; index < 50; index += 1) {
      const next = operation(`later-${index}`, 2);
      yield* store.createOperation(next);
      yield* store.updateOperation({ ...next, status: "ready", revision: index + 2 });
    }
    const listed = (yield* store.operations(threadId)).map(({ commandId }) => commandId);
    assert.lengthOf(listed, 51);
    assert.include(listed, published.commandId);
    assert.notInclude(listed, unpublished.commandId);
  }).pipe(Effect.provide(layer)),
);
