import { assert, it } from "@effect/vitest";
import { CommandId } from "@seszat/contracts";
import * as Effect from "effect/Effect";

import { decodeTask, delegated, eventually } from "./RemoteDelegationRestart.testkit.ts";

type Lab = Effect.Success<ReturnType<typeof delegated>>;

const statuses = (lab: Lab) =>
  Effect.map(lab.child, ({ runs }) => runs.map((run) => run.status as string));
const failures = (lab: Lab) =>
  Effect.map(statuses(lab), (seen) => seen.filter((status) => status === "failed"));

/** Calls a tool as the parent does, and shows what it said if it refused. */
const accepted = Effect.fn(function* (lab: Lab, name: string, args: Record<string, unknown> = {}) {
  const reply = yield* lab.call(name, { taskId: lab.task.taskId, ...args });
  assert.isFalse(reply.isError, JSON.stringify(reply.content));
  return reply;
});

const send = Effect.fn(function* (lab: Lab, message: string) {
  const sent = yield* accepted(lab, "delegate_task", { task: message, clientRequestId: message });
  return (yield* decodeTask(sent.structuredContent)).taskId;
});

/** A follow-up under the same task, which works until the task is closed. */
const followUp = Effect.fn(function* (lab: Lab, message: string) {
  const taskId = yield* send(lab, message);
  yield* lab.childRunning(message);
  yield* lab.boxHost.finish;
  assert.equal((yield* lab.result(taskId)).status, "completed");
  const { runs, thread } = yield* lab.child;
  assert.deepEqual(runs.at(-1)?.modelSelection, runs[0]?.modelSelection);
  assert.isNull(thread.deletedAt);
});

/** Only a close ends the task, and then nothing can use its model again. */
const close = Effect.fn(function* (lab: Lab) {
  yield* lab.askParent("Close it");
  yield* accepted(lab, "task_close");
  assert.deepInclude(yield* lab.status(), { closed: true });
  const { routing } = yield* lab.onBox;
  yield* routing.reconcile;
  assert.lengthOf((yield* routing.getState).allocations, 0);
  const refused = yield* lab.call("delegate_task", {
    taskId: lab.task.taskId,
    task: "Too late",
    clientRequestId: "Too late",
  });
  assert.isTrue(refused.isError);
});

const stopByPerson = Effect.fn(function* (lab: Lab) {
  yield* (yield* lab.onBox).orchestrator.dispatch({
    type: "thread.stop",
    commandId: CommandId.make("stop-by-person"),
    threadId: lab.childId,
  });
});

/** Nothing starts for a second, in which a continuation would. */
const staysStopped = Effect.fn(function* (lab: Lab) {
  const before = (yield* lab.child).runs.length;
  yield* lab.hurryUntil("a second", Effect.sleep("1 second"), () => true);
  const seen = yield* statuses(lab);
  assert.lengthOf(seen, before);
  assert.isTrue(
    seen.every((status) => ["cancelled", "interrupted", "failed"].includes(status)),
    seen.join(),
  );
});

const places = [
  { where: "another computer", sameComputer: false },
  { where: "the same computer", sameComputer: true },
] as const;

// seszat#fp2w: the update that ended the children also moved their host to another coordinator.
it.live.each(
  places.flatMap((place) =>
    (["update", "kill"] as const).flatMap((how) =>
      (["the same", "another"] as const).map((coordinator) => ({ ...place, how, coordinator })),
    ),
  ),
)(
  "a child on $where cut by an $how continues with $coordinator coordinator and answers once",
  ({ sameComputer, how, coordinator }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated({ sameComputer });
        yield* lab.stop("box", how);
        if (coordinator === "another") yield* lab.forgetAllocations;
        yield* lab.start("box");
        yield* lab.childRunning("Continue where you left off");
        assert.deepInclude(yield* lab.status(), { status: "running", closed: false });
        yield* lab.boxHost.finish;
        assert.deepInclude(yield* lab.result(), { status: "completed", result: "All done" });
        assert.deepEqual(yield* statuses(lab), ["cancelled", "completed"]);
        assert.lengthOf(yield* lab.handedBack, 1);
        yield* followUp(lab, "And again");
        yield* close(lab);
      }),
    ),
  40_000,
);

it.live.each(places)(
  "a child on $where, idle between turns, takes a follow-up after moving to another coordinator",
  ({ sameComputer }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated({ sameComputer });
        yield* lab.boxHost.finish;
        assert.equal((yield* lab.result()).status, "completed");
        yield* lab.stop("box", "update");
        yield* lab.forgetAllocations;
        yield* lab.start("box");
        yield* lab.askParent("Follow up on it");
        yield* followUp(lab, "And again");
        assert.deepEqual(yield* statuses(lab), ["completed", "completed"]);
      }),
    ),
  40_000,
);

it.live(
  "a child continues while its parent is offline, which then gets one result",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated();
        yield* lab.stop("laptop", "update");
        yield* lab.stop("box", "update");
        yield* lab.forgetAllocations;
        yield* lab.start("box");
        yield* lab.childRunning("Continue where you left off");
        yield* lab.boxHost.finish;
        yield* eventually("the child's answer", statuses(lab), (seen) => seen[1] === "completed");
        yield* lab.start("laptop");
        assert.deepInclude(yield* lab.result(), { status: "completed", result: "All done" });
        assert.lengthOf(yield* lab.handedBack, 1);
      }),
    ),
  40_000,
);

it.live.each(["update", "kill"] as const)(
  "a child works on through its parent's %s, which then gets one result",
  (how) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated();
        yield* lab.stop("laptop", how);
        yield* lab.start("laptop");
        assert.deepInclude(yield* lab.status(), { status: "running", closed: false });
        yield* lab.boxHost.finish;
        assert.deepInclude(yield* lab.result(), { status: "completed", result: "All done" });
        assert.deepEqual(yield* statuses(lab), ["completed"]);
        assert.lengthOf(yield* lab.handedBack, 1);
      }),
    ),
  40_000,
);

it.live.each(
  places.flatMap((place) =>
    (["the parent", "the person"] as const).flatMap((who) =>
      (["update", "kill"] as const).map((how) => ({ ...place, who, how })),
    ),
  ),
)(
  "a child on $where that $who stopped just before an $how stays stopped",
  ({ sameComputer, who, how }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated({ sameComputer });
        if (who === "the parent") yield* accepted(lab, "task_cancel");
        else yield* stopByPerson(lab);
        yield* lab.stop("box", how);
        yield* lab.forgetAllocations;
        yield* lab.start("box");
        const { status } = yield* lab.result();
        assert.include(["cancelled", "interrupted"], status);
        yield* staysStopped(lab);
        assert.lengthOf(yield* statuses(lab), 1);
      }),
    ),
  40_000,
);

it.live(
  "a task cancelled while its host was down is stopped there once it is back",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated();
        yield* lab.stop("box", "update");
        yield* accepted(lab, "task_cancel");
        yield* lab.forgetAllocations;
        yield* lab.start("box");
        yield* eventually("the child stopped", statuses(lab), (seen) =>
          seen.every((status) => status === "cancelled" || status === "interrupted"),
        );
        // A continuation may have started before the cancel arrived, and ends with it.
        yield* Effect.sleep("500 millis");
        yield* staysStopped(lab);
        assert.equal((yield* lab.result()).status, "cancelled");
      }),
    ),
  40_000,
);

// It used to be reported as cancelled without a reason, and its host refused every later message.
it.live.each(places)(
  "a child on $where that cannot continue tells its parent why and still takes a follow-up",
  ({ sameComputer }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated({ sameComputer });
        yield* lab.stop("box", "update");
        lab.boxHost.provider.refuses = true;
        yield* lab.start("box");
        yield* lab.hurryUntil("a failed start", statuses(lab), (seen) => seen.includes("failed"));
        assert.deepInclude(yield* lab.status(), { status: "running", closed: false });
        yield* lab.hurryUntil("the last try", failures(lab), (seen) => seen.length === 3);
        const { status, result } = yield* lab.result();
        assert.equal(status, "failed");
        assert.include(result, "The provider is signed out.");
        assert.lengthOf(yield* lab.handedBack, 1);
        assert.deepInclude(yield* lab.status(), { status: "failed", closed: false });
        lab.boxHost.provider.refuses = false;
        yield* followUp(lab, "Signed in again");
        yield* close(lab);
      }),
    ),
  40_000,
);

it.live.each(places)(
  "a child on $where stopped between two tries to continue is not tried again",
  ({ sameComputer }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated({ sameComputer });
        yield* lab.stop("box", "update");
        lab.boxHost.provider.refuses = true;
        yield* lab.start("box");
        yield* lab.hurryUntil("a failed start", statuses(lab), (seen) => seen.includes("failed"));
        // `task_cancel` finds no run to interrupt here on the same computer; Stop and close hold.
        if (sameComputer) yield* stopByPerson(lab);
        else yield* accepted(lab, "task_cancel");
        lab.boxHost.provider.refuses = false;
        yield* staysStopped(lab);
        assert.lengthOf(yield* failures(lab), 1);
      }),
    ),
  40_000,
);

it.live.each(places)(
  "a child on $where that never started keeps its model for a follow-up until its task is closed",
  ({ sameComputer }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated({ sameComputer, refuseFirstStart: true });
        yield* lab.hurryUntil("a failed start", statuses(lab), (seen) => seen.includes("failed"));
        assert.equal((yield* lab.result()).status, "failed");
        // It holds no share of a budget meanwhile: that takes an open run.
        const { routing } = yield* lab.onBox;
        yield* routing.reconcile;
        assert.deepEqual(
          (yield* routing.getState).allocations.map(({ state }) => state),
          ["idle"],
        );
        lab.boxHost.provider.refuses = false;
        yield* followUp(lab, "Signed in again");
        yield* close(lab);
      }),
    ),
  40_000,
);

it.live.each(places)(
  "a child on $where whose model an earlier version gave up takes a follow-up, unless closed",
  ({ sameComputer }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const lab = yield* delegated({ sameComputer });
        yield* lab.boxHost.finish;
        assert.equal((yield* lab.result()).status, "completed");
        // What a start that failed after the move left behind, up to 1.2.65.
        const giveUp = Effect.gen(function* () {
          const { sql } = yield* lab.onBox;
          yield* sql`UPDATE model_routing_allocations
            SET release_requested = 2, settlement = 'startFailed'`;
          yield* lab.stop("box", "update");
          yield* lab.forgetAllocations;
          yield* lab.start("box");
        });
        yield* giveUp;
        yield* lab.askParent("Follow up on it");
        yield* followUp(lab, "And again");
        yield* close(lab);
        yield* giveUp;
        assert.deepEqual(
          yield* (yield* lab.onBox).sql`SELECT release_requested FROM model_routing_allocations`,
          [{ release_requested: 2 }],
        );
      }),
    ),
  40_000,
);
