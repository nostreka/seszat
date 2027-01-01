import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2Run,
  ProjectId,
  ProviderInstanceId,
  RUN_STOPPED_BY_PROVIDER_REASON,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import { makeRun, makeThread } from "../../testkit/PersistenceFixtures.ts";
import {
  makeScheduledTaskServiceLayer,
  type ScheduledTaskDepsOptions,
} from "../../testkit/ScheduledTaskHarness.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ScheduledTaskService from "./ScheduledTaskService.ts";

const projectId = ProjectId.make("project:test");
const threadId = ThreadId.make("thread:background");
const taskId = ScheduledTaskId.make("task:background");
const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" } as const;
const START = "2026-09-09T12:00:00.000Z";
const RESET = "2026-09-10T12:00:00.000Z";

const input = {
  id: taskId,
  title: "Nightly repairs",
  prompt: "Repair what broke",
  enabled: true,
  background: true,
  schedule: { type: "interval", everyMs: 3_600_000 },
  projectId,
  threadId,
  workspaceStrategy: { type: "root" },
  modelSelection,
  runtimeMode: "full-access",
  interactionMode: "default",
} as const;

// SQLite answers in real time, which the test clock does not advance.
const until = <A, E, R>(read: Effect.Effect<A, E, R>, done: (value: A) => boolean) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 1_000; attempt += 1) {
      const value = yield* read;
      if (done(value)) return value;
      yield* TestClock.withLive(Effect.sleep("5 millis"));
    }
    return yield* Effect.die("The expected state never came.");
  });

const failures = Effect.gen(function* () {
  const service = yield* ScheduledTaskService.ScheduledTaskService;
  const first = yield* service.subscribeList({ includeFailures: true }).pipe(Stream.runHead);
  return Option.getOrThrow(first).tasks.find((task) => task.id === taskId)?.failures;
});

const openCount = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql`SELECT 1 FROM scheduled_task_occurrences WHERE failure IS NULL`;
  return rows.length;
});
const settled = until(openCount, (count) => count === 0);

let eventNumber = 0;
const write = (...events: ReadonlyArray<Record<string, unknown> & { readonly type: string }>) =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const occurredAt = yield* DateTime.now;
    yield* sink.write({
      events: events.map(
        (event) =>
          ({
            id: EventId.make(`test:${(eventNumber += 1)}`),
            threadId,
            occurredAt,
            ...event,
          }) as unknown as OrchestrationV2DomainEvent,
      ),
    });
  });

const seedThread = (id = threadId) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    yield* write({
      type: "thread.created",
      threadId: id,
      payload: makeThread(id, now, { projectId }),
    });
  });

/** Starts the task by hand and returns its run, which the test then ends. */
const startRun = Effect.gen(function* () {
  const service = yield* ScheduledTaskService.ScheduledTaskService;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  yield* service.runNow({ id: taskId });
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
  return runs.at(-1)!;
});

const endRun = (run: OrchestrationV2Run, patch: Partial<OrchestrationV2Run>) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    yield* write({
      type: "run.updated",
      payload: { ...run, startedAt: now, completedAt: now, ...patch },
    });
  });

const item = (run: OrchestrationV2Run, fields: Record<string, unknown>) =>
  Effect.gen(function* () {
    const now = yield* DateTime.now;
    yield* write({
      type: "turn-item.updated",
      payload: {
        id: TurnItemId.make(`item:${(eventNumber += 1)}`),
        threadId,
        runId: run.id,
        nodeId: run.rootNodeId,
        providerThreadId: run.providerThreadId,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 99,
        status: "completed",
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        ...fields,
      },
    });
  });

const withService = <A, E>(
  test: Effect.Effect<
    A,
    E,
    | SqlClient.SqlClient
    | ScheduledTaskService.ScheduledTaskService
    | ThreadManagementService.ThreadManagementService
    | EventSink.EventSinkV2
    | EffectWorker.OrchestrationEffectWorkerV2
  >,
  options: Omit<ScheduledTaskDepsOptions, "sql"> = {},
) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    return yield* test.pipe(Effect.provide(makeScheduledTaskServiceLayer({ sql, ...options })));
  });

const idle = { scheduler: { register: () => Effect.void } } as const;

const setUp = Effect.gen(function* () {
  yield* TestClock.setTime(Date.parse(START));
  yield* seedThread();
  yield* (yield* ScheduledTaskService.ScheduledTaskService).upsert(input);
});

it.effect(
  "a background failure outlives a later success and a restart, for subscribers that ask",
  () =>
    Effect.gen(function* () {
      const failed = [{ at: START, threadId, kind: "failed" }];
      yield* withService(
        Effect.gen(function* () {
          yield* setUp;
          const service = yield* ScheduledTaskService.ScheduledTaskService;
          yield* endRun(yield* startRun, { status: "failed" });
          yield* settled;
          assert.deepEqual(yield* failures, failed as never);

          yield* TestClock.adjust("1 minute");
          yield* endRun(yield* startRun, { status: "completed" });
          yield* settled;
          assert.deepEqual(yield* failures, failed as never);
          const legacy = Option.getOrThrow(yield* service.subscribeList({}).pipe(Stream.runHead));
          assert.notProperty(legacy.tasks[0], "failures");
        }),
        idle,
      );
      yield* withService(
        Effect.gen(function* () {
          assert.deepEqual(yield* failures, failed as never);
        }),
        idle,
      );
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a person's Stop is not a failure", () =>
  Effect.gen(function* () {
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    yield* withService(
      Effect.gen(function* () {
        yield* setUp;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        yield* startRun;
        yield* worker.drain();
        yield* until(threads.getThreadRecords(threadId, ["providerTurns"]), ({ providerTurns }) =>
          providerTurns.some((turn) => turn.status === "running"),
        );
        yield* threads.interruptThread({
          scope: { person: null, purpose: "control" },
          commandId: CommandId.make("command:stop"),
          threadId,
        });
        yield* worker.drain();
        yield* settled;
        const [task] = (yield* service.list()).tasks;
        assert.equal(task?.lastRunError, "The run was stopped.");
        assert.deepEqual(yield* failures, []);
      }),
      {
        ...idle,
        adapters: [
          makeCapturingCodexAdapter(turns, {
            response: "ok",
            modelSelection,
            holdTurn: Effect.never,
          }),
        ],
      },
    );
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each([
  { name: "the provider stopped it", status: "interrupted", result: true, recorded: true },
  { name: "it was stopped without a reason", status: "interrupted", recorded: false },
  { name: "a restart cut it for good", status: "cancelled", recorded: true },
  { name: "its queued message was removed", status: "cancelled", unstarted: true, recorded: false },
] as const)("when $name, a failure is recorded: $recorded", (ending) =>
  withService(
    Effect.gen(function* () {
      yield* setUp;
      const run = yield* startRun;
      if ("result" in ending)
        yield* item(run, {
          type: "run_interrupt_result",
          status: "interrupted",
          message: RUN_STOPPED_BY_PROVIDER_REASON,
        });
      yield* endRun(run, {
        status: ending.status,
        ...("unstarted" in ending ? { startedAt: null } : {}),
      });
      yield* settled;
      assert.lengthOf((yield* failures) ?? [], ending.recorded ? 1 : 0);
    }),
    idle,
  ).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each([
  { resume: "completed", recorded: false },
  { resume: "failed", recorded: true },
  { resume: "turned off", recorded: false },
] as const)("a run waiting for its usage limit is open until the resume is $resume", (outcome) =>
  withService(
    Effect.gen(function* () {
      yield* setUp;
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const run = yield* startRun;
      yield* item(run, {
        type: "error",
        status: "failed",
        failure: {
          class: "usage_limit",
          message: "Weekly usage limit reached",
          code: null,
          retryable: true,
          resetAt: RESET,
        },
      });
      yield* endRun(run, { status: "failed" });
      yield* until(
        service.list(),
        ({ tasks }) => tasks[0]?.lastRunStatus === "failed" && !tasks[0].lastRunInProgress,
      );
      yield* TestClock.withLive(Effect.sleep("50 millis"));
      assert.equal(yield* openCount, 1);
      assert.deepEqual(yield* failures, []);

      if (outcome.resume === "turned off") {
        const now = yield* DateTime.now;
        yield* write({
          type: "thread.metadata-updated",
          payload: makeThread(threadId, now, {
            projectId,
            limitRecovery: {
              runId: run.id,
              resetAt: RESET,
              autoResume: false,
              requestId: CommandId.make("command:from-the-person"),
            },
          }),
        });
      } else {
        yield* TestClock.setTime(Date.parse(RESET) + 1_000);
        const now = yield* DateTime.now;
        const resumed = makeRun(threadId, RunId.make("run:resumed"), now, {
          ordinal: run.ordinal + 1,
          status: "running",
          usageLimitContinuationOfRunId: run.id,
        });
        yield* write({ type: "run.created", payload: resumed });
        yield* endRun(resumed, { status: outcome.resume });
      }
      yield* settled;
      assert.deepEqual(
        yield* failures,
        (outcome.recorded ? [{ at: START, threadId, kind: "failed" }] : []) as never,
      );
    }),
    { ...idle, settings: { autoResumeLimitedThreads: true } },
  ).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

const local = (day: number, hour: number, minute = 0) =>
  DateTime.makeZonedUnsafe(
    { year: 2026, month: 9, day, hour, minute, second: 0, millisecond: 0 },
    { timeZone: DateTime.zoneMakeLocal(), adjustForTimeZone: true },
  );

it.effect(
  "a failed gate after downtime records the current slot separately from the missed one",
  () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(DateTime.toEpochMillis(local(6, 12)));
      yield* withService(
        Effect.gen(function* () {
          yield* seedThread();
          const service = yield* ScheduledTaskService.ScheduledTaskService;
          yield* service.upsert({
            ...input,
            schedule: { type: "fixed_time", timeOfDay: "09:00" },
            gateScript: "check",
          });
        }),
        idle,
      );
      yield* TestClock.setTime(DateTime.toEpochMillis(local(8, 9, 5)));
      // No process runner is installed, so today's gate cannot start.
      yield* withService(
        Effect.gen(function* () {
          const service = yield* ScheduledTaskService.ScheduledTaskService;
          yield* TestClock.adjust("6 seconds");
          const { tasks } = yield* until(
            service.list(),
            (list) => list.tasks[0]?.lastRunStatus === "failed",
          );
          assert.equal(tasks[0]?.nextRunAt, DateTime.formatIso(DateTime.toUtc(local(9, 9))));
          assert.deepEqual(yield* failures, [
            {
              at: DateTime.formatIso(DateTime.toUtc(local(8, 9))),
              threadId: null,
              kind: "dispatch",
            },
            { at: DateTime.formatIso(DateTime.toUtc(local(7, 9))), threadId: null, kind: "missed" },
          ]);
        }),
      );
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("the oldest of 21 open runs can still report a failure after a restart", () =>
  Effect.gen(function* () {
    const oldest = yield* withService(
      Effect.gen(function* () {
        yield* setUp;
        const first = yield* startRun;
        for (let i = 0; i < 20; i++) {
          yield* TestClock.adjust("1 second");
          yield* startRun;
        }
        assert.equal(yield* openCount, 21);
        return first;
      }),
      idle,
    );
    yield* withService(
      Effect.gen(function* () {
        yield* endRun(oldest, { status: "failed" });
        yield* until(openCount, (count) => count === 20);
        assert.deepEqual(yield* failures, [{ at: START, threadId, kind: "failed" }]);
      }),
      idle,
    );
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a slot missed while the host was down is recorded for background tasks only", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const slot = DateTime.formatIso(DateTime.toUtc(local(7, 9)));
    yield* TestClock.setTime(DateTime.toEpochMillis(local(6, 12)));
    yield* withService(
      Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        yield* seedThread();
        const daily = { ...input, schedule: { type: "fixed_time", timeOfDay: "09:00" } } as const;
        yield* service.upsert(daily);
        yield* service.upsert({
          ...daily,
          id: ScheduledTaskId.make("task:shown"),
          background: false,
        });
        const paused = ScheduledTaskId.make("task:paused");
        yield* service.upsert({ ...daily, id: paused, enabled: false });
      }),
      idle,
    );
    // Back after the grace period of the third slot, then just in time for the next one.
    yield* TestClock.setTime(DateTime.toEpochMillis(local(9, 12)));
    yield* withService(
      Effect.gen(function* () {
        yield* TestClock.adjust("6 seconds");
        yield* until(failures, (found) => found?.length === 1);
        assert.deepEqual(yield* failures, [{ at: slot, threadId: null, kind: "missed" }]);
      }),
    );
    yield* TestClock.setTime(DateTime.toEpochMillis(local(11, 9, 5)));
    yield* withService(
      Effect.gen(function* () {
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        yield* TestClock.adjust("6 seconds");
        yield* until(
          service.list(),
          ({ tasks }) => tasks.find((task) => task.id === taskId)?.runCount === 1,
        );
        assert.deepEqual(
          (yield* failures)?.map(({ at, kind }) => [at, kind]),
          [
            [DateTime.formatIso(DateTime.toUtc(local(10, 9))), "missed"],
            [slot, "missed"],
          ],
        );
      }),
    );
    const others = yield* sql`SELECT 1 FROM scheduled_task_occurrences
      WHERE failure IS NOT NULL AND task_id <> ${taskId}`;
    assert.lengthOf(others, 0);
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each([
  { edit: { title: "Renamed" }, kept: true },
  { edit: { prompt: "Do something else" }, kept: false },
  { edit: { background: false }, kept: false },
  { edit: { threadId: ThreadId.make("thread:other") }, kept: false },
] as const)("after the edit $edit earlier failures are kept: $kept", ({ edit, kept }) =>
  Effect.gen(function* () {
    const refuse = yield* Ref.make(true);
    yield* withService(
      Effect.gen(function* () {
        yield* setUp;
        const service = yield* ScheduledTaskService.ScheduledTaskService;
        yield* seedThread(ThreadId.make("thread:other"));
        yield* service.runNow({ id: taskId });
        assert.deepEqual(yield* failures, [{ at: START, threadId: null, kind: "dispatch" }]);

        // A run the edit finds in progress did the earlier work too.
        yield* Ref.set(refuse, false);
        yield* TestClock.adjust("1 minute");
        const run = yield* startRun;
        yield* service.upsert({ ...input, ...edit });
        assert.lengthOf((yield* failures) ?? [], kept ? 1 : 0);
        yield* endRun(run, { status: "failed" });
        yield* settled;
        assert.lengthOf((yield* failures) ?? [], kept ? 2 : 0);
        // Turning it back on does not bring them back.
        yield* service.upsert(input);
        assert.lengthOf((yield* failures) ?? [], kept ? 2 : 0);
      }),
      {
        ...idle,
        decorateThreadManagement: (real) => ({
          ...real,
          sendToThread: (send) =>
            Effect.flatMap(Ref.get(refuse), (refused) =>
              refused ? Effect.die("provider is gone") : real.sendToThread(send),
            ),
        }),
      },
    );
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect.each([
  { sent: true, kind: "failed" },
  { sent: false, kind: "dispatch" },
] as const)("a crash during dispatch (sent: $sent) is recorded as $kind", ({ sent, kind }) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* withService(
      Effect.gen(function* () {
        yield* setUp;
        const run = yield* startRun;
        yield* endRun(run, { status: "failed" });
        yield* settled;
      }),
      idle,
    );
    // As the crash would have left it: the run is marked, its dispatch is not recorded.
    yield* sql`UPDATE scheduled_tasks SET last_run_status = 'running',
      pending_outcome_thread_id = NULL, pending_outcome_message_id = NULL`;
    yield* sql`UPDATE scheduled_task_occurrences SET failure = NULL, thread_id = NULL`;
    if (!sent) yield* sql`DELETE FROM orchestration_command_receipts`;
    yield* withService(
      Effect.gen(function* () {
        yield* settled;
        assert.deepEqual(yield* failures, [{ at: START, threadId: sent ? threadId : null, kind }]);
      }),
      idle,
    );
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("keeps the newest 20 failures of a task", () =>
  withService(
    Effect.gen(function* () {
      yield* setUp;
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      for (let run = 0; run < 22; run += 1) {
        yield* service.runNow({ id: taskId });
        yield* TestClock.adjust("1 minute");
      }
      const found = (yield* failures) ?? [];
      assert.lengthOf(found, 20);
      assert.equal(found[0]?.at, "2026-09-09T12:21:00.000Z");
      assert.equal(found.at(-1)?.at, "2026-09-09T12:02:00.000Z");
    }),
    {
      ...idle,
      decorateThreadManagement: (real) => ({
        ...real,
        sendToThread: () => Effect.die("provider is gone"),
      }),
    },
  ).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

it.effect("a message held in the queue waits for an event instead of polling", () =>
  Effect.gen(function* () {
    const reads = yield* Ref.make(0);
    yield* withService(
      Effect.gen(function* () {
        yield* setUp;
        const run = yield* startRun;
        yield* write({
          type: "run.updated",
          payload: { ...run, status: "queued", queueHeld: true, startedAt: null },
        });
        yield* TestClock.withLive(Effect.sleep("100 millis"));
        yield* Ref.set(reads, 0);
        yield* TestClock.withLive(Effect.sleep("200 millis"));
        assert.isBelow(yield* Ref.get(reads), 3);
        yield* endRun(run, { status: "failed" });
        yield* settled;
        assert.lengthOf((yield* failures) ?? [], 1);
      }),
      {
        ...idle,
        decorateThreadManagement: (real) => ({
          ...real,
          getThreadEventSequence: (id) =>
            Ref.update(reads, (count) => count + 1).pipe(
              Effect.andThen(real.getThreadEventSequence(id)),
            ),
        }),
      },
    );
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
