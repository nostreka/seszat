import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  type OrchestrationV2AppThread,
  type OrchestrationV2DomainEvent,
  ThreadId,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { WorkspaceMaintenanceService } from "../maintenance/WorkspaceMaintenanceService.ts";
import { ProjectSetupScriptRunner } from "../project/ProjectSetupScriptRunner.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { TerminalManager } from "../terminal/Manager.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import { PendingSettleScripts } from "./PendingSettleScripts.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import * as ThreadSettlementService from "./ThreadSettlementService.ts";

it.effect("cleans up once at a time after threads give their files up", () =>
  // Catches: a cleanup per settled thread, two at once, a settle lost while one runs, a cleanup
  // for a plain settle, and one that ignores the storage settings.
  Effect.gen(function* () {
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const settledAt = DateTime.makeUnsafe("2026-12-26T12:00:00.000Z");
    const runs: Array<unknown> = [];
    let active = 0;
    let most = 0;
    const managedRetention = { discardLocalChanges: true, scratchHours: 48 };
    const settle = (id: string) =>
      Queue.offer(events, {
        type: "thread.settled",
        threadId: ThreadId.make(id),
      } as OrchestrationV2DomainEvent);
    const layer = Layer.mergeAll(
      NodeServices.layer,
      Layer.mock(OrchestratorV2)({ streamDomainEvents: Stream.fromQueue(events) }),
      Layer.mock(ProjectionStoreV2)({
        getThread: (id) =>
          Effect.succeed({
            id,
            deletedAt: null,
            settledOverride: "settled",
            settledAt,
            worktreePath: null,
            ...(id.startsWith("given") && { discardFilesAt: settledAt }),
          } as OrchestrationV2AppThread),
      }),
      Layer.mock(TerminalManager)({ closeOnSettle: () => Effect.void }),
      Layer.mock(ProjectSetupScriptRunner)({}),
      Layer.mock(PendingSettleScripts)({
        unstarted: [],
        has: () => false,
        isQueued: () => false,
        track: () => (effect) => effect,
      }),
      Layer.mock(ServerSettingsService)({
        getSettings: Effect.succeed({
          ...DEFAULT_SERVER_SETTINGS,
          storageCleanup: { ...DEFAULT_SERVER_SETTINGS.storageCleanup, managedRetention },
        }),
      }),
      Layer.mock(WorkspaceMaintenanceService)({
        run: (input) =>
          Effect.gen(function* () {
            runs.push(input);
            most = Math.max(most, ++active);
            yield* Effect.sleep("2 minutes");
            active--;
            return {
              status: "completed" as const,
              apply: true,
              scannedRepositories: 0,
              entries: [],
              warnings: [],
            };
          }),
      }),
    );
    yield* Effect.gen(function* () {
      const service = yield* ThreadSettlementService.make;
      yield* service.start();
      yield* settle("plain");
      yield* TestClock.adjust("10 minutes");
      expect(runs).toEqual([]);

      for (let i = 0; i < 20; i++) yield* settle(`given-${i}`);
      yield* TestClock.adjust("1 minute");
      expect(runs).toEqual([
        { apply: true, managedOnly: true, discardedOnly: true, retention: managedRetention },
      ]);
      for (let i = 20; i < 40; i++) yield* settle(`given-${i}`);
      yield* TestClock.adjust("30 minutes");
      expect(runs.length).toBe(2);
      expect(most).toBe(1);
    }).pipe(Effect.scoped, Effect.provide(layer));
  }),
);
