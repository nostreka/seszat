import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { ThreadId } from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const at = (time: string) => `2026-01-02T${time}:00.000Z`;
const usage = {
  usageScope: "main_agent",
  usageStatus: "complete",
  hasSubagents: false,
  inputTokens: 10,
  outputTokens: 2,
};

// Catches: turns outside the period or of other threads, a lost role, and turns without usage that fail to decode.
it.effect("returns the turns of the asked threads in the period with the delegated role", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const store = yield* ProjectionStore.ProjectionStoreV2;
    let ordinal = 0;
    const turn = (threadId: string, started: string, completed: string | null, payload: object) =>
      sql`INSERT INTO orchestration_v2_projection_provider_turns
        (provider_turn_id, thread_id, provider_thread_id, node_id, ordinal, status, started_at, completed_at, payload_json)
        VALUES (${`turn-${++ordinal}`}, ${threadId}, ${threadId}, 'node', ${ordinal},
          ${completed === null ? "running" : "completed"}, ${at(started)},
          ${completed === null ? null : at(completed)}, ${JSON.stringify(payload)})`;
    yield* turn("child", "08:00", "09:00", { turnTokenUsage: usage });
    yield* turn("child", "09:30", "10:30", { model: "some-model", turnTokenUsage: usage });
    yield* turn("child", "11:30", null, {});
    yield* turn("child", "12:00", "12:30", {});
    yield* turn("other", "10:00", "11:00", {});
    yield* sql`INSERT INTO orchestration_v2_projection_subagents
      (subagent_id, thread_id, parent_node_id, provider, origin, status, updated_at, payload_json)
      VALUES ('remote', 'idle', 'node', 'codex', 'app_owned', 'completed', 'now',
        ${JSON.stringify({ routing: { requirements: { role: "reviewer" } }, remoteChild: { threadId: "elsewhere" } })})`;
    for (const [id, routing] of [
      ["first", { requirements: { role: "reviewer" } }],
      ["follow-up", undefined],
    ] as const) {
      yield* sql`INSERT INTO orchestration_v2_projection_subagents
        (subagent_id, thread_id, parent_node_id, provider, child_thread_id, origin, status, updated_at, payload_json)
        VALUES (${id}, 'parent', 'node', 'codex', 'child', 'app_owned', 'completed', 'now', ${JSON.stringify({ routing })})`;
    }

    const found = yield* store.getThreadTurnUsage({
      threadIds: [ThreadId.make("child"), ThreadId.make("idle"), ThreadId.make("unused")],
      since: at("10:00"),
      until: at("12:00"),
    });
    expect(found).toEqual({
      idle: { remoteReviewThreadIds: ["elsewhere"], turns: [] },
      child: {
        role: "reviewer",
        turns: [
          {
            status: "completed",
            startedAt: at("09:30"),
            completedAt: at("10:30"),
            model: "some-model",
            usage,
          },
          { status: "running", startedAt: at("11:30"), completedAt: null },
        ],
      },
    });
  }).pipe(
    Effect.provide(
      ProjectionStore.layer.pipe(
        Layer.provide(NodeCrypto.layerDigest),
        Layer.provideMerge(SqlitePersistence.layerMemory),
      ),
    ),
  ),
);
