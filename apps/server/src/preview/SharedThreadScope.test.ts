import { expect, it } from "@effect/vitest";
import { EnvironmentId, type OrchestrationV2ThreadShell, ThreadId } from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { resolveSharedPreviewThreadId } from "./SharedThreadScope.ts";

const root = liveThreadShell(ThreadId.make("root"));
const child = (name: string, parent = root.id): OrchestrationV2ThreadShell => ({
  ...liveThreadShell(ThreadId.make(name)),
  lineage: { rootThreadId: root.id, parentThreadId: parent, relationshipToParent: "subagent" },
});

const lookup =
  (...rows: OrchestrationV2ThreadShell[]) =>
  (id: ThreadId) =>
    Effect.succeed(rows.find((row) => row.id === id) ?? null);

// Forks, side chats and remote delegations must not inherit the parent's browser.
it.effect("only local subagent links lead to the root", () =>
  Effect.gen(function* () {
    const direct = child("direct");
    const nested = child("nested", direct.id);
    const get = lookup(root, direct, nested);
    expect(yield* resolveSharedPreviewThreadId(nested.id, get)).toBe(root.id);
    for (const lineage of [
      { ...direct.lineage, relationshipToParent: "fork" as const },
      { ...direct.lineage, sideChat: true },
      { ...direct.lineage, workflowStep: true },
      { ...direct.lineage, parentThreadId: null },
    ]) {
      const read = lookup(root, { ...direct, lineage });
      expect(yield* resolveSharedPreviewThreadId(direct.id, read)).toBe(direct.id);
    }
    const delegatedFrom = {
      environmentId: EnvironmentId.make("remote"),
      threadId: root.id,
      title: "Remote",
    };
    const remote = lookup(root, { ...direct, delegatedFrom });
    expect(yield* resolveSharedPreviewThreadId(direct.id, remote)).toBe(direct.id);
  }),
);

// A forged root id or a broken or cross-owner parent chain must never grant access.
it.effect("checks every parent before sharing tabs", () =>
  Effect.gen(function* () {
    const now = DateTime.makeUnsafe("2026-01-02T00:00:00.000Z");
    const sub = child("sub");
    const caller = child("caller", sub.id);
    for (const get of [
      lookup(caller, sub),
      lookup(caller, child("sub", caller.id)),
      lookup(caller, sub, { ...root, deletedAt: now }),
      lookup(caller, sub, { ...root, ownerSubject: "another-person" }),
      lookup(caller, sub, { ...root, linkOrigin: { sessionId: "other", label: "Peer" } }),
    ]) {
      expect(yield* resolveSharedPreviewThreadId(caller.id, get)).toBe(caller.id);
    }
    const get = lookup(caller, sub, { ...root, archivedAt: now });
    expect(yield* resolveSharedPreviewThreadId(caller.id, get)).toBe(root.id);
    expect(yield* resolveSharedPreviewThreadId(caller.id, get, { requireUnarchived: true })).toBe(
      caller.id,
    );
  }),
);
