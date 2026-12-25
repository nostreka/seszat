import {
  CheckpointId,
  CheckpointScopeId,
  EventId,
  MessageId,
  ProjectId,
  ProviderSessionId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2Checkpoint,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadStreamItem,
  type OrchestrationV2TurnItem,
  type OrchestrationV2WireDomainEvent,
} from "@seszat/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";

import {
  applyOrchestrationV2ProjectionEvent,
  applyOrchestrationV2ThreadTextDelta,
  applyShellStreamEvent,
  applyShellStreamThreadPatch,
  applyThreadStreamItem,
  applyThreadStreamItems,
  coalesceThreadStreamItems,
  getProjectionArrayReplacementIndex,
  initialThreadStreamState,
  restoreSubagentBodies,
  restoreTurnItemBodies,
} from "./projection.ts";
import {
  makeMessage,
  makeShellSnapshot,
  makeThreadProjection,
  makeThreadShell,
  TEST_TIMESTAMP,
} from "./testkit.ts";

const LATER = DateTime.makeUnsafe("2026-12-01T12:05:00.000Z");

function makeAssistantTurnItem(input: {
  readonly id: TurnItemId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly messageId: MessageId;
  readonly ordinal: number;
  readonly text: string;
  readonly streaming?: boolean;
  readonly status?: "running" | "completed";
}): Extract<OrchestrationV2TurnItem, { readonly type: "assistant_message" }> {
  const streaming = input.streaming ?? true;
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    status: input.status ?? (streaming ? "running" : "completed"),
    title: null,
    startedAt: TEST_TIMESTAMP,
    completedAt: streaming ? null : LATER,
    updatedAt: TEST_TIMESTAMP,
    type: "assistant_message",
    messageId: input.messageId,
    text: input.text,
    streaming,
  };
}

function makeReasoningItem(input: {
  readonly id: TurnItemId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly ordinal: number;
  readonly text: string;
  readonly streaming: boolean;
  readonly textOmitted?: true;
}): Extract<OrchestrationV2TurnItem, { readonly type: "reasoning" }> {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: input.ordinal,
    status: input.streaming ? "running" : "completed",
    title: null,
    startedAt: TEST_TIMESTAMP,
    completedAt: input.streaming ? null : LATER,
    updatedAt: TEST_TIMESTAMP,
    type: "reasoning",
    text: input.text,
    ...(input.textOmitted === true ? { textOmitted: true as const } : {}),
    streaming: input.streaming,
  };
}

describe("projection v0.1.17 optimizations and compact item bodies", () => {
  it("coalesces consecutive compatible text deltas and preserves stale replay boundaries", () => {
    const messageId = MessageId.make("m-1");
    const itemId = TurnItemId.make("ti-1");
    const delta = (
      sequence: number,
      offset: number,
      chunk: string,
      extra?: { readonly done?: true },
    ): OrchestrationV2ThreadStreamItem => ({
      kind: "text-delta",
      sequence,
      target: "message",
      id: messageId,
      mirrorItemId: itemId,
      offset,
      chunk,
      occurredAt: LATER,
      ...(extra?.done === true ? { done: true as const } : {}),
    });

    const burst = [
      delta(2, 1, "B"),
      delta(3, 2, "C"),
      delta(4, 3, "D", { done: true }),
      delta(5, 4, "E"), // after done: true — must not merge
    ];
    const coalesced = coalesceThreadStreamItems(burst);
    expect(coalesced).toHaveLength(2);
    expect(coalesced[0]).toMatchObject({
      kind: "text-delta",
      sequence: 4,
      offset: 1,
      chunk: "BCD",
      done: true,
    });
    expect(coalesced[1]).toMatchObject({ sequence: 5, offset: 4, chunk: "E" });

    // Stale replay delta at or below afterSequence must not merge with fresh deltas.
    const overlap = [delta(2, 1, "B"), delta(3, 2, "C"), delta(4, 3, "D")];
    const withFloor = coalesceThreadStreamItems(overlap, 2);
    expect(withFloor).toHaveLength(2);
    expect(withFloor[0]).toMatchObject({ sequence: 2, offset: 1, chunk: "B" });
    expect(withFloor[1]).toMatchObject({ sequence: 4, offset: 2, chunk: "CD" });

    // In-chunk overlapping replay (2, 3, 2, 3, 4) must not merge stale 2,3 with fresh 4.
    const inChunkOverlap = [
      delta(2, 1, "B"),
      delta(3, 2, "C"),
      delta(2, 1, "B"),
      delta(3, 2, "C"),
      delta(4, 3, "D"),
    ];
    const coalescedOverlap = coalesceThreadStreamItems(inChunkOverlap, 1);
    expect(coalescedOverlap).toHaveLength(4);
    expect(coalescedOverlap[0]).toMatchObject({ sequence: 3, offset: 1, chunk: "BC" });
    expect(coalescedOverlap[1]).toMatchObject({ sequence: 2, offset: 1, chunk: "B" });
    expect(coalescedOverlap[2]).toMatchObject({ sequence: 3, offset: 2, chunk: "C" });
    expect(coalescedOverlap[3]).toMatchObject({ sequence: 4, offset: 3, chunk: "D" });
  });

  it("applies burst deltas in place with transitive single-index replacement hints", () => {
    const threadId = ThreadId.make("thread-burst");
    const runId = RunId.make("run-burst");
    const messageId = MessageId.make("msg-burst");
    const itemId = TurnItemId.make("item-burst");
    const message = {
      ...makeMessage({ id: messageId, threadId, runId, role: "assistant", text: "A" }),
      streaming: true,
    };
    const item = makeAssistantTurnItem({
      id: itemId,
      threadId,
      runId,
      messageId,
      ordinal: 10,
      text: "A",
      streaming: true,
    });
    const projection = {
      ...makeThreadProjection({
        threadId,
        messages: [message],
      }),
      turnItems: [item],
      visibleTurnItems: [
        {
          position: 0,
          visibility: "local" as const,
          sourceThreadId: threadId,
          sourceItemId: itemId,
          item,
        },
      ],
    };
    const initial = applyThreadStreamItem(initialThreadStreamState, {
      kind: "snapshot",
      snapshotSequence: 1,
      projection,
    });

    const next = applyThreadStreamItems(initial, [
      {
        kind: "text-delta",
        sequence: 2,
        target: "message",
        id: messageId,
        mirrorItemId: itemId,
        offset: 1,
        chunk: "B",
        occurredAt: LATER,
      },
      {
        kind: "text-delta",
        sequence: 3,
        target: "message",
        id: messageId,
        mirrorItemId: itemId,
        offset: 2,
        chunk: "C",
        occurredAt: LATER,
        done: true,
      },
      { kind: "synchronized" },
    ]);

    expect(next.sequence).toBe(3);
    expect(next.synchronized).toBe(true);
    expect(next.projection?.messages[0]).toMatchObject({ text: "ABC", streaming: false });
    expect(next.projection?.visibleTurnItems[0]?.item).toMatchObject({
      text: "ABC",
      streaming: false,
      status: "completed",
    });
    expect(
      getProjectionArrayReplacementIndex(initial.projection!.messages, next.projection!.messages),
    ).toBe(0);
    expect(
      getProjectionArrayReplacementIndex(initial.projection!.turnItems, next.projection!.turnItems),
    ).toBe(0);
    expect(
      getProjectionArrayReplacementIndex(
        initial.projection!.visibleTurnItems,
        next.projection!.visibleTurnItems,
      ),
    ).toBe(0);
  });

  it("stops applying a burst when a text delta fails to match", () => {
    const threadId = ThreadId.make("thread-mismatch");
    const messageId = MessageId.make("msg-mismatch");
    const projection = makeThreadProjection({
      threadId,
      messages: [
        {
          ...makeMessage({ id: messageId, threadId, role: "assistant", text: "A" }),
          streaming: true,
        },
      ],
    });
    const initial = applyThreadStreamItem(initialThreadStreamState, {
      kind: "snapshot",
      snapshotSequence: 1,
      projection,
    });
    const next = applyThreadStreamItems(initial, [
      {
        kind: "text-delta",
        sequence: 2,
        target: "message",
        id: messageId,
        offset: 1,
        chunk: "B",
        occurredAt: LATER,
      },
      {
        kind: "text-delta",
        sequence: 3,
        target: "message",
        id: messageId,
        offset: 99,
        chunk: "Z",
        occurredAt: LATER,
      },
      { kind: "synchronized" },
    ]);
    expect(next.sequence).toBe(2);
    expect(next.synchronized).toBe(false);
    expect(next.projection?.messages[0]?.text).toBe("AB");

    // A repairing snapshot later in the same batch heals the mismatched tail.
    const healed = applyThreadStreamItems(initial, [
      {
        kind: "text-delta",
        sequence: 2,
        target: "message",
        id: messageId,
        offset: 99,
        chunk: "Z",
        occurredAt: LATER,
      },
      { kind: "synchronized" },
      {
        kind: "snapshot",
        snapshotSequence: 9,
        projection: makeThreadProjection({
          threadId,
          messages: [
            {
              ...makeMessage({ id: messageId, threadId, role: "assistant", text: "Healed" }),
              streaming: false,
            },
          ],
        }),
      },
      { kind: "synchronized" },
    ]);
    expect(healed.sequence).toBe(9);
    expect(healed.synchronized).toBe(true);
    expect(healed.projection?.messages[0]?.text).toBe("Healed");
  });

  it("appends ordered local turn items without rebuilding existing rows", () => {
    const threadId = ThreadId.make("thread-append");
    const runId = RunId.make("run-append");
    const first = makeAssistantTurnItem({
      id: TurnItemId.make("item-1"),
      threadId,
      runId,
      messageId: MessageId.make("m-1"),
      ordinal: 1,
      text: "First",
      streaming: false,
    });
    const second = makeAssistantTurnItem({
      id: TurnItemId.make("item-2"),
      threadId,
      runId,
      messageId: MessageId.make("m-2"),
      ordinal: 2,
      text: "Second",
      streaming: true,
    });
    const projection = {
      ...makeThreadProjection({
        threadId,
      }),
      turnItems: [first],
      visibleTurnItems: [
        {
          position: 0,
          visibility: "local" as const,
          sourceThreadId: threadId,
          sourceItemId: first.id,
          item: first,
        },
      ],
    };
    const updated = applyOrchestrationV2ProjectionEvent(projection, {
      id: EventId.make("ev-append"),
      type: "turn-item.updated",
      threadId,
      occurredAt: LATER,
      payload: second,
    } as OrchestrationV2WireDomainEvent);

    expect(updated?.visibleTurnItems).toHaveLength(2);
    expect(updated?.visibleTurnItems[0]).toBe(projection.visibleTurnItems[0]);
    expect(updated?.visibleTurnItems[1]).toMatchObject({
      position: 1,
      sourceItemId: second.id,
      item: second,
    });
  });

  it("preserves streamed reasoning when settled compacted preview agrees, and replaces on correction", () => {
    const threadId = ThreadId.make("thread-reasoning");
    const runId = RunId.make("run-reasoning");
    const reasoningId = TurnItemId.make("reasoning-1");
    const streamedText = `**Old heading**\nFull live reasoning trace ${"detail ".repeat(10)}`;
    const base = makeThreadProjection({ threadId });

    const duringStream = applyOrchestrationV2ProjectionEvent(base, {
      id: EventId.make("ev-r-1"),
      type: "turn-item.updated",
      threadId,
      occurredAt: TEST_TIMESTAMP,
      payload: makeReasoningItem({
        id: reasoningId,
        threadId,
        runId,
        ordinal: 1,
        text: streamedText,
        streaming: true,
      }),
    } as OrchestrationV2WireDomainEvent);

    const matchingSettle = applyOrchestrationV2ProjectionEvent(duringStream, {
      id: EventId.make("ev-r-2"),
      type: "turn-item.updated",
      threadId,
      occurredAt: LATER,
      payload: makeReasoningItem({
        id: reasoningId,
        threadId,
        runId,
        ordinal: 1,
        text: "**Old heading**\nFull live reasoning trace…",
        streaming: false,
        textOmitted: true,
      }),
    } as OrchestrationV2WireDomainEvent);
    expect(matchingSettle?.turnItems[0]).toMatchObject({
      text: streamedText,
      textOmitted: true,
      streaming: false,
    });

    const correctedSettle = applyOrchestrationV2ProjectionEvent(duringStream, {
      id: EventId.make("ev-r-3"),
      type: "turn-item.updated",
      threadId,
      occurredAt: LATER,
      payload: makeReasoningItem({
        id: reasoningId,
        threadId,
        runId,
        ordinal: 1,
        text: "**Corrected heading**\nDifferent text…",
        streaming: false,
        textOmitted: true,
      }),
    } as OrchestrationV2WireDomainEvent);
    expect(correctedSettle?.turnItems[0]).toMatchObject({
      text: "**Corrected heading**\nDifferent text…",
      textOmitted: true,
      streaming: false,
    });
  });

  it("restores deduped subagent and checkpoint bodies while preserving compact preview markers", () => {
    const compactedPrevious: Pick<
      OrchestrationV2Subagent,
      "prompt" | "result" | "promptOmitted" | "resultOmitted"
    > = {
      prompt: "Preview prompt…",
      result: "Preview result…",
      promptOmitted: true,
      resultOmitted: true,
    };
    const blankSubagent = {
      prompt: "",
      result: null,
      promptOmitted: true as const,
      resultOmitted: true as const,
    };
    expect(restoreSubagentBodies(blankSubagent, compactedPrevious)).toEqual({
      prompt: "Preview prompt…",
      result: "Preview result…",
      promptOmitted: true,
      resultOmitted: true,
    });
    expect(
      restoreSubagentBodies(blankSubagent, { prompt: "Full prompt", result: "Full result" }),
    ).toEqual({
      prompt: "Full prompt",
      result: "Full result",
    });

    const checkpointId = CheckpointId.make("cp-1");
    const fileA = { path: "a.ts", kind: "modified", additions: 3, deletions: 1 };
    const fileB = { path: "b.ts", kind: "modified", additions: 2, deletions: 0 };
    const checkpointItem: Extract<OrchestrationV2TurnItem, { readonly type: "checkpoint" }> = {
      id: TurnItemId.make("cp-item"),
      threadId: ThreadId.make("t-cp"),
      runId: RunId.make("r-cp"),
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 1,
      status: "completed",
      title: null,
      startedAt: TEST_TIMESTAMP,
      completedAt: LATER,
      updatedAt: LATER,
      type: "checkpoint",
      checkpointId,
      scopeId: CheckpointScopeId.make("scope-1"),
      files: [],
      filesTotal: { count: 2, additions: 5, deletions: 1 },
      filesOmitted: true,
    };
    const emptySource = {
      messageText: () => undefined,
      checkpointFiles: () => [] as OrchestrationV2Checkpoint["files"],
      subagent: () => undefined,
    };
    expect(restoreTurnItemBodies(checkpointItem, emptySource)).toBe(checkpointItem);

    const partialSource = {
      ...emptySource,
      checkpointFiles: () => [fileA],
    };
    expect(restoreTurnItemBodies(checkpointItem, partialSource)).toMatchObject({
      files: [fileA],
      filesOmitted: true,
      filesTotal: { count: 2, additions: 5, deletions: 1 },
    });

    const fullSource = {
      ...emptySource,
      checkpointFiles: () => [fileA, fileB],
    };
    const restored = restoreTurnItemBodies(checkpointItem, fullSource);
    expect(restored).toMatchObject({ files: [fileA, fileB] });
    expect("filesOmitted" in restored).toBe(false);
    expect("filesTotal" in restored).toBe(false);
  });

  it("keeps updatedAt on cleanup and provider-session events, and optimizes shell patches", () => {
    const threadId = ThreadId.make("thread-activity");
    const base = makeThreadProjection({ threadId });

    const cleaned = applyOrchestrationV2ProjectionEvent(base, {
      id: EventId.make("ev-clean"),
      type: "turn-item.updated",
      threadId,
      cleanup: true,
      occurredAt: LATER,
      payload: makeAssistantTurnItem({
        id: TurnItemId.make("item-clean"),
        threadId,
        runId: RunId.make("run-clean"),
        messageId: MessageId.make("m-clean"),
        ordinal: 1,
        text: "Cleaned",
        streaming: false,
      }),
    } as OrchestrationV2WireDomainEvent);
    expect(cleaned?.updatedAt).toEqual(base.updatedAt);

    const detached = applyOrchestrationV2ProjectionEvent(base, {
      id: EventId.make("ev-session"),
      type: "provider-session.detached",
      threadId,
      occurredAt: LATER,
      payload: {
        providerSessionId: ProviderSessionId.make("ps-1"),
      },
    } as OrchestrationV2WireDomainEvent);
    expect(detached?.updatedAt).toEqual(base.updatedAt);

    const shellThread = makeThreadShell({ id: threadId, title: "Same" });
    expect(applyShellStreamThreadPatch(shellThread, { title: "Same" })).toBe(shellThread);

    const project = {
      id: ProjectId.make("p-1"),
      title: "Proj",
      workspaceRoot: "/proj",
      defaultModelSelection: null,
      scripts: [],
      createdAt: "2026-12-01T12:00:00.000Z",
      updatedAt: "2026-12-01T12:00:00.000Z",
    };
    const snapshot = makeShellSnapshot({
      snapshotSequence: 5,
      projects: [project],
      threads: [shellThread],
    });
    const unchangedProject = applyShellStreamEvent(snapshot, {
      kind: "project.updated",
      sequence: 6,
      project: { ...project },
    });
    expect(unchangedProject.projects).toBe(snapshot.projects);
    expect(unchangedProject.snapshotSequence).toBe(6);

    const deltaFastPath = applyOrchestrationV2ThreadTextDelta(
      {
        ...makeThreadProjection({ threadId }),
        turnItems: [
          makeReasoningItem({
            id: TurnItemId.make("r-fast"),
            threadId,
            runId: RunId.make("r-1"),
            ordinal: 1,
            text: "A",
            streaming: true,
          }),
        ],
        visibleTurnItems: [
          {
            position: 0,
            visibility: "local" as const,
            sourceThreadId: threadId,
            sourceItemId: TurnItemId.make("r-fast"),
            item: makeReasoningItem({
              id: TurnItemId.make("r-fast"),
              threadId,
              runId: RunId.make("r-1"),
              ordinal: 1,
              text: "A",
              streaming: true,
            }),
          },
        ],
      },
      {
        kind: "text-delta",
        sequence: 2,
        target: "turn-item",
        id: TurnItemId.make("r-fast"),
        offset: 1,
        chunk: "B",
        occurredAt: LATER,
      },
    );
    expect(deltaFastPath?.visibleTurnItems[0]?.item).toMatchObject({ text: "AB" });
  });
});
