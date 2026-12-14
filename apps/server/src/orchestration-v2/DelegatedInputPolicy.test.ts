import { assert, it } from "@effect/vitest";
import {
  CommandId,
  RuntimeRequestId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadProjection,
} from "@seszat/contracts";

import { delegatedInputInterruptCommand } from "./Orchestrator.ts";

it("interrupts only pending delegated input requests", () => {
  const threadId = ThreadId.make("thread:delegated-input");
  const runId = RunId.make("run:delegated-input");
  const requestId = RuntimeRequestId.make("request:delegated-input");
  const projection = {
    thread: {
      id: threadId,
      lineage: {
        parentThreadId: ThreadId.make("thread:delegated-input:parent"),
        relationshipToParent: "subagent",
        rootThreadId: ThreadId.make("thread:delegated-input:parent"),
      },
    },
    runtimeRequests: [{ id: requestId, kind: "user_input", status: "pending" }],
    runs: [{ id: runId, status: "waiting" }],
    turnItems: [{ type: "user_input_request", requestId, runId }],
  } as unknown as OrchestrationV2ThreadProjection;

  assert.deepEqual(delegatedInputInterruptCommand(projection, requestId), {
    type: "run.interrupt",
    commandId: CommandId.make(`command:delegated-input:${requestId}`),
    threadId,
    runId,
    reason: `Delegated subagents cannot request user input; escalating request ${requestId} to the parent thread.`,
  });
  assert.isUndefined(
    delegatedInputInterruptCommand(
      {
        ...projection,
        thread: {
          ...projection.thread,
          lineage: {
            parentThreadId: null,
            relationshipToParent: null,
            rootThreadId: threadId,
          },
        },
      },
      requestId,
    ),
  );
});
