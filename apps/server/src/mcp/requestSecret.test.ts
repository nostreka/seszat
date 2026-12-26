import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ScheduledTaskId,
  type SecretRef,
  ThreadId,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import type * as McpInvocationContext from "./McpInvocationContext.ts";
import * as McpToolAccessTestkit from "./McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";

const EPOCH = DateTime.makeUnsafe("2026-01-01T00:00:00.000Z");
const projectId = ProjectId.make("project:mcp-test");
const threadId = ThreadId.make("thread:pasted-secret");
const runId = RunId.make("run:pasted-secret");
const instanceId = ProviderInstanceId.make("codex");
const pasted = "synthetic-pasted-value-1234567890";

const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("environment"),
  requestNamespace: "provider:pasted-secret",
  thread: { threadId, providerSessionId: "provider:pasted-secret", providerInstanceId: instanceId },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
};

const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    yield* projections.apply({
      id: EventId.make("seed:thread"),
      type: "thread.created",
      threadId,
      occurredAt: EPOCH,
      payload: McpToolAccessTestkit.idleThreadProjection(
        McpToolAccessTestkit.liveThreadShell(threadId),
      ).thread,
    });
    yield* projections.apply({
      id: EventId.make("seed:run"),
      type: "run.updated",
      threadId,
      runId,
      occurredAt: EPOCH,
      payload: {
        id: runId,
        threadId,
        ordinal: 1,
        providerInstanceId: instanceId,
        modelSelection: { instanceId, model: "gpt-5" },
        providerThreadId: null,
        userMessageId: MessageId.make("msg:pasted-secret"),
        rootNodeId: NodeId.make("node:pasted-secret"),
        activeAttemptId: null,
        status: "running",
        requestedAt: EPOCH,
        startedAt: EPOCH,
        completedAt: null,
        checkpointId: null,
        contextHandoffId: null,
      },
    });
  }),
).pipe(
  Layer.provideMerge(OrchestratorMcpService.layer),
  Layer.provideMerge(McpToolkitSupport.makeMcpTestBaseLayer({ name: "request-secret" })),
);

const request = { label: "Webhook secret", reason: "Signs the webhook.", value: pasted } as const;

it.layer(layer)("request_secret with a pasted value", (it) => {
  it.effect("returns a ref that one operation can spend, without a card", () =>
    Effect.gen(function* () {
      const orchestrator = yield* OrchestratorMcpService.OrchestratorMcpService;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const scheduledTasks = yield* ScheduledTaskService.ScheduledTaskService;
      const ask = orchestrator.requestSecret(scope, {
        ...request,
        delivery: "secretRef",
        clientRequestId: "pasted-ref",
      });

      const result = yield* ask;
      expect(result).toEqual({
        status: "saved",
        secretRef: expect.stringMatching(/^secret-ref:[0-9a-f]{32}$/),
      });
      // A retry before the ref is spent names the same one.
      expect(yield* ask).toEqual(result);
      expect((yield* projections.getThreadProjection(threadId)).turnItems).toEqual([]);

      const { secretRef } = result as { readonly secretRef: SecretRef };
      const save = (id: string) =>
        scheduledTasks.upsert({
          id: ScheduledTaskId.make(id),
          title: "On push",
          prompt: "Check it",
          enabled: true,
          schedule: {
            type: "webhook",
            signature: { header: "x-signature", encoding: "hex", prefix: "", secretRef },
          },
          projectId,
          threadId,
          workspaceStrategy: { type: "root" },
          modelSelection: { instanceId, model: "gpt-5" },
          runtimeMode: "full-access",
          interactionMode: "default",
        });
      expect(JSON.stringify(yield* save("task:first"))).not.toContain(pasted);
      const reused = yield* save("task:second").pipe(Effect.flip);
      expect(reused.message).toContain("already used");
    }),
  );

  it.effect("still saves a file by default", () =>
    Effect.gen(function* () {
      const orchestrator = yield* OrchestratorMcpService.OrchestratorMcpService;
      const fileSystem = yield* FileSystem.FileSystem;
      const result = yield* orchestrator.requestSecret(scope, request);
      expect(result).toEqual({ status: "saved", file: expect.any(String) });
      const { file } = result as { readonly file: string };
      expect(yield* fileSystem.readFileString(file)).toBe(pasted);
    }),
  );
});
