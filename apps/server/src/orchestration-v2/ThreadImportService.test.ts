import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, ProviderInstanceId, ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadImport from "./ThreadImportService.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";

// A reused reservation on the very same link must not continue a stranger’s thread.
it.effect("only the original import can retry at a reserved thread ID", () =>
  Effect.gen(function* () {
    const threads = yield* OrchestratorV2;
    const importer = yield* ThreadImport.ThreadImportService.pipe(
      Effect.provide(ThreadImport.layer),
      Effect.provide(
        Layer.mock(ThreadManagementService)({ getThreadShell: threads.getThreadShell }),
      ),
    );
    const input = {
      source: {
        environmentId: EnvironmentId.make("source"),
        threadId: ThreadId.make("there"),
        handoffId: "a".repeat(32),
      },
      projectId: ProjectId.make("project"),
      title: "Original",
      runtimeMode: "full-access",
      interactionMode: "default",
      modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
      linkOrigin: { sessionId: "link", label: "Source" },
      importId: "first",
      messages: [],
    } as const;
    const first = yield* importer.importThread(input);
    assert.isTrue(first.created);
    const before = yield* threads.getThreadShell(first.threadId);
    const error = yield* Effect.flip(
      importer.importThread({ ...input, importId: "stranger", title: "Unrelated" }),
    );
    assert.strictEqual(error._tag, "ThreadImportOtherLinkError");
    assert.deepStrictEqual(yield* importer.importThread(input), { ...first, created: false });
    assert.deepStrictEqual(yield* threads.getThreadShell(first.threadId), before);
  }).pipe(
    Effect.provide(
      Layer.merge(
        NodeCrypto.layerDigest,
        ProviderReplayHarness.layerWithRegistry(
          { name: "reserved-handoff" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { runEffectWorker: false },
        ),
      ),
    ),
  ),
);
