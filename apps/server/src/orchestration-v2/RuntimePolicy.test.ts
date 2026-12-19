import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@seszat/contracts";
import type { ProviderInstance } from "@seszat/provider-core/server/driver";
import { Effect, Layer, Stream } from "effect";
import * as SqlClient from "effect/sql/SqlClient";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { WorkspaceFolders } from "../workspace/WorkspaceFolders.ts";
import * as ApplicationAgents from "./ApplicationAgents.ts";
import * as LocalGuidance from "./LocalGuidance.ts";
import { OwnerInstructions, OwnerInstructionsReadError } from "./OwnerInstructions.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";

const instanceId = ProviderInstanceId.make("codex");
const missing = new OwnerInstructionsReadError({
  path: "/home/owner/.agents/people/owner.md",
  cause: new Error("ENOENT"),
});
const layer = RuntimePolicy.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      Layer.succeed(ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(EnvironmentId.make("home")),
      }),
      Layer.mock(WorkspaceFolders)({
        forThread: () => Effect.succeed({ folders: [], extraRoots: [] }),
      }),
      Layer.mock(ProviderInstanceRegistry)({
        getInstance: () =>
          Effect.succeed({
            snapshot: {
              getSnapshot: Effect.succeed({ driver: "codex", enabled: true, installed: true }),
            },
          } as unknown as ProviderInstance),
      }),
      Layer.succeed(OwnerInstructions, { forOwner: () => Effect.fail(missing) }),
      ServerSettings.layerTest(),
    ),
  ),
  Layer.provideMerge(ApplicationAgents.layer),
  Layer.provideMerge(SqlitePersistence.layerMemory),
);

// Registering a library must immediately bypass both legacy sources, even for an unflagged caller.
it.effect("uses only the registered owner library and fails closed again on disconnect", () =>
  Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const apps = yield* ApplicationAgents.ApplicationAgents;
    const sql = yield* SqlClient.SqlClient;
    const ownerSubject = "owner";
    const thread = {
      id: ThreadId.make("thread:policy"),
      ownerSubject,
      workspaceRoot: "/workspace",
      runtimeMode: "approval-required",
      interactionMode: "default",
      lineage: {},
      deletedAt: null,
      archivedAt: null,
    } as OrchestrationV2AppThread;
    const input = { thread, modelSelection: { instanceId, model: "gpt-5.4" }, ownerGuidance: true };
    yield* LocalGuidance.edit(
      sql,
      ownerSubject,
      { instanceId, action: "save", kind: "instruction", name: "legacy", instructions: "Old rule" },
      "codex",
    );
    const legacy = yield* policy.resolve({ ...input, suppressOwnerInstructions: true });
    assert.include(legacy.localGuidance?.preview ?? "", "Old rule");
    const connection = apps.connection(
      "session",
      ownerSubject,
      () => Effect.die("unexpected dispatch"),
      ownerSubject,
    );
    const registered = yield* connection
      .register({ agentId: "library", instructions: "", turnContext: "owner", tools: [] })
      .pipe(
        Stream.mapEffect(() => policy.resolve(input)),
        Stream.runHead,
      );
    assert.equal(registered._tag, "Some");
    if (registered._tag === "Some") {
      assert.isUndefined(registered.value.ownerInstructions);
      assert.isUndefined(registered.value.localGuidance);
    }
    assert.equal(yield* Effect.flip(policy.resolve(input)), missing);
  }).pipe(Effect.provide(layer)),
);
