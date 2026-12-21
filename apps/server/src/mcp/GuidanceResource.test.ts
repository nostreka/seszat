import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProviderInstanceId,
  RunAttemptId,
  RunId,
  ThreadId,
  type OrchestrationV2AppThread,
  type OrchestrationV2Run,
} from "@seszat/contracts";
import type { ProviderAdapterTurnInput } from "@seszat/provider-core/server/ProviderAdapter";
import {
  McpProviderSessions,
  layer as mcpProviderSessionsLayer,
} from "@seszat/provider-core/server/McpProviderSessions";
import type { McpProviderSessionConfig } from "@seszat/provider-core/server/mcpSession";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { McpSchema, McpServer } from "effect/ai";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import {
  bindGuidanceTurn,
  editGuidanceForCaller,
  readSkillForCaller,
} from "./GuidanceResource.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import { McpInvocationContext, type McpInvocationScope } from "./McpInvocationContext.ts";
import {
  idleThreadProjection,
  liveThreadShell,
  liveThreadsLayer,
} from "./McpToolAccess.testkit.ts";
import * as GuidanceHandlers from "./toolkits/guidance/handlers.ts";
import { GuidanceToolkit } from "./toolkits/guidance/tools.ts";

const INSTANCE_ID = ProviderInstanceId.make("codex");
const RUN_ID = RunId.make("run:guidance-test");
const ATTEMPT_ID = RunAttemptId.make("attempt:guidance-test");
const PARENT_ID = ThreadId.make("thread:owner-parent");
const CHILD_ID = ThreadId.make("thread:owner-child");

function makeThread(
  id: ThreadId,
  overrides: Partial<OrchestrationV2AppThread> = {},
): OrchestrationV2AppThread {
  const base = idleThreadProjection(liveThreadShell(id)).thread;
  return { ...base, ...overrides };
}

function makeRun(threadId: ThreadId, status: OrchestrationV2Run["status"] = "running"): OrchestrationV2Run {
  return {
    id: RUN_ID,
    threadId,
    activeAttemptId: ATTEMPT_ID,
    providerInstanceId: INSTANCE_ID,
    status,
  } as unknown as OrchestrationV2Run;
}

function makeSession(threadId: ThreadId): McpProviderSessionConfig {
  return {
    environmentId: EnvironmentId.make("env:test"),
    threadId,
    providerSessionId: `session:${threadId}`,
    providerInstanceId: INSTANCE_ID,
    endpoint: "http://127.0.0.1/mcp",
    authorizationHeader: "Bearer test",
    browserToolsAvailable: false,
  };
}

function makeTurnInput(
  appThread: OrchestrationV2AppThread,
  runtimePolicy: ProviderAdapterTurnInput["runtimePolicy"],
  driver = "codex",
): ProviderAdapterTurnInput {
  return {
    runId: RUN_ID,
    attemptId: ATTEMPT_ID,
    appThread,
    providerThread: { driver },
    modelSelection: { instanceId: INSTANCE_ID, model: "gpt-5" },
    runtimePolicy,
  } as unknown as ProviderAdapterTurnInput;
}

function testLayers(options: {
  readonly threads: ReadonlyMap<ThreadId, OrchestrationV2AppThread>;
  readonly sessions: ReadonlyMap<ThreadId, McpProviderSessionConfig>;
  readonly runStatus?: OrchestrationV2Run["status"];
  readonly driver?: string;
}) {
  // The real store keeps each config's identity, which bound guidance turns are keyed by.
  const sessionsLayer = Layer.effectDiscard(
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions;
      for (const session of options.sessions.values()) yield* sessions.set(session);
    }),
  ).pipe(Layer.provideMerge(mcpProviderSessionsLayer));
  const projectionsLayer = Layer.mock(ProjectionStoreV2)({
    getThread: (threadId) => {
      const thread = options.threads.get(threadId);
      return thread ? Effect.succeed(thread) : Effect.fail({ _tag: "ProjectionStoreThreadNotFoundError" } as never);
    },
    getThreadRecords: (threadId) => {
      const thread = options.threads.get(threadId);
      if (!thread) return Effect.fail({ _tag: "ProjectionStoreThreadNotFoundError" } as never);
      return Effect.succeed({
        thread,
        runs: [makeRun(threadId, options.runStatus ?? "running")],
      } as never);
    },
  });
  const providersLayer = Layer.mock(ProviderInstanceRegistry)({
    getInstance: () =>
      Effect.succeed({
        snapshot: {
          getSnapshot: Effect.succeed({
            driver: options.driver ?? "codex",
            applicationOnly: false,
            enabled: true,
            installed: true,
            availability: "available",
          }),
        },
      } as never),
  });
  return Layer.mergeAll(sessionsLayer, projectionsLayer, providersLayer);
}

function callerScope(
  session: McpProviderSessionConfig,
  subagent = false,
): McpInvocationScope {
  return {
    environmentId: session.environmentId,
    capabilities: new Set(["orchestration"]),
    issuedAt: 0,
    requestNamespace: "test",
    client: undefined,
    thread: {
      threadId: session.threadId,
      providerSessionId: session.providerSessionId,
      providerInstanceId: session.providerInstanceId,
      ...(subagent ? { subagent: true } : {}),
    },
  };
}

// read_skill must serve multi-file skills to the owner and same-owner subagents while enforcing path, manifest, revocation, guest and byte-cap gates.
it.effect("enforces manifest, path traversal, revocation, subagent ownership and byte caps on read_skill and edit_guidance", () =>
  Effect.gen(function* () {
    const files: Record<string, string> = {
      "planning:SKILL.md": "# Planning\nMain steps.",
      "planning:technical-design.md": "Sibling design notes.",
      "planning:references/api.md": "Nested API guide.",
      "big:SKILL.md": "x".repeat(60 * 1024),
    };
    let granted = true;
    const edited: Array<unknown> = [];

    const parentThread = makeThread(PARENT_ID);
    const childThread = makeThread(CHILD_ID, {
      lineage: { rootThreadId: PARENT_ID, parentThreadId: PARENT_ID, relationshipToParent: "subagent" },
    });
    const guestParent = makeThread(PARENT_ID, { guestShare: {} as never });

    const parentSession = makeSession(PARENT_ID);
    const childSession = makeSession(CHILD_ID);

    const readSkill = (skill: string, path?: string) => {
      if (!granted) return Effect.fail("Revoked");
      const content = files[`${skill}:${path ?? "SKILL.md"}`];
      return content ? Effect.succeed(content) : Effect.fail("Missing");
    };

    bindGuidanceTurn(
      parentSession,
      makeTurnInput(parentThread, {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: null,
        ownerLibrary: {
          revision: "rev-1",
          skills: ["planning", "big"],
          readSkill,
          editGuidance: (input) => {
            edited.push(input);
            return Effect.succeed({ status: "saved", name: input.name ?? "" });
          },
        },
      }),
    );
    bindGuidanceTurn(
      childSession,
      makeTurnInput(childThread, {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: null,
        ownerLibrary: {
          revision: "rev-1",
          skills: ["planning"],
          readSkill,
        },
      }),
    );

    const layers = testLayers({
      threads: new Map([
        [PARENT_ID, parentThread],
        [CHILD_ID, childThread],
      ]),
      sessions: new Map([
        [PARENT_ID, parentSession],
        [CHILD_ID, childSession],
      ]),
    });

    // Main owner thread reads SKILL.md, direct sibling, and nested reference.
    const mainRead = yield* readSkillForCaller({ skill: "planning" }).pipe(
      Effect.provideService(McpInvocationContext, callerScope(parentSession)),
      Effect.provide(layers),
    );
    assert.equal(mainRead.path, "SKILL.md");
    assert.include(mainRead.content, "Main steps.");

    const siblingRead = yield* readSkillForCaller({
      skill: "planning",
      path: "technical-design.md",
    }).pipe(
      Effect.provideService(McpInvocationContext, callerScope(parentSession)),
      Effect.provide(layers),
    );
    assert.equal(siblingRead.content, "Sibling design notes.");

    const nestedRead = yield* readSkillForCaller({
      skill: "planning",
      path: "references/api.md",
    }).pipe(
      Effect.provideService(McpInvocationContext, callerScope(parentSession)),
      Effect.provide(layers),
    );
    assert.equal(nestedRead.content, "Nested API guide.");

    // Traversal and unlisted skill are rejected.
    assert.isTrue(
      yield* Effect.isFailure(
        readSkillForCaller({ skill: "planning", path: "../secrets.txt" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(parentSession)),
          Effect.provide(layers),
        ),
      ),
    );
    assert.isTrue(
      yield* Effect.isFailure(
        readSkillForCaller({ skill: "unlisted" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(parentSession)),
          Effect.provide(layers),
        ),
      ),
    );

    // Same-owner delegated subagent can read skills, but cannot call edit_guidance.
    const subagentRead = yield* readSkillForCaller({ skill: "planning" }).pipe(
      Effect.provideService(McpInvocationContext, callerScope(childSession, true)),
      Effect.provide(layers),
    );
    assert.include(subagentRead.content, "Main steps.");
    assert.isTrue(
      yield* Effect.isFailure(
        editGuidanceForCaller({ action: "list" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(childSession, true)),
          Effect.provide(layers),
        ),
      ),
    );

    // Subagent whose parent became guest-shared loses access immediately.
    const guestLayers = testLayers({
      threads: new Map([
        [PARENT_ID, guestParent],
        [CHILD_ID, childThread],
      ]),
      sessions: new Map([[CHILD_ID, childSession]]),
    });
    assert.isTrue(
      yield* Effect.isFailure(
        readSkillForCaller({ skill: "planning" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(childSession, true)),
          Effect.provide(guestLayers),
        ),
      ),
    );

    // Direct owner turn can call edit_guidance.
    const editResult = yield* editGuidanceForCaller({
      action: "save",
      kind: "instruction",
      name: "Go tests",
      instructions: "Run with -race.",
      forRoles: "work",
    }).pipe(
      Effect.provideService(McpInvocationContext, callerScope(parentSession)),
      Effect.provide(layers),
    );
    assert.deepEqual(editResult, { status: "saved", name: "Go tests" });
    assert.equal(edited.length, 1);
    assert.equal((edited[0] as { forRoles?: unknown }).forRoles, "work");

    // Per-turn 256 KB read cap triggers on the 5th 60 KB read (300 KB > 256 KB).
    for (let i = 0; i < 4; i++) {
      yield* readSkillForCaller({ skill: "big" }).pipe(
        Effect.provideService(McpInvocationContext, callerScope(parentSession)),
        Effect.provide(layers),
      );
    }
    assert.isTrue(
      yield* Effect.isFailure(
        readSkillForCaller({ skill: "big" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(parentSession)),
          Effect.provide(layers),
        ),
      ),
    );

    // Revocation immediately stops subsequent reads.
    granted = false;
    assert.isTrue(
      yield* Effect.isFailure(
        readSkillForCaller({ skill: "planning" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(childSession, true)),
          Effect.provide(layers),
        ),
      ),
    );

    // Remote lending and legacy local guidance turns only allow SKILL.md and reject sub-paths.
    const remoteSession = makeSession(PARENT_ID);
    bindGuidanceTurn(
      remoteSession,
      makeTurnInput(parentThread, {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: null,
        localGuidance: {
          revision: "remote:1",
          remote: true,
          preview: "Remote preview",
          skills: ["offer"],
          readSkill: (skill) => (skill === "offer" ? Effect.succeed("# Offer") : undefined),
        },
      }),
    );
    const remoteLayers = testLayers({
      threads: new Map([[PARENT_ID, parentThread]]),
      sessions: new Map([[PARENT_ID, remoteSession]]),
    });
    const remoteMain = yield* readSkillForCaller({ skill: "offer" }).pipe(
      Effect.provideService(McpInvocationContext, callerScope(remoteSession)),
      Effect.provide(remoteLayers),
    );
    assert.equal(remoteMain.content, "# Offer");
    assert.isTrue(
      yield* Effect.isFailure(
        readSkillForCaller({ skill: "offer", path: "references/api.md" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(remoteSession)),
          Effect.provide(remoteLayers),
        ),
      ),
    );

    const localSession = makeSession(PARENT_ID);
    bindGuidanceTurn(
      localSession,
      makeTurnInput(parentThread, {
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: null,
        localGuidance: {
          revision: "local-1",
          preview: "Local preview",
          skills: ["offer"],
          readSkill: (skill) => (skill === "offer" ? "# Local Offer" : undefined),
        },
      }),
    );
    const localLayers = testLayers({
      threads: new Map([[PARENT_ID, parentThread]]),
      sessions: new Map([[PARENT_ID, localSession]]),
    });
    const localMain = yield* readSkillForCaller({ skill: "offer" }).pipe(
      Effect.provideService(McpInvocationContext, callerScope(localSession)),
      Effect.provide(localLayers),
    );
    assert.equal(localMain.content, "# Local Offer");
    assert.isTrue(
      yield* Effect.isFailure(
        readSkillForCaller({ skill: "offer", path: "extra.md" }).pipe(
          Effect.provideService(McpInvocationContext, callerScope(localSession)),
          Effect.provide(localLayers),
        ),
      ),
    );
  }),
);

// Antigravity reaches read_skill and edit_guidance only through the tool_call proxy. A bound
// owner turn must read SKILL.md, a sibling and a nested file and edit its guidance there; a
// subagent or guest turn must be refused the edit, and a revoked grant the next read.
it.effect("serves read_skill and edit_guidance to Antigravity turns through tool_call", () => {
  const GUEST_ID = ThreadId.make("thread:guest-shared");
  const thread = makeThread(PARENT_ID);
  const childThread = makeThread(CHILD_ID, {
    lineage: { rootThreadId: PARENT_ID, parentThreadId: PARENT_ID, relationshipToParent: "subagent" },
  });
  const guestThread = makeThread(GUEST_ID, { guestShare: {} as never });
  const session = makeSession(PARENT_ID);
  const childSession = makeSession(CHILD_ID);
  const guestSession = makeSession(GUEST_ID);
  return Effect.gen(function* () {
    const files: Record<string, string> = {
      "planning:SKILL.md": "# Planning",
      "planning:technical-design.md": "Sibling design notes.",
      "planning:references/api.md": "Nested API guide.",
    };
    let granted = true;
    const edited: Array<unknown> = [];
    const ownerLibrary = {
      revision: "rev-1",
      skills: ["planning"],
      readSkill: (skill: string, path?: string) => {
        const content = files[`${skill}:${path ?? "SKILL.md"}`];
        return granted && content !== undefined
          ? Effect.succeed(content)
          : Effect.fail("Skill unavailable.");
      },
      editGuidance: (input: { readonly action: string }) => {
        edited.push(input);
        return Effect.succeed({ status: "listed" });
      },
    };
    const policy = {
      runtimeMode: "full-access" as const,
      interactionMode: "default" as const,
      cwd: null,
      ownerLibrary,
    };
    bindGuidanceTurn(session, makeTurnInput(thread, policy, "antigravity"));
    bindGuidanceTurn(childSession, makeTurnInput(childThread, policy, "antigravity"));
    bindGuidanceTurn(guestSession, makeTurnInput(guestThread, policy, "antigravity"));
    const server = yield* McpServer.McpServer;
    const client = McpSchema.McpServerClient.of({
      clientId: 1,
      clientCapabilities: {},
      clientInfo: { name: "agy", version: "1.5.28" },
      protocolVersion: "2025-06-18",
      initializePayload: {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "agy", version: "1.5.28" },
      },
      getClient: Effect.die("unused"),
    });
    const throughProxy = (
      name: string,
      args: Record<string, unknown>,
      scope = callerScope(session),
    ) =>
      server
        .callTool({ name: "tool_call", arguments: { name, arguments: args } })
        .pipe(
          Effect.provideService(McpInvocationContext, scope),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const content = (result: McpSchema.CallToolResult) =>
      (result.structuredContent as { readonly content?: string } | undefined)?.content;

    assert.equal(content(yield* throughProxy("read_skill", { skill: "planning" })), "# Planning");
    assert.equal(
      content(
        yield* throughProxy("read_skill", { skill: "planning", path: "technical-design.md" }),
      ),
      "Sibling design notes.",
    );
    assert.equal(
      content(yield* throughProxy("read_skill", { skill: "planning", path: "references/api.md" })),
      "Nested API guide.",
    );

    const ownerEdit = yield* throughProxy("edit_guidance", { action: "list" });
    assert.notEqual(ownerEdit.isError, true);
    assert.deepEqual(ownerEdit.structuredContent, { status: "listed" });
    const childEdit = yield* throughProxy(
      "edit_guidance",
      { action: "list" },
      callerScope(childSession, true),
    );
    assert.isTrue(childEdit.isError);
    assert.include(JSON.stringify(childEdit.content), "Guidance editing is unavailable");
    const guestEdit = yield* throughProxy(
      "edit_guidance",
      { action: "list" },
      callerScope(guestSession),
    );
    assert.isTrue(guestEdit.isError);
    assert.include(JSON.stringify(guestEdit.content), "Guidance editing is unavailable");
    assert.equal(edited.length, 1);

    granted = false;
    const revoked = yield* throughProxy("read_skill", { skill: "planning" });
    assert.isTrue(revoked.isError);
    assert.isUndefined(content(revoked));
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        McpHttpServer.toolkitRegistration(GuidanceToolkit, GuidanceHandlers.layer),
        McpHttpServer.layerToolSearch,
      ).pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(liveThreadsLayer),
        Layer.provide(
          testLayers({
            threads: new Map([
              [PARENT_ID, thread],
              [CHILD_ID, childThread],
              [GUEST_ID, guestThread],
            ]),
            sessions: new Map([
              [PARENT_ID, session],
              [CHILD_ID, childSession],
              [GUEST_ID, guestSession],
            ]),
            driver: "antigravity",
          }),
        ),
      ),
    ),
  );
});
