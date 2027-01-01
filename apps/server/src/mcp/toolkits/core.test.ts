import type { Candidate } from "../../documentPublication.ts";
import { ProjectId } from "@seszat/contracts";
import { publicT3McpToolName } from "@seszat/contracts/t3McpNaming";
import * as AssetSigner from "../../assets/AssetSigner.ts";
import * as DocumentText from "../../provider/DocumentText.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  DEFAULT_SERVER_SETTINGS,
  ChatImageAttachment,
  CommandId,
  EnvironmentId,
  NodeId,
  OrchestratorMcpThreadReadResult,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2ProjectedTurnItem,
  type OrchestrationV2ThreadShell,
} from "@seszat/contracts";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as ThreadViewers from "../../orchestration-v2/ThreadViewers.ts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import {
  createDeterministicAttachmentId,
  threadHtmlRenderAttachmentIds,
} from "../../attachmentStore.ts";
import * as TestClock from "effect/testing/TestClock";
import * as Layer from "effect/Layer";
import * as HandoffTestkit from "../../peer/handoff/ThreadHandoff.testkit.ts";
import * as Schema from "effect/Schema";
import { McpAttachmentInput } from "./attachment/input.ts";
import { McpSchema, McpServer, Tool } from "effect/ai";
import { FetchHttpClient } from "effect/http";
import { operationFor } from "../../fileDelivery.ts";
import { HostFileService } from "../../HostExtension.ts";

import {
  OrchestratorCommandRejectedError,
  OrchestratorDispatchError,
  OrchestratorProjectionError,
  OrchestratorProviderSelectionBusyError,
} from "../../orchestration-v2/Orchestrator.ts";

import * as ServerSecretStore from "../../auth/ServerSecretStore.ts";
import * as ServerConfig from "../../config.ts";
import { ConversationLocationService } from "../../conversationLocations/ConversationLocationService.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadLaunchService from "../../orchestration-v2/ThreadLaunchService.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadPeople from "../../orchestration-v2/ThreadPeople.ts";
import * as ThreadSearch from "../../orchestration-v2/ThreadSearch.ts";
import * as PreviewBrowser from "../../preview/PreviewBrowser.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as SecretRequests from "../../secrets/SecretRequests.ts";
import * as RemoteDelegation from "../../peer/RemoteDelegation.ts";
import * as ScheduledTaskService from "../../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as McpHttpServer from "../McpHttpServer.ts";
import * as McpInvocationContext from "../McpInvocationContext.ts";
import * as ToolFailures from "../ToolFailures.ts";
import * as McpToolAccessTestkit from "../McpToolAccess.testkit.ts";
import { dispatchFailure } from "../threadAccess.ts";
import * as EnvironmentHandlers from "./environment/handlers.ts";
import * as AttachmentHandlers from "./attachment/handlers.ts";
import { ThreadToolkit } from "./thread/tools.ts";
import { WorktreeToolkit } from "./worktree/tools.ts";
import { DeviceToolkit } from "./device/tools.ts";
import { OrchestratorToolkit } from "./orchestrator/tools.ts";
import { PreviewToolkit } from "./preview/tools.ts";
import { PreviewControlsToolkit } from "./previewControls/tools.ts";
import { EnvironmentToolkit } from "./environment/tools.ts";
import { ProjectToolkit } from "./project/tools.ts";
import { AttachmentToolkit } from "./attachment/tools.ts";
import { PullRequestsToolkit } from "./pullRequests/tools.ts";
import { HtmlToolkit } from "./html/tools.ts";
import { IssuesToolkit } from "./issues/tools.ts";
import { MessageToolkit } from "./message/tools.ts";
import { ThemeToolkit } from "./theme/tools.ts";
import { GuidanceToolkit } from "./guidance/tools.ts";
import {
  resolveT3McpToolDefinition,
  resolveT3McpToolPresentation,
  resolveT3McpSummaryAction,
} from "@seszat/shared/t3McpToolPresentation";
import * as PeerForwarding from "../../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../../peer/PeerLinks.ts";
import { htmlRenderFromToolItem, publishedFileFromToolItem } from "@seszat/shared/toolOutput";

const layerOrchestratorToolkit = McpHttpServer.layerOrchestratorToolkit.pipe(
  Layer.provide(HandoffTestkit.layerUnused),
  Layer.provide(Layer.mock(ConversationLocationService)({})),
  Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
  Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
);

const declaredFailure = (result: McpSchema.CallToolResult) => {
  const text = result.content[0];
  return result.isError === true && text?.type === "text" ? JSON.parse(text.text) : undefined;
};

const decodeMcpAttachmentInput = Schema.decodeUnknownEffect(McpAttachmentInput);
const decodeThreadReadResult = Schema.decodeUnknownEffect(OrchestratorMcpThreadReadResult);

const layerThreadToolkit = McpHttpServer.layerThreadToolkit.pipe(
  Layer.provide(Layer.mock(ThreadSearch.ThreadSearch)({})),
  Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
  Layer.provide(
    Layer.mock(ThreadPeople.ThreadPeople)({ attribute: (command) => Effect.succeed(command) }),
  ),
  Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
  Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
  Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
  // Tool analytics read the registry whenever one is present.
  Layer.provide(
    Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
  ),
);

it("publishes unique tool names with reference-free object-root inputs", () => {
  const names = new Set<string>();
  for (const toolkit of [
    OrchestratorToolkit,
    PreviewToolkit,
    WorktreeToolkit,
    ThreadToolkit,
    AttachmentToolkit,
    ProjectToolkit,
    EnvironmentToolkit,
    PreviewControlsToolkit,
    DeviceToolkit,
    PullRequestsToolkit,
    HtmlToolkit,
    IssuesToolkit,
    MessageToolkit,
    ThemeToolkit,
    GuidanceToolkit,
  ]) {
    for (const tool of Object.values(toolkit.tools)) {
      const publicName = publicT3McpToolName(tool.name);
      expect(names.has(publicName)).toBe(false);
      names.add(publicName);
      const schema = Tool.getJsonSchema(tool);
      expect(schema).toMatchObject({ type: "object" });
      // The published tool catalog must also work with providers without $ref support.
      expect(JSON.stringify(schema), tool.name).not.toContain('"$ref"');
      // Every published tool must have labels for its lifecycle, branding, and a summary.
      const definition = resolveT3McpToolDefinition(publicName);
      expect(definition, tool.name).not.toBeNull();
      expect(
        definition?.labels.every((label) => label.trim().length > 0),
        tool.name,
      ).toBe(true);
      for (const name of [publicName, `mcp__seszat__${publicName}`, `seszat.${publicName}`]) {
        expect(resolveT3McpToolPresentation(name)?.logo, name).toBe("seszat");
        expect(resolveT3McpSummaryAction(name, {}), name).not.toBeNull();
      }
    }
  }
  expect(names.has("seszat_thread_launch")).toBe(true);
});

const threadId = ThreadId.make("mcp-core-thread");
const scope: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("mcp-core-environment"),
  requestNamespace: "mcp-core-session",
  thread: {
    threadId,
    providerSessionId: "mcp-core-session",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  issuedAt: 0,
  capabilities: new Set(["orchestration"]),
};
const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "mcp-core", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "mcp-core", version: "1" },
  },
  getClient: Effect.die("unused"),
});

it.effect("checks capability through the production registration", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    expect(server.tools.some(({ tool }) => tool.name === "seszat_thread_organize")).toBe(true);
    const result = yield* server
      .callTool({ name: "seszat_thread_organize", arguments: { action: "pin" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, {
          ...scope,
          capabilities: new Set<never>(),
        }),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(declaredFailure(result)).toMatchObject({ code: "capability_denied" });
    expect(result.isError).toBe(true);
    expect(result.structuredContent).toBeUndefined();
  }).pipe(
    Effect.provide(
      layerThreadToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
            Layer.mock(ThreadSearch.ThreadSearch)({}),
          ),
        ),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
      ),
    ),
  ),
);

it("bounds public command rejections and redacts internal dispatch causes", () => {
  const command = { commandId: CommandId.make("mcp-core-command"), commandType: "thread.settle" };
  expect(
    dispatchFailure(new OrchestratorDispatchError({ ...command, cause: "🙂".repeat(1001) }))
      .message,
  ).toBe("🙂".repeat(1000));
  expect(
    dispatchFailure(
      new OrchestratorCommandRejectedError({ ...command, cause: "Run is not queued." }),
    ).message,
  ).toBe("Run is not queued.");
  const busy = new OrchestratorProviderSelectionBusyError({
    commandId: command.commandId,
    threadId,
  });
  expect(dispatchFailure(busy)).toMatchObject({ code: "invalid_request", message: busy.message });
  for (const cause of [
    undefined,
    "",
    new Error("private-storage-path"),
    { message: "private-storage-path" },
  ]) {
    expect(dispatchFailure(new OrchestratorDispatchError({ ...command, cause }))).toMatchObject({
      code: "orchestration_error",
      message: "The operation could not be completed.",
    });
    expect(
      dispatchFailure(new OrchestratorCommandRejectedError({ ...command, cause })),
    ).toMatchObject({
      code: "orchestration_error",
      message: "The operation could not be completed.",
    });
  }
  expect(
    dispatchFailure(new OrchestratorProjectionError({ threadId, cause: "private-storage-path" })),
  ).toMatchObject({
    code: "orchestration_error",
    message: "The operation could not be completed.",
  });
});

const fullAccessThreadId = ThreadId.make("mcp-core-full-access-thread");

it.effect("returns an HTML render reference that Codex and Claude tool rows both carry", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({
        name: "html_render",
        arguments: { html: "<p>Revenue</p>", title: "Revenue", height: 240 },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    const reference = htmlRenderFromToolItem({
      toolName: "t3-code.html_render",
      output: result.structuredContent,
    });
    expect(reference).toMatchObject({ title: "Revenue", height: 240 });
    expect(
      htmlRenderFromToolItem({ toolName: "mcp__t3-code__html_render", output: result.content }),
    ).toEqual(reference);
    // A revision must not retarget an earlier message, fork a stale head or cross threads.
    const call = (name: string, args: Record<string, unknown>, id = threadId) =>
      server.callTool({ name, arguments: args }).pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, {
          ...scope,
          thread: { ...scope.thread!, threadId: id },
        }),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    const attachmentId = reference!.attachmentId;
    expect(reference).toMatchObject({ fileId: attachmentId, version: 1 });
    const alternative = {
      html: "<p>EX743</p>",
      title: "Revenue",
      height: 240,
      scope: "EX743",
      revisionOf: "new",
      clientRequestId: "page-b",
    };
    const separate = yield* call("html_render", alternative);
    expect(separate.structuredContent).toMatchObject({ htmlRender: { version: 1 } });
    expect((yield* call("html_render", alternative)).structuredContent).toEqual(
      separate.structuredContent,
    );
    expect(
      (yield* call("html_render", {
        html: "<p>New</p>",
        title: "Revenue",
        height: 240,
        scope: "foo",
        clientRequestId: "missing",
      })).isError,
    ).toBe(true);
    const html = "a".repeat(11_999) + "👍";
    const update = { html, title: "Revised", height: 240, revisionOf: attachmentId };
    expect((yield* call("html_read", { attachmentId }, fullAccessThreadId)).isError).toBe(true);
    expect((yield* call("html_render", update, fullAccessThreadId)).isError).toBe(true);
    const attempts = yield* Effect.all([call("html_render", update), call("html_render", update)], {
      concurrency: 2,
    });
    expect(attempts.filter((r) => r.isError)).toHaveLength(1);
    const second = htmlRenderFromToolItem({
      toolName: "seszat.html_render",
      output: attempts.find((r) => !r.isError)?.structuredContent,
    });
    expect(second).toMatchObject({ fileId: attachmentId, version: 2, revisionOf: attachmentId });
    expect((yield* call("html_read", { attachmentId })).structuredContent).toEqual({
      html: "<p>Revenue</p>",
      version: 1,
      versionCount: 2,
      nextOffset: null,
    });
    const exact = { attachmentId: second!.attachmentId };
    expect((yield* call("html_read", exact)).structuredContent).toMatchObject({
      version: 2,
      html: html.slice(0, 11_999),
      nextOffset: 11_999,
    });
    expect(
      (yield* call("html_read", { ...exact, offset: 11_999 })).structuredContent,
    ).toMatchObject({
      html: "👍",
      nextOffset: null,
    });
    // Only a full-access thread may have the server read a file for it.
    const byPath = (name: string, caller: McpInvocationContext.McpInvocationScope) =>
      server
        .callTool({
          name,
          arguments: {
            path: "/t3-missing-dir/revenue.html",
            ...(name === "html_render" ? { title: "Revenue", height: 240 } : {}),
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, caller),
          Effect.provideService(McpSchema.McpServerClient, client),
          // html_preview reports failures as plain text, html_render as a declared failure.
          Effect.map((result) => (result.isError ? JSON.stringify(result.content) : undefined)),
        );
    const fullAccess = { ...scope, thread: { ...scope.thread!, threadId: fullAccessThreadId } };
    for (const name of ["html_preview", "html_render"]) {
      expect(yield* byPath(name, scope), name).toContain("only full-access threads");
      expect(yield* byPath(name, fullAccess), name).toContain("does not exist");
    }
    // Inlining a local image is a read the server does for the caller as well, however the
    // reference is spelled.
    const withLocalImage = (
      name: string,
      caller: McpInvocationContext.McpInvocationScope,
      html: string,
    ) =>
      server
        .callTool({
          name,
          arguments: {
            html,
            ...(name === "html_render" ? { title: "Revenue", height: 240 } : {}),
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, caller),
          Effect.provideService(McpSchema.McpServerClient, client),
          Effect.map((result) => (result.isError ? JSON.stringify(result.content) : undefined)),
        );
    const localImagePages = [
      '<img src="/t3-missing-dir/private.png">',
      '<p title="<head>">"/t3-missing-dir/private.png"</p>',
    ];
    for (const name of ["html_preview", "html_render"]) {
      for (const html of localImagePages) {
        expect(yield* withLocalImage(name, scope, html), `${name}: ${html}`).toContain(
          "Only full-access threads may pass a local image path",
        );
      }
    }
    expect(yield* withLocalImage("html_render", fullAccess, localImagePages[0]!)).toContain(
      "could not be read: /t3-missing-dir/private.png",
    );
  }).pipe(
    Effect.provide(
      McpHttpServer.layerHtmlToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(McpProviderSessions.layer),
        Layer.provide(ThreadViewers.layer),
        Layer.provide(PreviewBrowser.layer),
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-html-render-" })),
        Layer.provide(
          DocumentText.layer.pipe(
            Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
        Layer.provide(FetchHttpClient.layer),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) =>
              Effect.succeed({
                id,
                deletedAt: null,
                archivedAt: null,
                activeRunId: RunId.make("mcp-core-run"),
                providerInstanceId: ProviderInstanceId.make("codex"),
                runtimeMode: id === fullAccessThreadId ? "full-access" : "approval-required",
                interactionMode: "default",
              } as OrchestrationV2ThreadShell),
          }),
        ),
      ),
    ),
  ),
);

it.effect("captures send_to_user results for providers that drop MCP outputs", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
    const draft = "### Status\n\nAll checks passed.";
    const result = yield* server
      .callTool({ name: "send_to_user", arguments: { message: draft } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(result.isError).not.toBe(true);
    expect(yield* mcpSessions.takeToolResult(threadId, "send_to_user", { message: draft })).toEqual(
      { sentMessage: draft },
    );
    expect(yield* mcpSessions.takeToolResult(threadId, "send_to_user", { message: draft })).toBe(
      undefined,
    );

    const invalid = yield* server
      .callTool({ name: "send_to_user", arguments: { message: "" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
        Effect.flip,
      );
    expect(invalid).toMatchObject({ _tag: "InvalidParams" });
    expect(yield* mcpSessions.takeToolResult(threadId, "send_to_user", { message: "" })).toEqual({
      isError: true,
    });
  }).pipe(
    Effect.provide(
      McpHttpServer.layerMessageToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provideMerge(McpProviderSessions.layer),
        Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
      ),
    ),
  ),
);

it.effect("rejects an unknown organize target instead of archiving the calling thread", () => {
  const dispatched: Array<unknown> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const outcome = yield* server
      .callTool({
        name: "seszat_thread_organize",
        arguments: { action: "archive", threadIds: ["other-thread"] },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
        Effect.result,
      );
    expect(dispatched).toEqual([]);
    expect(outcome).toMatchObject({
      _tag: "Failure",
      failure: { message: expect.stringContaining('Unknown argument "threadIds"') },
    });
  }).pipe(
    Effect.provide(
      layerThreadToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
            getScopedThreadRecords: ({ threadId: id }) =>
              Effect.succeed(
                McpToolAccessTestkit.idleThreadProjection(McpToolAccessTestkit.liveThreadShell(id)),
              ),
            dispatch: (command) => {
              dispatched.push(command);
              return Effect.succeed({ sequence: 1 } as never);
            },
          }),
        ),
      ),
    ),
  );
});

it.effect("keeps unexpected handler defects private through the production registration", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({ name: "seszat_thread_organize", arguments: { action: "pin" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(result.isError).toBe(true);
    expect(result.structuredContent).toBeUndefined();
    expect(result.content).toEqual([
      { type: "text", text: "Tool execution failed due to an internal server error." },
    ]);
  }).pipe(
    Effect.provide(
      layerThreadToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: () => Effect.die(new Error("private-storage-path")),
          }),
        ),
      ),
    ),
  ),
);

it("keeps MCP preference output allowlisted and Unicode-bounded", () => {
  const settings = {
    ...DEFAULT_SERVER_SETTINGS,
    privateCredential: "must-not-escape",
    sourceControlWritingStyle: {
      ...DEFAULT_SERVER_SETTINGS.sourceControlWritingStyle,
      customInstructions: "🙂".repeat(4001),
    },
  };
  const result = EnvironmentHandlers.preferences(settings);
  expect(result.storageCleanup).toEqual({ managedBudgetGiB: null, setupReserveGiB: 5 });
  expect(result).not.toHaveProperty("privateCredential");
  expect(result).not.toHaveProperty("providers");
  expect(result.sourceControlWritingStyle).toMatchObject({
    customInstructions: "🙂".repeat(4000),
    truncated: true,
  });
});

it.effect("resolves reused attachment references from stored metadata", () =>
  Effect.gen(function* () {
    const stored = ChatImageAttachment.make({
      type: "image",
      id: "owned-image",
      name: "original.png",
      mimeType: "image/png",
      sizeBytes: 12,
      source: {
        kind: "snap-shot",
        capturedAt: "2026-09-10T00:00:00.000Z",
        appName: "Terminal",
        windowTitle: "Test",
        accessibility: { format: "flat-text", text: "Stored context", truncated: false },
      },
    });
    const forged = yield* decodeMcpAttachmentInput({
      type: "image",
      id: stored.id,
      name: "changed.jpg",
      mimeType: "image/jpeg",
      sizeBytes: 99,
    });
    const result = yield* AttachmentHandlers.resolveAttachmentReferences([forged], [stored]);
    expect(result).toEqual([stored]);
    const failure = yield* AttachmentHandlers.resolveAttachmentReferences(
      [{ ...forged, id: "other-image" }],
      [stored],
    ).pipe(Effect.flip);
    expect(failure.code).toBe("invalid_request");
  }),
);

const clientScope = (
  access: McpInvocationContext.McpClientCaller["access"],
): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("mcp-core-environment"),
  requestNamespace: "client:session-1",
  thread: undefined,
  client: { sessionId: "session-1", label: "Claude Code", access },
  issuedAt: 0,
  capabilities: new Set(["orchestration", "worktree", "pull-requests", "issues"]),
});

it.effect("a client caller targets any thread within its ceiling and cannot act as a thread", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (
      name: string,
      args: Record<string, unknown>,
      invocation: McpInvocationContext.McpInvocationScope,
    ) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );

    const untargeted = yield* call(
      "seszat_thread_organize",
      { action: "pin" },
      clientScope("auto"),
    );
    expect(declaredFailure(untargeted)).toMatchObject({ code: "target_required" });

    const pinned = yield* call(
      "seszat_thread_organize",
      { action: "pin", threadId: "other-project-thread" },
      clientScope("auto"),
    );
    expect(pinned.isError).toBe(false);
    expect(pinned.structuredContent).toMatchObject({ sequence: 7 });

    const aboveCeiling = yield* call(
      "seszat_thread_organize",
      { action: "pin", threadId: "other-project-thread" },
      clientScope("approval-required"),
    );
    expect(declaredFailure(aboveCeiling)).toMatchObject({
      code: "runtime_mode_escalation_denied",
    });

    const forked = yield* call(
      "seszat_thread_transfer",
      { action: "fork", sourcePoint: { type: "latest_stable" } },
      clientScope("auto"),
    );
    expect(declaredFailure(forked)).toMatchObject({ code: "target_required" });
  }).pipe(
    Effect.provide(
      layerThreadToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) =>
              Effect.succeed(McpToolAccessTestkit.liveThreadShell(id, { runtimeMode: "auto" })),
            getScopedThreadRecords: () =>
              Effect.succeed({
                thread: {
                  id: ThreadId.make("other-project-thread"),
                  projectId: "other-project",
                  runtimeMode: "auto",
                  interactionMode: "default",
                  deletedAt: null,
                },
              } as never),
            listActiveShellIndex: () => Effect.succeed([]),
            dispatch: () => Effect.succeed({ sequence: 7, storedEvents: [] }),
          }),
        ),
      ),
    ),
  ),
);

it.effect("a read-only client reads threads and is refused every write before it runs", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (name: string, args: Record<string, unknown>) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(
            McpInvocationContext.McpInvocationContext,
            clientScope("read-only"),
          ),
          Effect.provideService(McpSchema.McpServerClient, client),
        );

    const configuration = yield* call("seszat_thread_configure", {
      threadId: "other-project-thread",
    });
    expect(configuration.isError).toBe(false);
    expect(configuration.structuredContent).toMatchObject({ runtimeMode: "auto" });

    const pinned = yield* call("seszat_thread_organize", {
      action: "pin",
      threadId: "other-project-thread",
    });
    expect(declaredFailure(pinned)).toMatchObject({ code: "capability_denied" });
    expect(dispatched).toEqual([]);

    const configure = yield* call("seszat_thread_configure", {
      threadId: "other-project-thread",
      modelSelection: { instanceId: "codex", model: "gpt-5" },
    });
    expect(declaredFailure(configure)).toMatchObject({ code: "capability_denied" });
    expect(dispatched).toEqual([]);
  }).pipe(
    Effect.provide(
      layerThreadToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(ScheduledTaskService.ScheduledTaskService)({}),
            Layer.mock(ThreadSearch.ThreadSearch)({}),
          ),
        ),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: () =>
              Effect.succeed({
                id: ThreadId.make("other-project-thread"),
                projectId: "other-project",
                lineage: { rootThreadId: ThreadId.make("other-project-thread") },
                deletedAt: null,
              } as never),
            getScopedThreadRecords: () =>
              Effect.succeed({
                thread: {
                  id: ThreadId.make("other-project-thread"),
                  projectId: "other-project",
                  lineage: { rootThreadId: ThreadId.make("other-project-thread") },
                  modelSelection: { instanceId: "codex", model: "gpt-5" },
                  runtimeMode: "auto",
                  interactionMode: "default",
                  deletedAt: null,
                },
              } as never),
            dispatch: () =>
              Effect.sync(() => {
                dispatched.push("dispatch");
                return { sequence: 7 } as never;
              }),
          }),
        ),
      ),
    ),
  ),
);
const dispatched: Array<string> = [];

it.effect("only a full-access client may change a thread's own agent mode", () => {
  const picks: Array<unknown> = [];
  const providerInstanceId = ProviderInstanceId.make("acp-agent");
  const shell = {
    ...McpToolAccessTestkit.liveThreadShell(ThreadId.make("agent-thread"), {
      runtimeMode: "approval-required",
    }),
    providerInstanceId,
    modelSelection: {
      instanceId: providerInstanceId,
      model: "default",
      options: [{ id: "_t3/session-mode", value: "ask" }],
    },
  };
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const configure = (access: "approval-required" | "full-access", mode: string) =>
      server
        .callTool({
          name: "seszat_thread_configure",
          arguments: {
            threadId: shell.id,
            modelSelection: {
              instanceId: providerInstanceId,
              model: "default",
              options: [{ id: "_t3/session-mode", value: mode }],
            },
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, clientScope(access)),
          Effect.provideService(McpSchema.McpServerClient, client),
        );

    expect(declaredFailure(yield* configure("approval-required", "yolo"))).toMatchObject({
      code: "runtime_mode_escalation_denied",
    });
    expect(picks).toEqual([]);

    // The mode the thread already runs in can be sent again.
    expect((yield* configure("approval-required", "ask")).isError).toBe(false);
    expect((yield* configure("full-access", "yolo")).isError).toBe(false);
    expect(picks).toEqual([
      [{ id: "_t3/session-mode", value: "ask" }],
      [{ id: "_t3/session-mode", value: "yolo" }],
    ]);
  }).pipe(
    Effect.provide(
      layerThreadToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: () => Effect.succeed(shell),
            getScopedThreadRecords: () =>
              Effect.succeed(McpToolAccessTestkit.idleThreadProjection(shell)),
            dispatch: (command) =>
              Effect.sync(() => {
                if (command.type === "thread.model-selection.set") {
                  picks.push(command.modelSelection.options);
                }
                return { sequence: 7, storedEvents: [] };
              }),
          }),
        ),
      ),
    ),
  );
});

it.effect("hides act-as-caller tools from a client caller", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const error = yield* server
      .callTool({
        name: "delegate_task",
        arguments: { task: "Review", mode: "async" },
      })
      .pipe(
        Effect.flip,
        Effect.provideService(
          McpInvocationContext.McpInvocationContext,
          clientScope("full-access"),
        ),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(error.message).toContain("Tool 'delegate_task' not found");
  }).pipe(
    Effect.provide(
      layerOrchestratorToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(Layer.mock(ThreadManagement.ThreadManagementService)({})),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
        Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
        Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
        Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
        Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
        Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
        Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
        Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
        Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
      ),
    ),
  ),
);

it.effect("a caller cannot rewrite a scheduled task that runs above its own modes", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (name: string, args: Record<string, unknown>) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, clientScope("auto")),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const update = yield* call("schedule_task", {
      scheduledTaskId: "task-full-access",
      prompt: "Run something else",
    });
    expect(declaredFailure(update)).toMatchObject({ code: "runtime_mode_escalation_denied" });
    const remove = yield* call("delete_scheduled_task", { scheduledTaskId: "task-full-access" });
    expect(declaredFailure(remove)).toMatchObject({ code: "runtime_mode_escalation_denied" });
    const allowed = yield* call("schedule_task", {
      scheduledTaskId: "task-auto",
      enabled: false,
    });
    expect(allowed.isError).toBe(false);
    const fresh = yield* call("schedule_task", {
      scheduledTaskId: "task-auto",
      freshSession: true,
    });
    expect(fresh.structuredContent).toMatchObject({ freshSession: true, background: false });
    const background = yield* call("schedule_task", {
      scheduledTaskId: "task-auto",
      background: true,
    });
    expect(background.structuredContent).toMatchObject({ background: true });
    const incomplete = yield* call("schedule_task", { prompt: "Run nightly" });
    expect(declaredFailure(incomplete)).toMatchObject({ code: "invalid_request" });
  }).pipe(
    Effect.provide(
      layerOrchestratorToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(Layer.mock(ThreadManagement.ThreadManagementService)({})),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
        Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
        Layer.provide(
          Layer.mock(ScheduledTaskService.ScheduledTaskService)({
            list: () =>
              Effect.succeed({
                tasks: [
                  scheduledTask("task-full-access", "full-access"),
                  scheduledTask("task-auto", "auto"),
                ],
              }),
            upsert: (input) =>
              Effect.succeed({
                task: { ...(scheduledTask(input.id ?? "task-auto", "auto") as object), ...input },
              } as never),
          }),
        ),
        Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
        Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
        Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
        Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
        Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
        Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
      ),
    ),
  ),
);

function scheduledTask(id: string, runtimeMode: "auto" | "full-access"): never {
  return {
    id,
    title: id,
    prompt: "Check the build",
    enabled: true,
    projectId: "project-a",
    threadId: null,
    schedule: { type: "interval", everyMs: 3_600_000 },
    workspaceStrategy: { type: "worktree", baseRef: "main", startFromOrigin: true },
    modelSelection: { instanceId: "codex", model: "gpt-5" },
    runtimeMode,
    interactionMode: "default",
    createdBy: "user",
    creationSource: "web",
    nextRunAt: null,
    lastRunStatus: "never",
    lastRunAt: null,
    lastRunThreadId: null,
    lastRunError: null,
    runCount: 0,
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
  } as never;
}

it.effect.each(["seszat_thread_interrupt", "seszat_workflow_stop"])(
  "a caller cannot use %s on a thread that runs above its own modes",
  (toolName) =>
    Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const result = yield* server
        .callTool({
          name: toolName,
          arguments: {
            threadId: "full-access-thread",
            ...(toolName === "seszat_workflow_stop" ? { subagentId: "workflow-coordinator" } : {}),
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, clientScope("auto")),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      expect(declaredFailure(result)).toMatchObject({ code: "runtime_mode_escalation_denied" });
    }).pipe(
      Effect.provide(
        layerOrchestratorToolkit.pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(
            Layer.mock(ThreadManagement.ThreadManagementService)({
              getThreadShell: () =>
                Effect.succeed({
                  projectId: "project-a",
                  deletedAt: null,
                  runtimeMode: "full-access",
                  interactionMode: "default",
                } as never),
              getScopedThreadRecords: () =>
                Effect.succeed({
                  thread: {
                    id: ThreadId.make("full-access-thread"),
                    projectId: "project-a",
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    deletedAt: null,
                  },
                  runs: [],
                } as never),
              stopWorkflow: () => Effect.die("workflow stop must not dispatch above the ceiling"),
              interruptThread: () => Effect.die("interrupt must not dispatch above the ceiling"),
              forceStopThread: () => Effect.die("force stop must not dispatch above the ceiling"),
            }),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
          Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
          Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
          Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
          Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
          Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
          Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
          Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
          Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
        ),
      ),
    ),
);

it.effect(
  "t3_background_wait marks work from a turn Claude started before Seszat started its run and reports unmatched tasks as task_not_found",
  () =>
    Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const callWait = (taskIds: ReadonlyArray<string>) =>
        server.callTool({ name: "seszat_background_wait", arguments: { taskIds } }).pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, {
            ...scope,
            capabilities: new Set<McpInvocationContext.McpCapability>([
              "orchestration",
              "background-wait",
            ]),
          }),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      const result = yield* callWait(["checks"]);
      expect(result.structuredContent).toEqual({ matched: ["checks"], unmatched: [] });
      const analytics: { code?: string } = {};
      const missing = yield* callWait(["missing"]).pipe(
        Effect.provideService(ToolFailures.ToolCallFailure, analytics),
      );
      expect(declaredFailure(missing)).toMatchObject({ code: "task_not_found" });
      expect(analytics.code).toBe("task_not_found");
      const finished = yield* callWait(["finished"]).pipe(
        Effect.provideService(ToolFailures.ToolCallFailure, analytics),
      );
      // The agent reads the same failure either way; only analytics tells the two apart.
      expect(declaredFailure(finished)).toEqual(declaredFailure(missing));
      expect(analytics.code).toBe("task_not_found_finished");
    }).pipe(
      Effect.provide(
        layerOrchestratorToolkit.pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(
            Layer.mock(ThreadManagement.ThreadManagementService)({
              getThreadShell: (id) =>
                Effect.succeed(McpToolAccessTestkit.liveThreadShell(id, { activeRunId: null })),
              awaitBackgroundTasks: ({ threadId, taskIds }) =>
                taskIds.includes("checks")
                  ? Effect.succeed({ matched: taskIds, unmatched: [] })
                  : Effect.fail(
                      new ThreadManagement.ThreadManagementBackgroundWaitError({
                        threadId,
                        reason: "unmatched",
                        ...(taskIds.includes("finished")
                          ? { unmatchedKind: "finished" as const }
                          : {}),
                      }),
                    ),
            }),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
          Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
          Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
          Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
          Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
          Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
          Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
          Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
          Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
        ),
      ),
    ),
);

it.effect("discovers workflow stop targets and requires orchestration capability", () => {
  const threadId = ThreadId.make("workflow-parent");
  const shell = McpToolAccessTestkit.liveThreadShell(threadId);
  const subagentId = NodeId.make("workflow-coordinator");
  const itemId = TurnItemId.make("workflow-coordinator-activity");
  const row: OrchestrationV2ProjectedTurnItem = {
    position: 0,
    visibility: "local",
    sourceThreadId: threadId,
    sourceItemId: itemId,
    item: {
      id: itemId,
      threadId,
      runId: shell.activeRunId,
      nodeId: subagentId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "running",
      title: "Workflow: checkout review",
      startedAt: shell.createdAt,
      completedAt: null,
      updatedAt: shell.updatedAt,
      type: "subagent",
      subagentId,
      origin: "provider_native",
      driver: ProviderDriverKind.make("claudeAgent"),
      providerInstanceId: ProviderInstanceId.make("claudeAgent"),
      childThreadId: ThreadId.make("workflow-child"),
      prompt: "Review checkout",
      result: null,
    },
  };
  const stopped: Array<{ readonly threadId: ThreadId; readonly subagentId: string }> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const scope = clientScope("full-access");
    const read = yield* server
      .callTool({ name: "seszat_thread_read", arguments: { threadId, view: "activity" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(read.isError).toBe(false);
    const result = yield* decodeThreadReadResult(read.structuredContent);
    expect(result.items[0]?.subagentId).toBe(subagentId);
    const call = (invocation: McpInvocationContext.McpInvocationScope) =>
      server
        .callTool({
          name: "seszat_workflow_stop",
          arguments: { threadId, subagentId: result.items[0]?.subagentId },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const denied = yield* call({ ...scope, capabilities: new Set(["worktree"]) });
    expect(declaredFailure(denied)).toMatchObject({ code: "capability_denied" });
    expect(stopped).toEqual([]);
    const allowed = yield* call(scope);
    expect(allowed.isError).toBe(false);
    expect(stopped).toEqual([{ threadId: "workflow-parent", subagentId: "workflow-coordinator" }]);
  }).pipe(
    Effect.provide(
      layerOrchestratorToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
        Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
            getScopedThreadRecords: () =>
              Effect.succeed(McpToolAccessTestkit.idleThreadProjection(shell)),
            getRunCount: () => Effect.succeed(1),
            getTimelinePage: () =>
              Effect.succeed({ items: [row], totalItems: 1, hasMore: false, hasEarlier: false }),
            stopWorkflow: (input) =>
              Effect.sync(() => {
                stopped.push(input);
              }),
          }),
        ),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(
          Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
        ),
        Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
        Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
        Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
        Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
        Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
        Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
        Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
        Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
      ),
    ),
  );
});

const attachmentLayer = Layer.merge(
  McpHttpServer.layerAttachmentToolkit,
  McpHttpServer.layerHtmlToolkit,
).pipe(
  Layer.provide(McpProviderSessions.layer),
  Layer.provide(ThreadViewers.layer),
  Layer.provide(PreviewBrowser.layer),
  Layer.provide(FetchHttpClient.layer),
  Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
  Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
  Layer.provide(AssetSigner.layer.pipe(Layer.provideMerge(ServerSecretStore.layer))),
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-attachment-" })),
  Layer.provideMerge(
    DocumentText.layer.pipe(
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
  ),
  Layer.provide(NodeCrypto.layer),
);

it.effect("only the caller that prepared a pending upload can publish or discard it", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (
      name: string,
      args: Record<string, unknown>,
      invocation: McpInvocationContext.McpInvocationScope,
    ) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const prepared = yield* call(
      "seszat_attachment_prepare_upload",
      { upload: { name: "shot.png", mimeType: "image/png", sizeBytes: 4 } },
      scope,
    );
    const { attachmentId } = prepared.structuredContent as { readonly attachmentId: string };
    const otherThread = {
      ...scope,
      requestNamespace: "other-session",
      thread: { ...scope.thread!, threadId: ThreadId.make("other-thread") },
    };

    // A worker running as a different Linux user can publish its own bytes, never another thread's upload.
    const worker: McpInvocationContext.McpInvocationScope = {
      ...scope,
      capabilities: new Set(["orchestration", "own-user"]),
    };
    const metadata = {
      type: "file",
      name: "result.docx",
      mimeType: "application/octet-stream",
      sizeBytes: 4,
    };
    const upload = yield* call("seszat_attachment_prepare_upload", { upload: metadata }, worker);
    const { attachmentId: id } = upload.structuredContent as { attachmentId: string };
    const { attachmentsDir } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    yield* fs.makeDirectory(attachmentsDir, { recursive: true });
    yield* fs.writeFileString(`${attachmentsDir}/${id}.docx`, "body");
    const toolName = "seszat_attachment_publish";
    const args = { attachment: { ...metadata, id } };
    expect(declaredFailure(yield* call(toolName, args, otherThread))).toMatchObject({
      code: "invalid_request",
    });
    const publication = yield* call(toolName, args, worker);
    const [claimed] = threadHtmlRenderAttachmentIds(threadId, [
      { toolName, output: publication.structuredContent },
    ]);
    expect(claimed).toMatch(/^mcp-core-thread-.*-docx$/);
    expect(yield* fs.readFileString(`${attachmentsDir}/${claimed}.docx`)).toBe("body");
    const refused = yield* call("seszat_attachment_discard", { attachmentId }, otherThread);
    expect(declaredFailure(refused)).toMatchObject({ code: "invalid_request" });

    yield* TestClock.adjust(24 * 60 * 60 * 1000 + 5 * 60_000);
    yield* call(
      "seszat_attachment_prepare_upload",
      { upload: { name: "later.png", mimeType: "image/png", sizeBytes: 4 } },
      scope,
    );

    const discarded = yield* call(
      "seszat_attachment_discard",
      { attachmentId },
      { ...scope, requestNamespace: "mcp-core-session-2" },
    );
    expect(discarded.isError).toBe(false);
  }).pipe(Effect.provide(attachmentLayer)),
);

it.effect("retries, variants, concurrent revisions and a failure after capture", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (
      name: string,
      args: Record<string, unknown>,
      invocation: McpInvocationContext.McpInvocationScope,
    ) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const otherThread = {
      ...scope,
      thread: { ...scope.thread!, threadId: ThreadId.make("other-thread") },
    };
    const worker: McpInvocationContext.McpInvocationScope = {
      ...scope,
      capabilities: new Set(["orchestration", "own-user"]),
    };
    const toolName = "seszat_attachment_publish";
    const { attachmentsDir } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    yield* fs.makeDirectory(attachmentsDir, { recursive: true });
    const path = process.cwd() + "/package.json";
    const original = {
      path,
      scope: "Template A",
      revisionOf: "new",
      clientRequestId: "template-a",
    };
    expect((yield* call(toolName, original, worker)).isError).toBe(true);
    const list = (caller = scope) => call("seszat_document_list", { kind: "json" }, caller);
    const first = yield* call(toolName, original, scope);
    expect(first.structuredContent).toMatchObject({
      publishedFile: { name: "package.json", version: 1 },
    });
    const file = (first.structuredContent as { publishedFile: { id: string } }).publishedFile;
    expect((yield* call(toolName, original, scope)).structuredContent).toEqual(
      first.structuredContent,
    );
    const variant = { ...original, scope: "Template B", clientRequestId: "template-b" };
    const second = yield* call(toolName, variant, scope);
    expect(second.structuredContent).toMatchObject({ publishedFile: { version: 1 } });
    expect((yield* list(otherThread)).structuredContent).toEqual({ documents: [] });
    expect(declaredFailure(yield* call(toolName, { path }, scope)).message).toContain("Template B");
    const renamed = attachmentsDir + "/renamed.json";
    yield* fs.writeFileString(renamed, "{}");
    const update = { ...original, path: renamed, revisionOf: file.id, clientRequestId: "update" };
    const attempts = yield* Effect.all(
      [
        call(toolName, update, scope),
        call(toolName, { ...update, clientRequestId: "race" }, scope),
      ],
      { concurrency: 2 },
    );
    expect(attempts.filter((x) => x.isError)).toHaveLength(1);
    expect(attempts.find((x) => !x.isError)?.structuredContent).toMatchObject({
      publishedFile: { fileId: file.id, revisionOf: file.id, version: 2 },
    });
    expect((yield* list()).structuredContent).toMatchObject({
      documents: [
        { title: "renamed.json", scope: "Template A", version: 2, fileId: file.id },
        { title: "package.json", scope: "Template B", version: 1 },
      ],
    });
    const { stateDir } = yield* ServerConfig.ServerConfig;
    const index =
      stateDir +
      "/attachment-versions/" +
      createDeterministicAttachmentId(threadId, threadId) +
      ".json";
    yield* fs.makeDirectory(index + ".tmp");
    const failed = declaredFailure(
      yield* call(toolName, { ...original, path: renamed, clientRequestId: "failed" }, scope),
    );
    expect(failed.message).toContain("Only on this computer");
    const retry = JSON.parse(failed.message.split("Retry with path: ")[1]!);
    expect(yield* fs.readFileString(retry)).toBe("{}");
    expect((yield* list()).structuredContent).toMatchObject({
      documents: [{ version: 2 }, { version: 1 }],
    });
  }).pipe(Effect.provide(attachmentLayer)),
);

const documentTools = Effect.gen(function* () {
  const server = yield* McpServer.McpServer;
  const call = (name: string, args: Record<string, unknown>) =>
    server
      .callTool({ name, arguments: args })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
  const fs = yield* FileSystem.FileSystem;
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  yield* fs.makeDirectory(attachmentsDir, { recursive: true });
  const list = (kind: string) =>
    call("seszat_document_list", { kind }).pipe(
      Effect.map(
        (result) =>
          (
            result.structuredContent as {
              documents: Array<typeof Candidate.Type>;
            }
          ).documents,
      ),
    );
  return { call, list, fs, attachmentsDir };
});

for (const toolName of ["seszat_attachment_publish", "html_render"] as const) {
  it.effect(
    `${toolName} restores the retained first version when the library becomes available`,
    () => {
      let enabled = false;
      const versions = new Map<string, unknown>();
      const writes: Array<{ id: string; params: URLSearchParams; body: string }> = [];
      const confirmed = (operationId: string, revisionId: string) => ({
        operationId,
        state: "confirmed",
        fileRef: {
          version: 1,
          spaceId: "personal",
          origin: "file",
          delivery: "confirmed",
          itemId: "doc",
          revisionId,
          currentRevisionId: revisionId,
        },
      });
      const bridge: typeof fetch = async (input, init) => {
        const url = new URL(String(input));
        if (url.pathname === "/files/deliveries") return Response.json({ enabled });
        const operationId = url.pathname.split("/").at(-1)!;
        if (init?.method === "PUT") {
          writes.push({
            id: operationId,
            params: url.searchParams,
            body: await new Response(init.body).text(),
          });
          versions.set(
            operationId,
            writes.length === 1 ? { operationId, state: "pending" } : confirmed(operationId, "r2"),
          );
        }
        return versions.has(operationId)
          ? Response.json(versions.get(operationId))
          : Response.json({}, { status: 404 });
      };
      return Effect.gen(function* () {
        const { call, fs, attachmentsDir } = yield* documentTools;
        const extension = toolName === "html_render" ? "html" : "txt";
        const publish = (name: string, revisionOf: string) =>
          Effect.gen(function* () {
            const path = `${attachmentsDir}/${name}.${extension}`;
            yield* fs.writeFileString(
              path,
              toolName === "html_render" ? `<html><p>${name}</p></html>` : name,
            );
            const result = yield* call(toolName, {
              scope: "document",
              revisionOf,
              clientRequestId: name,
              ...(toolName === "html_render" ? { title: name, height: 240, path } : { path }),
            });
            expect(result.isError).not.toBe(true);
            const item = { toolName, output: result.content };
            const file = publishedFileFromToolItem(item);
            const page = htmlRenderFromToolItem(item);
            return {
              id: file?.id ?? page!.attachmentId,
              delivery: file?.delivery ?? page?.delivery,
              sourcePath: file?.sourcePath ?? page?.sourcePath,
              fileRef: file?.fileRef ?? page?.fileRef,
            };
          });
        const first = yield* publish("Original", "new");
        expect(first.delivery).toBeUndefined();
        expect(first.sourcePath).toBeUndefined();
        expect(writes).toHaveLength(0);
        yield* fs.writeFileString(
          `${attachmentsDir}/Original.${extension}`,
          "unrelated replacement",
        );
        enabled = true;
        const second = yield* publish("Renamed", first.id);
        expect(second.delivery).toMatchObject({ state: "pending", reason: "waiting_for_base" });
        expect(second.sourcePath).toBe(`${attachmentsDir}/Renamed.${extension}`);
        expect(writes).toHaveLength(1);
        const base = operationFor(threadId, first.id);
        expect(writes[0]!.id).toBe(base);
        expect(writes[0]!.body).toContain("Original");
        expect(writes[0]!.params.get("name")).toBe(
          toolName === "html_render" ? "Original.html" : "Original.txt",
        );
        versions.set(base, confirmed(base, "r1"));
        const retry = yield* publish("Renamed", first.id);
        expect(retry).toMatchObject({
          id: second.id,
          sourcePath: second.sourcePath,
          delivery: { state: "confirmed" },
          fileRef: { itemId: "doc", revisionId: "r2" },
        });
        expect(writes).toHaveLength(2);
        expect(writes[1]!.id).toBe(operationFor(threadId, second.id));
        expect(writes[1]!.params.get("itemId")).toBe("doc");
        expect(writes[1]!.params.get("baseRevisionId")).toBe("r1");
        expect(writes[1]!.body).toContain("Renamed");
        const operationId = operationFor(threadId, second.id);
        versions.set(operationId, { operationId, state: "failed", reason: "deleted" });
        const failed = yield* publish("Renamed", first.id);
        expect(failed.delivery?.state).toBe("failed");
        expect(failed.sourcePath).toBeUndefined();
      }).pipe(
        Effect.provide(attachmentLayer),
        Effect.provideService(HostFileService, () => ({
          url: "http://127.0.0.1:1234",
          token: "test",
        })),
        Effect.provideService(FetchHttpClient.Fetch, bridge),
      );
    },
  );
}

it.effect(
  "offers published copies to the host once, using the confirmed base for each revision",
  () => {
    const versions = new Map<string, unknown>();
    const writes: Array<{ params: URLSearchParams; bytes: number; thread: string | null }> = [];
    const bridge: typeof fetch = async (input, init) => {
      const url = new URL(String(input));
      if (url.pathname === "/files/deliveries") return Response.json({ enabled: true });
      const operationId = url.pathname.split("/").at(-1)!;
      if (init?.method === "PUT") {
        const body = new Response(init.body);
        let bytes = 0;
        for await (const chunk of body.body!) bytes += chunk.byteLength;
        writes.push({
          params: url.searchParams,
          bytes,
          thread: new Headers(init.headers).get("x-seszat-thread-id"),
        });
        versions.set(operationId, {
          state: "confirmed",
          operationId,
          fileRef: {
            version: 1,
            spaceId: "personal",
            origin: "file",
            delivery: "confirmed",
            itemId: "document",
            revisionId: "r" + writes.length,
            currentRevisionId: "r" + writes.length,
          },
        });
      }
      return versions.has(operationId)
        ? Response.json(versions.get(operationId))
        : Response.json({}, { status: 404 });
    };
    return Effect.gen(function* () {
      const { call, fs, attachmentsDir } = yield* documentTools;
      const path = attachmentsDir + "/first.txt";
      yield* fs.writeFileString(path, "report");
      const toolName = "seszat_attachment_publish";
      const args = { path, scope: "report", revisionOf: "new", clientRequestId: "report" };
      const first = yield* call(toolName, args);
      const file = publishedFileFromToolItem({ toolName, output: first.content });
      expect(file).toMatchObject({
        sourcePath: path,
        delivery: { state: "confirmed" },
        fileRef: { revisionId: "r1" },
      });
      expect(writes[0]).toMatchObject({ bytes: 6, thread: threadId });
      yield* fs.writeFileString(path, "changed");
      expect((yield* call(toolName, args)).structuredContent).toEqual(first.structuredContent);
      expect(writes).toHaveLength(1);
      const revision = yield* call(toolName, {
        ...args,
        revisionOf: file!.id,
        clientRequestId: "report2",
      });
      expect(revision.structuredContent).toMatchObject({
        publishedFile: { fileRef: { revisionId: "r2" }, revisionOf: file!.id },
      });
      expect(writes[1]!.params.get("itemId")).toBe("document");
      expect(writes[1]!.params.get("baseRevisionId")).toBe("r1");
      const page = yield* call("html_render", {
        html: "<p>report</p>",
        height: 240,
        title: "Page",
      });
      expect(
        htmlRenderFromToolItem({ toolName: "html_render", output: page.content }),
      ).toMatchObject({ fileRef: { revisionId: "r3" } });
      expect(writes[2]!.params.get("name")).toBe("Page.html");
      expect(writes[2]!.bytes).toBeGreaterThan(13);
      const large = attachmentsDir + "/large.bin";
      yield* fs.writeFileString(large, "x");
      const size = 50 * 1024 * 1024 + 1;
      yield* fs.truncate(large, size);
      const big = yield* call(toolName, { ...args, path: large, clientRequestId: "large" });
      expect(publishedFileFromToolItem({ toolName, output: big.content })).toMatchObject({
        fullSizeBytes: size,
        sizeBytes: size - 1,
        fileRef: { revisionId: "r4" },
      });
      expect(writes[3]!.bytes).toBe(size);
    }).pipe(
      Effect.provide(attachmentLayer),
      Effect.provideService(HostFileService, () => ({
        url: "http://127.0.0.1:1234",
        token: "test",
      })),
      Effect.provideService(FetchHttpClient.Fetch, bridge),
    );
  },
  30000,
);

it.effect(
  "lists the right update tool for an attachment and inline page with the same HTML name",
  () =>
    Effect.gen(function* () {
      const { call, list, fs, attachmentsDir } = yield* documentTools;
      const title = "report.html";
      const path = attachmentsDir + "/" + title;
      const html = "<p>report</p>";
      yield* fs.writeFileString(path, html);
      const inputs = {
        seszat_attachment_publish: { path },
        html_render: { title, html, height: 240 },
      };
      for (const [tool, source] of Object.entries(inputs)) {
        expect(
          (yield* call(tool, {
            ...source,
            scope: "report",
            revisionOf: "new",
            clientRequestId: tool,
          })).isError,
        ).not.toBe(true);
      }
      const before = yield* list("html");
      expect(before.map((row) => row.publishTool).sort()).toEqual([
        "html_render",
        "seszat_attachment_publish",
      ]);
      for (const row of before) {
        expect(row.title).toBe(title);
        const result = yield* call(row.publishTool, {
          ...inputs[row.publishTool],
          scope: row.scope,
          revisionOf: row.revisionId,
          clientRequestId: "update-" + row.publishTool,
        });
        expect(result.isError).not.toBe(true);
      }
      const after = yield* list("html");
      expect(after).toHaveLength(2);
      for (const row of before) {
        const updated = after.find((item) => item.fileId === row.fileId);
        expect(updated).toMatchObject({ publishTool: row.publishTool, version: 2 });
        expect(updated?.revisionId).not.toBe(row.revisionId);
      }
    }).pipe(Effect.provide(attachmentLayer)),
);

it.effect("ten deliveries remain five documents after renames and an intervening EX743 page", () =>
  Effect.gen(function* () {
    const { call, list, fs, attachmentsDir } = yield* documentTools;
    for (const [label, formats] of [
      ["two", ["xlsx", "pdf", "html"]],
      ["EX743", ["pdf", "html"]],
      ["three", ["xlsx", "pdf"]],
      ["five", ["xlsx", "pdf", "html"]],
    ] as const) {
      for (const kind of formats) {
        const name = label + "." + kind;
        const scope = label === "EX743" ? label : "all racks";
        const base = (yield* list(kind)).find((item) => item.scope === scope);
        const relation = { scope, clientRequestId: name, revisionOf: base?.revisionId ?? "new" };
        if (kind === "html") {
          expect(
            (yield* call("html_render", {
              ...relation,
              html: "<p>" + label + "</p>",
              height: 240,
              title: name,
            })).isError,
          ).not.toBe(true);
        } else {
          const path = attachmentsDir + "/" + name;
          yield* fs.writeFileString(path, label);
          expect(
            (yield* call("seszat_attachment_publish", { path, ...relation })).isError,
          ).not.toBe(true);
        }
      }
    }
    expect(yield* list("pdf")).toMatchObject([
      { scope: "all racks", version: 3 },
      { scope: "EX743", version: 1 },
    ]);
    expect(yield* list("xlsx")).toMatchObject([{ scope: "all racks", version: 3 }]);
    expect(yield* list("html")).toMatchObject([
      { scope: "all racks", version: 2 },
      { scope: "EX743", version: 1 },
    ]);
  }).pipe(Effect.provide(attachmentLayer)),
);

// Search follows person visibility across projects while manual task execution still requires control.
it.effect("thread credentials search across projects while schedules stay with their owner", () =>
  Effect.gen(function* () {
    const ownProject = ProjectId.make("project-a");
    const foreignProject = ProjectId.make("project-b");
    const projectlessThreadId = ThreadId.make("projectless-caller");
    const shell = (id: ThreadId, projectId: ProjectId | null, rootThreadId = id) => ({
      id,
      projectId,
      ownerSubject: "reader",
      lineage: { rootThreadId },
      runtimeMode: "full-access" as const,
      interactionMode: "default" as const,
      deletedAt: null,
      archivedAt: null,
      activeRunId: RunId.make("active-run"),
      providerInstanceId: ProviderInstanceId.make("codex"),
    });
    const shells = [
      shell(threadId, ownProject),
      shell(ThreadId.make("foreign-thread"), foreignProject),
      shell(projectlessThreadId, null),
      shell(ThreadId.make("projectless-child"), null, projectlessThreadId),
      shell(ThreadId.make("unrelated-conversation"), null),
    ];
    const tasks = [
      { ...(scheduledTask("own-task", "full-access") as object), ownerSubject: "reader" } as never,
      {
        ...(scheduledTask("foreign-task", "full-access") as object),
        projectId: foreignProject,
        ownerSubject: "other",
      } as never,
    ];
    const registration = Layer.merge(
      layerOrchestratorToolkit,
      McpHttpServer.layerThreadToolkit,
    ).pipe(
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
      Layer.provide(Layer.mock(ThreadPeople.ThreadPeople)({})),
      Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
      Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
      Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
      Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
      Layer.provide(NodeCrypto.layer),
      Layer.provide(Layer.mock(ThreadLaunchService.ThreadLaunchService)({})),
      Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(
        Layer.mock(ThreadManagement.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.succeed(shells.find((thread) => thread.id === id) as OrchestrationV2ThreadShell),
          getThreadRecords: (id) =>
            Effect.succeed({
              thread: shells.find((thread) => thread.id === id),
              runs: [],
              messages: [],
            } as never),
        }),
      ),
      Layer.provide(
        Layer.mock(ThreadSearch.ThreadSearch)({
          // Like the real search, a given project narrows the candidates before ranking.
          searchThreads: ({ projectId }) =>
            Effect.succeed({
              matches: shells
                .filter((thread) => projectId === undefined || thread.projectId === projectId)
                .map((thread) => ({
                  threadId: thread.id,
                  projectId: thread.projectId,
                  title: "Match",
                  source: "user" as const,
                  snippet: "Match",
                  messageCreatedAt: null,
                })),
            }),
        }),
      ),
      Layer.provide(
        Layer.mock(ScheduledTaskService.ScheduledTaskService)({
          list: () => Effect.succeed({ tasks }),
          upsert: () => Effect.die("Out-of-scope upsert must not run"),
          delete: () => Effect.die("Out-of-scope delete must not run"),
          runNow: () => Effect.die("Out-of-scope manual run must not run"),
        }),
      ),
      Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
      Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
      Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
      Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
    );
    yield* Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const call = (name: string, args: Record<string, unknown>, invocation = scope) =>
        server
          .callTool({ name, arguments: args })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
            Effect.provideService(McpSchema.McpServerClient, client),
          );
      const ownSearch = yield* call("seszat_thread_search", { query: "Match" });
      const all = shells.map((thread) => ({ threadId: thread.id }));
      expect(ownSearch.structuredContent).toMatchObject({ matches: all });
      const foreignSearch = yield* call("seszat_thread_search", {
        query: "Match",
        projectId: foreignProject,
      });
      expect(foreignSearch.structuredContent).toMatchObject({
        matches: [{ threadId: "foreign-thread" }],
      });
      const projectlessScope = {
        ...scope,
        thread: { ...scope.thread!, threadId: projectlessThreadId },
      };
      const projectlessSearch = yield* call(
        "seszat_thread_search",
        { query: "Match" },
        projectlessScope,
      );
      expect(projectlessSearch.structuredContent).toMatchObject({
        matches: all,
      });
      const ownTasks = yield* call("list_scheduled_tasks", {});
      expect(ownTasks.structuredContent).toMatchObject({
        tasks: [{ scheduledTaskId: "own-task" }],
      });
      const deniedOperations: Array<[string, Record<string, unknown>, string]> = [
        [
          "schedule_task",
          {
            projectId: foreignProject,
            prompt: "Run",
            schedule: { type: "interval", everyMs: 60_000 },
          },
          "capability_denied",
        ],
        ["schedule_task", { scheduledTaskId: "foreign-task", enabled: false }, "task_not_found"],
        ["delete_scheduled_task", { scheduledTaskId: "foreign-task" }, "task_not_found"],
        ["run_scheduled_task_now", { taskId: "foreign-task" }, "invalid_request"],
      ];
      for (const [name, args, code] of deniedOperations) {
        expect(declaredFailure(yield* call(name, args)), name).toMatchObject({ code });
        expect(declaredFailure(yield* call(name, args, projectlessScope)), name).toMatchObject({
          code,
        });
      }
      expect(
        (yield* call("list_scheduled_tasks", {}, projectlessScope)).structuredContent,
      ).toMatchObject({ tasks: [{ scheduledTaskId: "own-task" }] });
      expect(
        (yield* call("list_scheduled_tasks", { projectId: foreignProject })).structuredContent,
      ).toMatchObject({ tasks: [] });
      const clientSearch = yield* call(
        "seszat_thread_search",
        { query: "Match", projectId: foreignProject },
        clientScope("read-only"),
      );
      expect(clientSearch.structuredContent).toMatchObject({
        matches: [{ threadId: "foreign-thread" }],
      });
      const clientTasks = yield* call(
        "list_scheduled_tasks",
        { projectId: foreignProject },
        clientScope("full-access"),
      );
      expect(clientTasks.structuredContent).toMatchObject({
        tasks: [{ scheduledTaskId: "foreign-task" }],
      });
    }).pipe(Effect.provide(registration));
  }),
);

const sendTargetId = ThreadId.make("send-target-thread");

it("does not copy the sender’s private title into a shared conversation", () => {
  const sender = { id: threadId, title: "Private appointment" };
  expect(McpInvocationContext.messageSender(scope, sender, { sharedWith: ["guest"] })).toEqual({
    senderThreadId: threadId,
  });
  expect(McpInvocationContext.messageSender(scope, sender, { ownerSubject: "guest" })).toEqual({
    senderThreadId: threadId,
  });
});

const sendCommand = {
  commandId: CommandId.make("mcp-core-send"),
  commandType: "message.dispatch",
};

it.effect.each([
  {
    outcome: "says that the missing workspace could not be recreated",
    refusal: new ThreadManagement.ThreadManagementWorktreeRestoreError({
      threadId: sendTargetId,
      cause: new Error("The branch no longer exists."),
    }),
    reply: {
      _tag: "OrchestratorMcpFailure",
      code: "thread_not_sendable",
      message:
        "Couldn't recreate the missing workspace of thread send-target-thread, so the message was not sent. The branch no longer exists.",
    },
  },
  {
    outcome: "passes on the text reason of an orchestrator rejection",
    refusal: new OrchestratorCommandRejectedError({
      ...sendCommand,
      cause: "Thread send-target-thread is deleted.",
    }),
    reply: {
      _tag: "OrchestratorMcpFailure",
      code: "orchestration_error",
      message: "Thread send-target-thread is deleted.",
    },
  },
  {
    outcome: "keeps an internal dispatch cause private",
    refusal: new OrchestratorDispatchError({
      ...sendCommand,
      cause: new Error("private-storage-path"),
    }),
    reply: {
      _tag: "OrchestratorMcpFailure",
      code: "orchestration_error",
      message: "The operation could not be completed.",
    },
  },
])("seszat_thread_send_attachments $outcome", ({ refusal, reply }) => {
  const stored = ChatImageAttachment.make({
    type: "image",
    id: "owned-image",
    name: "original.png",
    mimeType: "image/png",
    sizeBytes: 12,
  });
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({
        name: "seszat_thread_send_attachments",
        arguments: { threadId: sendTargetId, message: "See the file.", attachments: [stored] },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(declaredFailure(result)).toEqual(reply);
  }).pipe(
    Effect.provide(
      McpHttpServer.layerAttachmentToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
            getScopedThreadRecords: () =>
              Effect.succeed({
                ...McpToolAccessTestkit.idleThreadProjection(
                  McpToolAccessTestkit.liveThreadShell(sendTargetId),
                ),
                messages: [{ attachments: [stored] }],
              } as never),
            sendToThread: () => Effect.fail(refusal),
          }),
        ),
        Layer.provide(AssetSigner.layer.pipe(Layer.provideMerge(ServerSecretStore.layer))),
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-attachment-" })),
        Layer.provide(
          DocumentText.layer.pipe(
            Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
        Layer.provide(NodeCrypto.layer),
      ),
    ),
  );
});

it.effect(
  "seszat_thread_list settled:false with an empty statuses list lists the unsettled threads",
  () => {
    const unsettled = McpToolAccessTestkit.liveThreadShell(ThreadId.make("unsettled-thread"));
    const settled = {
      ...McpToolAccessTestkit.liveThreadShell(ThreadId.make("settled-thread")),
      settledOverride: "settled",
    } as const;
    return Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const result = yield* server
        .callTool({
          name: "seszat_thread_list",
          arguments: { projectId: unsettled.projectId, settled: false, statuses: [] },
        })
        .pipe(
          Effect.provideService(
            McpInvocationContext.McpInvocationContext,
            clientScope("full-access"),
          ),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      expect(result.isError).toBe(false);
      expect(result.structuredContent).toMatchObject({
        threads: [{ threadId: unsettled.id, settled: false }],
        total: 1,
      });
    }).pipe(
      Effect.provide(
        layerOrchestratorToolkit.pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(
            Layer.mock(ThreadManagement.ThreadManagementService)({
              listScopedThreads: () => Effect.succeed([unsettled, settled]),
              getShellSnapshot: () => Effect.succeed({ threads: [unsettled, settled] } as never),
            }),
          ),
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(Layer.mock(ProviderRegistry.ProviderRegistry)({})),
          Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
          Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
          Layer.provide(
            Layer.mock(ProjectService.ProjectService)({
              getById: (projectId) =>
                Effect.succeedSome({
                  id: projectId,
                  title: "MCP test",
                  workspaceRoot: "/repo",
                  defaultModelSelection: null,
                  scripts: [],
                  createdAt: "2026-10-18T00:00:00.000Z",
                  updatedAt: "2026-10-18T00:00:00.000Z",
                  deletedAt: null,
                }),
            }),
          ),
          Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
          Layer.provide(Layer.mock(PeerForwarding.PeerForwarding)({})),
          Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
          Layer.provide(Layer.mock(PeerLinks.PeerLinks)({})),
          Layer.provide(Layer.mock(RemoteDelegation.RemoteDelegation)({})),
        ),
      ),
    );
  },
);
