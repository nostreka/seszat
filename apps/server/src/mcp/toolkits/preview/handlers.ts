import * as HostProcess from "@seszat/shared/HostProcess";
import { isLoopbackUrl, normalizePreviewUrl } from "@seszat/shared/preview";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import {
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  PREVIEW_RECORDING_STOP_TIMEOUT_MS,
  PreviewAutomationNoAvailableHostError,
  PreviewAutomationRecordingTransferError,
  PreviewAutomationRecordingDesktopUpdateRequiredError,
  PreviewAutomationRecordingArtifact,
  PreviewAutomationActInputs,
  type DevLinkError,
  OrchestratorMcpFailure,
  type ToolActivityIcon,
  type ThreadId,
  type EnvironmentPortTarget,
  type PreviewAutomationOperation,
  type PreviewAutomationOpenInput,
  type PreviewAutomationRecordingStatus,
  type PreviewAutomationResizeResult,
  type PreviewAutomationSetColorSchemeResult,
  type PreviewAutomationSnapshot,
  type PreviewAutomationSnapshotMetadata,
  type PreviewAutomationStatus,
  type PreviewAutomationTabTargetInput,
  type PreviewAutomationUploadInput,
  type PreviewTabId,
} from "@seszat/contracts";

import {
  parseAttachmentUuid,
  parseAttachmentFileExtension,
  PENDING_ATTACHMENT_THREAD_SEGMENT,
  toSafeThreadAttachmentSegment,
} from "../../../attachmentStore.ts";
import { resolveAttachmentRelativePath } from "../../../attachmentPaths.ts";
import * as ServerConfig from "../../../config.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import type { Command, Scene } from "@seszat/sdk/gecko";
import * as DevLinks from "../../../preview/DevLinks.ts";
import { answerPicker } from "../../../preview/GeckoUpload.ts";
import { geckoSocket } from "../../../preview/PreviewBrowserHost.ts";
import { resolveSharedPreviewThreadId } from "../../../preview/SharedThreadScope.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import { authorizeOwnerBrowser } from "../../BrowserTabs.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as PreviewAutomationBroker from "../../PreviewAutomationBroker.ts";
import {
  DevLinksToolkit,
  PreviewSnapshotToolkit,
  PreviewStandardToolkit,
  PreviewToolkit,
} from "./tools.ts";

/** Whether a preview the agent
 * said nothing about surfaces is the user's `browserAutoShowFloatingPreview`
 * preference, which is desktop-local and unreadable from here — filling in
 * `true` would silently override it for every `preview_open`.
 */
function normalizePreviewOpenInput(input: PreviewAutomationOpenInput): PreviewAutomationOpenInput {
  const open = input.open ?? input.show;
  return {
    ...input,
    ...(open === undefined ? {} : { open, show: open }),
    reuseExistingTab: input.reuseExistingTab ?? true,
  };
}

const loopbackPage = (url: string | undefined): URL | undefined => {
  try {
    const page = url === undefined ? undefined : new URL(normalizePreviewUrl(url));
    return page && isLoopbackUrl(page) ? page : undefined;
  } catch {
    return undefined; // The browser reports what is wrong with the URL.
  }
};

// On a desktop `localhost` is another computer, so the page goes through the port tunnel. A name
// under .localhost can be the address of such a tunnel, or matter to the server itself.
const devServerTarget = (page: URL | undefined): EnvironmentPortTarget | undefined =>
  page && !page.hostname.endsWith(".localhost")
    ? {
        kind: "environment-port",
        port: Number(page.port) || (page.protocol === "https:" ? 443 : 80),
        protocol: page.protocol === "https:" ? "https" : "http",
        path: page.pathname + page.search + page.hash,
      }
    : undefined;

const invoke = Effect.fn("PreviewToolkit.invoke")(function* <A>(
  operation: PreviewAutomationOperation,
  input: unknown,
  timeoutMs?: number,
  tabId?: PreviewTabId,
  routing?: Pick<
    PreviewAutomationBroker.PreviewAutomationInvokeInput,
    "onHost" | "remoteDevServer" | "desktop" | "onDesktop"
  >,
): Effect.fn.Return<
  { result: A; toolIcon?: ToolActivityIcon },
  import("@seszat/contracts").PreviewAutomationError,
  | McpInvocationContext.McpInvocationContext
  | ThreadManagementService.ThreadManagementService
  | PreviewAutomationBroker.PreviewAutomationBroker
> {
  const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
  // Every browser refuses such a thread. Say why here, before routing reports a missing browser.
  const shell = yield* threads
    .getThreadShell(scope.thread.threadId)
    .pipe(Effect.orElseSucceed(() => null));
  if (shell?.linkOrigin !== undefined)
    return yield* new PreviewAutomationNoAvailableHostError({
      browserReason: "linkedThread",
      operation,
      environmentId: scope.environmentId,
      threadId: scope.thread.threadId,
      providerSessionId: scope.thread.providerSessionId,
      providerInstanceId: scope.thread.providerInstanceId,
    });
  const sharedThreadId = yield* resolveSharedPreviewThreadId(
    scope.thread.threadId,
    threads.getThreadShell,
    { requireUnarchived: true },
  );
  let targetTabId = tabId;
  const result = yield* broker.invoke<A>({
    onTargetTab: (resolvedTabId) => {
      targetTabId = resolvedTabId;
    },
    scope,
    sharedThreadId,
    operation,
    input,
    ...routing,
    ...(timeoutMs === undefined ? {} : { timeoutMs }),
    ...(tabId === undefined ? {} : { tabId }),
  });
  if (
    ["status", "open", "navigate", "snapshot", "close", "command", "requestTakeover"].includes(
      operation,
    )
  )
    return { result };
  const statusTabId =
    (operation !== "evaluate" && typeof result === "object" && result !== null
      ? (result as { tabId?: PreviewTabId }).tabId
      : undefined) ?? targetTabId;
  const page = yield* broker
    .invoke<PreviewAutomationStatus>({
      scope,
      sharedThreadId,
      operation: "status",
      input: {},
      timeoutMs: 500,
      updateCurrentTab: false,
      ...(statusTabId === undefined ? {} : { tabId: statusTabId }),
    })
    .pipe(Effect.orElseSucceed(() => null));
  return {
    result,
    ...(page?.url && /^https?:\/\//i.test(page.url) && page.url.length <= 4096
      ? { toolIcon: { _tag: "website" as const, pageUrl: page.url } }
      : {}),
  };
});

const invokeTargeted = <A extends object>(
  operation: PreviewAutomationOperation,
  input: {
    readonly tabId?: PreviewTabId | undefined;
    readonly [key: string]: unknown;
  },
  timeoutMs?: number,
  routing?: Parameters<typeof invoke>[4],
) => {
  const { tabId, ...operationInput } = input;
  return invoke<A>(operation, operationInput, timeoutMs, tabId, routing).pipe(
    Effect.map(({ result, toolIcon }) => ({
      ...result,
      ...(toolIcon ? { toolIcon } : {}),
    })),
  );
};

/**
 * One step of a file transfer with a desktop tab. The desktop answers like a remote Firefox, so
 * both share the code that splits files and picks up an interrupted transfer.
 */
const desktopStep = Effect.fn("PreviewToolkit.desktopStep")(function* (tabId: PreviewTabId) {
  const run = Effect.runPromiseWith(
    yield* Effect.context<Effect.Services<ReturnType<typeof invoke<Partial<Scene>>>>>(),
  );
  return async (command: Command) => {
    const { result: meta } = await run(
      invoke<Partial<Scene> & { data?: string }>("command", command, undefined, tabId),
    );
    if (meta.refused) throw new Error(`The desktop refused the file (${meta.refused}).`);
    return { meta };
  };
});

const transferFailure = (cause: unknown) =>
  new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: cause instanceof Error ? cause.message : String(cause),
  });

const uploadFiles = Effect.fn("PreviewToolkit.upload")(function* (
  input: PreviewAutomationUploadInput,
) {
  const deadline = performance.now() + (input.timeoutMs ?? 15_000);
  const { picker, tabId, ...result } = yield* invokeTargeted<{
    picker?: { id: number; multiple: boolean };
    tabId?: PreviewTabId;
  }>("upload", input, input.timeoutMs);
  if (!picker || !tabId) return result;
  // Only a desktop leaves the files to this host, because it cannot read them.
  const send = yield* desktopStep(tabId);
  yield* Effect.tryPromise({
    try: () => answerPicker(picker, [...input.paths], deadline, send),
    catch: transferFailure,
  });
  return result;
});

const statusWithFiles = Effect.fn("PreviewToolkit.status")(function* (
  input: PreviewAutomationTabTargetInput,
) {
  const { transfers, ...status } = yield* invokeTargeted<
    PreviewAutomationStatus & { transfers?: unknown }
  >("status", input);
  const tabId = input.tabId ?? status.tabId;
  if (transfers === undefined || !tabId) return status;
  const { thread } = yield* McpInvocationContext.requireThreadMcpCapability("preview");
  const downloads = yield* (yield* PreviewAutomationBroker.PreviewAutomationBroker).downloads;
  const send = yield* desktopStep(tabId);
  const saved = yield* Effect.tryPromise({
    try: () =>
      downloads.sync(
        // Tabs get new IDs with every turn. The files stay with the thread.
        toSafeThreadAttachmentSegment(thread.threadId) ?? "thread",
        transfers,
        performance.now() + 14_000,
        async (download, offset) => {
          const { meta } = await send({ op: "download", download, offset });
          return Buffer.from(meta.data ?? "", "base64");
        },
      ),
    catch: transferFailure,
  }).pipe(
    // A file that cannot be copied now must not hide the page or its question. The next status tries again.
    Effect.tapError((error) => Effect.logWarning("Could not copy a download", error.message)),
    Effect.orElseSucceed(() => undefined),
  );
  return { ...status, ...(saved && { downloads: saved }) };
});

const decodeActInput = Record.map(PreviewAutomationActInputs, (schema) =>
  Schema.decodeUnknownEffect(schema),
);

const UploadedRecordingArtifact = Schema.Struct({
  ...PreviewAutomationRecordingArtifact.fields,
  uploadedAttachmentId: Schema.optional(Schema.String),
});
const decodeUploadedRecordingArtifact = Schema.decodeUnknownEffect(UploadedRecordingArtifact);

export const claimPreviewRecording = Effect.fn("PreviewToolkit.claimRecording")(function* (
  threadId: ThreadId,
  response: unknown,
) {
  const artifact = yield* decodeUploadedRecordingArtifact(response).pipe(
    Effect.mapError(
      (cause) =>
        new PreviewAutomationRecordingTransferError({
          threadId,
          cause,
        }),
    ),
  );
  if (!artifact.uploadedAttachmentId) {
    return yield* new PreviewAutomationRecordingDesktopUpdateRequiredError({ threadId });
  }
  const config = yield* ServerConfig.ServerConfig;
  const uuid = parseAttachmentUuid(artifact.uploadedAttachmentId);
  const extension = parseAttachmentFileExtension(artifact.uploadedAttachmentId);
  const threadSegment = toSafeThreadAttachmentSegment(threadId);
  const pendingId = `${PENDING_ATTACHMENT_THREAD_SEGMENT}-${uuid}-${extension}`;
  if (!uuid || !extension || !threadSegment || artifact.uploadedAttachmentId !== pendingId) {
    return yield* new PreviewAutomationRecordingTransferError({
      threadId,
    });
  }
  const finalId = `${threadSegment}-${uuid}-${extension}`;
  const currentPath = resolveAttachmentRelativePath({
    attachmentsDir: config.attachmentsDir,
    relativePath: `${pendingId}.${extension}`,
  });
  const finalPath = resolveAttachmentRelativePath({
    attachmentsDir: config.attachmentsDir,
    relativePath: `${finalId}.${extension}`,
  });
  if (!currentPath || !finalPath) {
    return yield* new PreviewAutomationRecordingTransferError({ threadId });
  }
  const fileSystem = yield* FileSystem.FileSystem;
  const validateFile = (filePath: string) =>
    fileSystem.stat(filePath).pipe(
      Effect.filterOrFail(
        (stat) =>
          stat.type === "File" &&
          Number(stat.size) === artifact.sizeBytes &&
          artifact.sizeBytes > 0 &&
          artifact.sizeBytes <= PROVIDER_SEND_TURN_MAX_FILE_BYTES,
        () => new PreviewAutomationRecordingTransferError({ threadId }),
      ),
    );
  yield* Effect.gen(function* () {
    yield* validateFile(currentPath);
    yield* fileSystem.rename(currentPath, finalPath);
  }).pipe(
    Effect.catchIf(
      (cause) =>
        cause._tag !== "PreviewAutomationRecordingTransferError" &&
        cause.reason._tag === "NotFound",
      () => validateFile(finalPath),
    ),
    Effect.mapError((cause) => new PreviewAutomationRecordingTransferError({ threadId, cause })),
  );
  const { uploadedAttachmentId: _uploadedAttachmentId, ...recording } = artifact;
  return { ...recording, id: finalId, path: finalPath };
});

const handlers = {
  preview_close: McpToolAccess.actsAsCaller((input) => invokeTargeted<object>("close", input)),
  preview_request_takeover: McpToolAccess.actsAsCaller(({ tabId, ...input }) =>
    invoke("requestTakeover", input, undefined, tabId).pipe(
      Effect.mapError((error) =>
        error._tag === "PreviewAutomationControlInterruptedError"
          ? error
          : new OrchestratorMcpFailure({
              code: "invalid_request",
              message:
                "Use a tab you control in this thread's Browser (remote Firefox). Check preview_status and preview_snapshot, or ask the person directly for other tabs.",
            }),
      ),
      Effect.as({
        message:
          "The person has been asked. End your turn now. After their answer, take a fresh preview_snapshot to check the page before continuing.",
      }),
    ),
  ),
  preview_dialog: McpToolAccess.actsAsCaller((input) =>
    invokeTargeted<PreviewAutomationStatus>("dialog", input),
  ),
  preview_status: McpToolAccess.readsAsCaller((input) => statusWithFiles(input ?? {})),
  // Models often pass a dev server as both `url` and `target`; the target knows the environment.
  preview_open: McpToolAccess.actsAsCaller(({ target, url, ...input }) =>
    Effect.gen(function* () {
      const page = loopbackPage(url);
      const port = target ?? devServerTarget(page);
      const automatic = input.profileId === undefined;
      const newDevServer = automatic && input.tabId === undefined && port !== undefined;
      let openedWithTarget = false;
      const { tabId, ...desktopInput } = input;
      const routing = {
        // One call opens the page there. A name under .localhost only means something on the host.
        ...((input.profileId === undefined || input.profileId === "agent") &&
        (port || (!page && tabId === undefined))
          ? {
              desktop: {
                website: port === undefined,
                input: {
                  ...normalizePreviewOpenInput(desktopInput),
                  profileId: "agent",
                  ...(port ? { target: port } : url === undefined ? {} : { url }),
                },
              },
              onDesktop: () => {
                openedWithTarget = true;
              },
            }
          : {}),
        ...(newDevServer
          ? {
              remoteDevServer: {
                input: {
                  ...normalizePreviewOpenInput(desktopInput),
                  reuseExistingTab: false,
                  target: port,
                },
                onSelected: () => {
                  openedWithTarget = true;
                },
              },
            }
          : {}),
        ...(target === undefined
          ? {
              onHost: () => {
                openedWithTarget = true;
              },
            }
          : {}),
      };
      // On a desktop, a development server uses a separate isolated tab and its existing port tunnel.
      if (newDevServer) input = { ...input, profileId: "agent", reuseExistingTab: false };
      // Gecko must reject a dev-server target before creating a blank catalog entry.
      if (
        target &&
        input.profileId !== "agent" &&
        input.profileId !== "shared" &&
        geckoSocket(yield* HostProcess.Environment) !== undefined
      ) {
        return yield* invokeTargeted<PreviewAutomationStatus>(
          "open",
          { ...normalizePreviewOpenInput(input), target },
          undefined,
          routing,
        );
      }
      const baseOpenInput = normalizePreviewOpenInput(
        target === undefined && url !== undefined && !newDevServer ? { ...input, url } : input,
      );
      const opened = yield* invokeTargeted<PreviewAutomationStatus>(
        "open",
        target !== undefined && input.tabId !== undefined
          ? { ...baseOpenInput, target }
          : baseOpenInput,
        input.profileId === "shared" ? 60_000 : undefined,
        routing,
      );
      if (openedWithTarget || opened.tabId === null) return opened;
      const navigateTarget = target ?? (automatic ? port : undefined);
      if (navigateTarget === undefined) return opened;
      return yield* invokeTargeted<PreviewAutomationStatus>("navigate", {
        target: navigateTarget,
        tabId: opened.tabId,
      });
    }),
  ),
  preview_navigate: McpToolAccess.actsAsCaller((input) => {
    const { url, tabId: _tabId, ...rest } = input;
    const target = devServerTarget(
      loopbackPage(input.target?.kind === "url" ? input.target.url : url),
    );
    return invokeTargeted<PreviewAutomationStatus>(
      "navigate",
      input,
      input.timeoutMs,
      target && { desktop: { website: false, input: { ...rest, target } } },
    );
  }),
  preview_resize: McpToolAccess.actsAsCaller((input) =>
    invokeTargeted<PreviewAutomationResizeResult>("resize", input, input.timeoutMs),
  ),
  preview_set_appearance: McpToolAccess.actsAsCaller((input) =>
    invokeTargeted<PreviewAutomationSetColorSchemeResult>("setColorScheme", input),
  ),
  preview_snapshot: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { includeImage, save, ...operationInput } = input ?? {};
      // The saved file is for people, so it keeps the resolution the agent's image is capped below.
      const service = yield* (yield* PreviewAutomationBroker.PreviewAutomationBroker)
        .usesBrowserService;
      return yield* invokeTargeted<PreviewAutomationSnapshot | PreviewAutomationSnapshotMetadata>(
        "snapshot",
        {
          ...operationInput,
          ...(save === true ? { fullScreenshot: true } : {}),
          ...(includeImage === true || save === true
            ? service
              ? { pixelsRequired: true }
              : {}
            : { pixelsRequired: false }),
        },
      );
    }),
  ),
  preview_act: McpToolAccess.actsAsCaller(({ action, ...input }) =>
    // The flat schema offers modifiers to every action; decoding would silently drop them.
    (input.modifiers !== undefined && !("modifiers" in PreviewAutomationActInputs[action].fields)
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "invalid_request",
            message: `${action} does not take modifiers; only click and press do.`,
          }),
        )
      : decodeActInput[action](input).pipe(
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({ code: "invalid_request", message: cause.message }),
          ),
        )
    ).pipe(
      Effect.flatMap((decoded) =>
        "paths" in decoded
          ? uploadFiles(decoded)
          : invokeTargeted<object>(
              action,
              decoded,
              "timeoutMs" in decoded ? decoded.timeoutMs : undefined,
            ),
      ),
    ),
  ),
  preview_evaluate: McpToolAccess.actsAsCaller(({ tabId, ...input }) =>
    invoke<unknown>("evaluate", input, undefined, tabId).pipe(
      Effect.map(({ result, toolIcon }) => ({
        value: result ?? null,
        ...(toolIcon ? { toolIcon } : {}),
      })),
    ),
  ),
  preview_wait_for: McpToolAccess.readsAsCaller((input) =>
    invokeTargeted<object>("waitFor", input, input.timeoutMs),
  ),
  preview_recording_start: McpToolAccess.actsAsCaller((input) =>
    invokeTargeted<PreviewAutomationRecordingStatus>("recordingStart", input ?? {}).pipe(
      Effect.map((status) => ({ ...status, maxSizeBytes: PROVIDER_SEND_TURN_MAX_FILE_BYTES })),
    ),
  ),
  preview_recording_stop: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.requireThreadMcpCapability("preview");
      const { tabId, ...operationInput } = input;
      const response = yield* invoke<unknown>(
        "recordingStop",
        { ...operationInput, transferToEnvironment: true },
        PREVIEW_RECORDING_STOP_TIMEOUT_MS,
        tabId,
      );
      const artifact = yield* claimPreviewRecording(scope.thread.threadId, response.result);
      return { ...artifact, ...(response.toolIcon ? { toolIcon: response.toolIcon } : {}) };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof PreviewToolkit.tools>;

const { preview_snapshot, ...standardHandlers } = handlers;

export const layerStandard = McpToolAccess.toLayer(PreviewStandardToolkit, standardHandlers);

export const layerSnapshot = McpToolAccess.toLayer(PreviewSnapshotToolkit, {
  preview_snapshot,
});

// A link opens the owner's machine to the internet, so only their own conversation gets one. A
// subagent's links would end with its thread, so its parent shares instead.
const devLinksThread = Effect.gen(function* () {
  const scope = yield* McpInvocationContext.McpInvocationContext.pipe(
    Effect.flatMap((invocation) =>
      McpInvocationContext.requireThreadScope(invocation, "Sharing a dev server"),
    ),
  );
  const threads = yield* ThreadManagementService.ThreadManagementService;
  if (
    scope.thread.subagent === true ||
    !(yield* authorizeOwnerBrowser(threads.getThreadShell)(scope))
  ) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message:
        "Only the main agent of the machine owner's own conversation can share a dev server. A subagent asks its parent.",
    });
  }
  return { threadId: scope.thread.threadId, devLinks: yield* DevLinks.DevLinks };
});

const devLinkFailureCodes = {
  unavailable: "orchestration_error",
  forbidden: "capability_denied",
  disabled: "capability_denied",
  own_port: "invalid_request",
  not_listening: "invalid_request",
  limit: "invalid_request",
} as const satisfies Record<DevLinkError["reason"], OrchestratorMcpFailure["code"]>;

export const layerDevLinks = McpToolAccess.toLayer(DevLinksToolkit, {
  share_dev_server: McpToolAccess.actsAsCaller(({ port, path }) =>
    Effect.gen(function* () {
      const { threadId, devLinks } = yield* devLinksThread;
      const { id, url, expiresAt } = yield* devLinks
        .create({ threadId, port, ...(path === undefined ? {} : { path }) })
        .pipe(
          Effect.mapError(
            ({ reason, message }) =>
              new OrchestratorMcpFailure({ code: devLinkFailureCodes[reason], message }),
          ),
        );
      return { id, url, expiresAt };
    }),
  ),
  stop_sharing_dev_server: McpToolAccess.actsAsCaller(({ id, port }) =>
    Effect.gen(function* () {
      const { threadId, devLinks } = yield* devLinksThread;
      const links = (yield* devLinks.list).filter(
        (link) =>
          link.threadId === threadId &&
          (id === undefined || link.id === id) &&
          (port === undefined || link.port === port),
      );
      yield* Effect.forEach(links, (link) => devLinks.revoke(link.id), { discard: true });
      return { stoppedPorts: links.map((link) => link.port) };
    }),
  ),
});
