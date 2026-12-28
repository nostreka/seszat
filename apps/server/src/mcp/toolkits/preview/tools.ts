import {
  BrowserNavigationTarget,
  DevLink,
  DevLinkCreateInput,
  OrchestratorMcpFailure,
  ToolActivityIcon,
  PreviewAutomationActInput,
  PreviewAutomationDialogInput,
  PreviewAutomationError,
  PreviewAutomationEvaluateInput,
  PreviewAutomationNavigateInput,
  PreviewAutomationOpenInput,
  PreviewRequestTakeoverInput,
  PreviewAutomationRecordingArtifact,
  PreviewAutomationRecordingStatus,
  PreviewAutomationResizeInput,
  PreviewAutomationResizeResult,
  PreviewAutomationSelectResult,
  PreviewAutomationSetColorSchemeInput,
  PreviewAutomationSetColorSchemeResult,
  PreviewAutomationSnapshot,
  PreviewAutomationSnapshotMetadata,
  PreviewAutomationStatus,
  PreviewAutomationTabTargetInput,
  PreviewAutomationWaitForInput,
} from "@seszat/contracts";
import * as Schema from "effect/Schema";
import * as FileSystem from "effect/FileSystem";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as PreviewAutomationBroker from "../../PreviewAutomationBroker.ts";
import * as ServerConfig from "../../../config.ts";
import * as DevLinks from "../../../preview/DevLinks.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  PreviewAutomationBroker.PreviewAutomationBroker,
];

const PreviewToolFailure = Schema.Union([PreviewAutomationError, OrchestratorMcpFailure]);

const presentationFields = { toolIcon: Schema.optional(ToolActivityIcon) };

const PreviewActionResult = Schema.Struct(presentationFields);

const browserTool = <T extends Tool.Any>(tool: T): T =>
  tool
    .annotate(Tool.OpenWorld, true)
    .annotate(Tool.Destructive, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients) as T;

const safeBrowserTool = <T extends Tool.Any>(tool: T): T =>
  tool
    .annotate(Tool.OpenWorld, true)
    .annotate(Tool.Destructive, false)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients) as T;

const readonlyBrowserTool = <T extends Tool.Any>(tool: T): T =>
  safeBrowserTool(tool).annotate(Tool.Readonly, true).annotate(Tool.Idempotent, true) as T;

const PreviewStatusTool = Tool.make("preview_status", {
  description:
    "Omit tabId to refresh all of this conversation's tabs, in the user's desktop Nostreka, in remote Firefox and earlier ones on this host, including tabs shared during this turn. `browser` names where a page runs, `unsupported` lists what that browser cannot do, and `opensIn` says where preview_open puts a new page. Use each tab's browserAccess and ownedByCaller. Watch allows only preview_status, preview_snapshot and preview_wait_for. After a handover or reconnect, refresh the list and take a new snapshot before acting. After downloading on a server tab, pass its tabId to get completed files and their local paths in downloads. Repeat for large transfers.",
  parameters: PreviewAutomationTabTargetInput,
  success: PreviewAutomationStatus,
  failure: PreviewToolFailure,
  dependencies,
})
  .annotate(Tool.Title, "Get preview status")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

// `url` already covers websites, so open only adds the dev-server target.
const EnvironmentPortTarget = BrowserNavigationTarget.members[1];

const PreviewOpenTool = browserTool(
  Tool.make("preview_open", {
    description:
      "Open a tab under this conversation. Omit `profileId` for automatic placement. Public HTTPS sites open in remote Firefox when connected, otherwise in the conversation's authorized desktop Nostreka. Development servers prefer that desktop. Without it, HTTP dev servers open in a new remote Firefox tab. If neither browser is available, nothing opens and the error says what the user can do. `browser` in the reply names the place. The page stays there, and an action that browser cannot do fails instead of running elsewhere. For an HTTP dev server on the agent host, pass `target:{kind:'environment-port',port}` and keep the server on loopback. Use `url` for a website. Use `profileId:'shared'` to ask for a personal tab. After a timeout the page may have opened, so check preview_status before calling again. Omit `open` for a normal non-intrusive reveal, `open=false` to work in the background without requesting attention, or `open=true` to request attention. Reuses your current tab unless `tabId` or `reuseExistingTab=false` says otherwise. Parallel calls in one session must each use `reuseExistingTab=false`, then their own returned `tabId`.",
    parameters: PreviewAutomationOpenInput.mapFields(
      (fields) => ({ ...fields, target: Schema.optional(EnvironmentPortTarget) }),
      { unsafePreserveChecks: true },
    ),
    success: PreviewAutomationStatus,
    failure: PreviewToolFailure,
    dependencies,
  })
    .annotate(Tool.Title, "Open browser preview")
    .annotate(Tool.Destructive, false),
);

const PreviewRequestTakeoverTool = safeBrowserTool(
  Tool.make("preview_request_takeover", {
    description:
      "Ask the person to take over your current tab in the owner's Browser (remote Firefox). Give a short plain instruction. Choose a locator from the latest snapshot or a kind for a protected field, or omit both for a whole-page step. Private sign-in defaults on for kind and off otherwise. End your turn after asking. After the answer take a fresh preview_snapshot before continuing.",
    parameters: PreviewRequestTakeoverInput,
    success: Schema.Struct({ message: Schema.String }),
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Ask for help on a page"),
).annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutOwnerBrowser);

const PreviewDialogTool = browserTool(
  Tool.make("preview_dialog", {
    description:
      "Answer `preview_status` dialogs with `promptText` for prompts. HTTP sign-in is user-only. Dismiss it with its `authChallengeId`.",
    parameters: PreviewAutomationDialogInput,
    success: PreviewAutomationStatus,
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Resolve browser dialog"),
);

const PreviewNavigateTool = safeBrowserTool(
  Tool.make("preview_navigate", {
    description:
      "Navigate the chosen tab. Pass `url` for a website, or `target:{kind:'environment-port',port}` for a dev server (desktop Nostreka only; in remote Firefox, open dev servers with `preview_open` without `tabId`, or navigate within an open dev tab using its `http://nostreka-....localhost:<port>` URL). Exactly one of `url` and `target`.",
    parameters: PreviewAutomationNavigateInput,
    success: PreviewAutomationStatus,
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Navigate browser preview"),
);

const PreviewResizeTool = safeBrowserTool(
  Tool.make("preview_resize", {
    description:
      "Resize the chosen tab: {mode:'fill'}, {mode:'freeform',width,height}, or {mode:'preset',preset,orientation}. Changes CSS size only, not the user agent.",
    parameters: PreviewAutomationResizeInput,
    success: Schema.Struct({ ...PreviewAutomationResizeResult.fields, ...presentationFields }),
    failure: PreviewToolFailure,
    dependencies,
  })
    .annotate(Tool.Title, "Resize browser viewport")
    .annotate(Tool.Idempotent, true),
);

const PreviewSetAppearanceTool = safeBrowserTool(
  Tool.make("preview_set_appearance", {
    description:
      "Set `prefers-color-scheme` for the chosen tab: 'dark', 'light', or 'system' to clear the override.",
    parameters: PreviewAutomationSetColorSchemeInput,
    success: Schema.Struct({
      ...PreviewAutomationSetColorSchemeResult.fields,
      ...presentationFields,
    }),
    failure: PreviewToolFailure,
    dependencies,
  })
    .annotate(Tool.Title, "Set preview appearance")
    .annotate(Tool.Idempotent, true),
);

// Not read-only: save=true writes the screenshot to disk.
export const PreviewSnapshotTool = safeBrowserTool(
  Tool.make("preview_snapshot", {
    description:
      "Use it only when the current request asks for browser work, including checking an edit in the browser. Never use it unasked to verify your own edit, or to repeat a snapshot from an earlier turn. Returns page state, elements, diagnostics, viewport size in CSS pixels when available and screenshot size in image pixels. In Firefox tabs the text and controls are those in view, so scroll for the rest. Target one element with `locator='aria-ref=<ref>'` from `accessibilityTree`. Refs die on navigation, a new snapshot, or handoff. Text caps near 20 KB; where permitted, `preview_evaluate` reads more. To show a screenshot when asked: `save=true`, then embed ![alt](screenshotPath).",
    parameters: Schema.Struct({
      ...PreviewAutomationTabTargetInput.fields,
      includeImage: Schema.optional(
        Schema.Boolean.annotate({
          description: "Default false. True only to see the page.",
        }),
      ),
      save: Schema.optional(
        Schema.Boolean.annotate({
          description: "Write PNG, return `screenshotPath`.",
        }),
      ),
    }),
    success: Schema.Union([PreviewAutomationSnapshot, PreviewAutomationSnapshotMetadata]),
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Inspect browser page"),
);

const PreviewActTool = browserTool(
  Tool.make("preview_act", {
    description:
      "Act on the chosen tab. Use `locator='aria-ref=<ref>'` from `preview_snapshot`. You can also click or drag at integer `x` and `y` in CSS pixels from the top left of `viewport` in `preview_snapshot` or `preview_status`. Multiply image x by viewport width / image width and y by viewport height / image height. On a 2560×1600 screenshot of a 1280×800 viewport, click image point (600,400) with `x=300,y=200`. In Firefox tabs, take a fresh snapshot this turn and after any change of page, scroll position or viewport. `timeoutMs` defaults to 15000. click: `button`, `clickCount` 1 to 3, optional `modifiers` (e.g. `Control`, `Meta`, `Shift`). type: literal `text`, `clear=true` replaces it. hover: shows menus or tooltips. select: `values` in one native <select>, by value or label; for a custom dropdown, click it open, then click the option. drag: `source` and `target` each take a locator string or `{x,y}`. Firefox tabs support mouse drags within one frame. Native HTML drag and drop and wheel zoom are unsupported. upload: absolute `paths` answer the file picker `preview_status` reports, [] cancels it, or a `locator` sets an <input type=file>. press: one `key`, such as 'Enter', with `modifiers`, to the focused element; click a field first to focus it. scroll: the tab, or one container with a locator; positive `deltaY` scrolls down, positive `deltaX` right.",
    parameters: PreviewAutomationActInput,
    success: Schema.Union([
      Schema.Struct({ ...PreviewAutomationSelectResult.fields, ...presentationFields }),
      PreviewActionResult,
    ]),
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Act in preview page"),
);

/** Wrap non-objects: MCP requires object structuredContent, and Claude Code rejects invalid results entirely. */
export const PreviewEvaluateResult = Schema.Struct({
  ...presentationFields,
  value: Schema.Unknown.annotate({
    description: "The JSON-serializable value the expression produced, or null.",
  }),
});

const PreviewEvaluateTool = browserTool(
  Tool.make("preview_evaluate", {
    description:
      "Run JavaScript in the page. It can change page state. Returns `{value}`, up to 64 KB. Needs your tab or an unclaimed one. In a native browser this requires an isolated agent tab you control. Personal tabs never allow scripts. Use `preview_snapshot` for read access. Page tools write only on user request. Show results with `html_render`, never page tools.",
    parameters: PreviewAutomationEvaluateInput,
    success: PreviewEvaluateResult,
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Evaluate JavaScript in preview"),
);

const PreviewWaitForTool = readonlyBrowserTool(
  Tool.make("preview_wait_for", {
    description:
      "Wait until all given locator, selector, text, and URL conditions match in the chosen tab.",
    parameters: PreviewAutomationWaitForInput,
    success: PreviewActionResult,
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Wait for preview page condition"),
);

const PreviewRecordingStartTool = safeBrowserTool(
  Tool.make("preview_recording_start", {
    description: "Start recording the chosen tab.",
    parameters: PreviewAutomationTabTargetInput,
    success: Schema.Struct({
      ...PreviewAutomationRecordingStatus.fields,
      maxSizeBytes: Schema.Int,
      ...presentationFields,
    }),
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Start browser recording"),
);

const PreviewRecordingStopTool = safeBrowserTool(
  Tool.make("preview_recording_stop", {
    description:
      "Stop recording the chosen tab. Returns a local path to the recording file (max 50 MiB).",
    parameters: PreviewAutomationTabTargetInput,
    success: Schema.Struct({ ...PreviewAutomationRecordingArtifact.fields, ...presentationFields }),
    failure: PreviewToolFailure,
    dependencies: [...dependencies, FileSystem.FileSystem, ServerConfig.ServerConfig],
  }).annotate(Tool.Title, "Stop browser recording"),
);

const PreviewCloseTool = browserTool(
  Tool.make("preview_close", {
    description: "Close a tab you control in this thread. Personal tabs stay open.",
    parameters: PreviewAutomationTabTargetInput,
    success: PreviewActionResult,
    failure: PreviewToolFailure,
    dependencies,
  }).annotate(Tool.Title, "Close browser preview"),
);

export const PreviewToolkit = Toolkit.make(
  PreviewCloseTool,
  PreviewRequestTakeoverTool,
  PreviewDialogTool,
  PreviewStatusTool,
  PreviewOpenTool,
  PreviewNavigateTool,
  PreviewResizeTool,
  PreviewSetAppearanceTool,
  PreviewSnapshotTool,
  PreviewActTool,
  PreviewEvaluateTool,
  PreviewWaitForTool,
  PreviewRecordingStartTool,
  PreviewRecordingStopTool,
);

export const PreviewStandardToolkit = Toolkit.make(
  PreviewCloseTool,
  PreviewRequestTakeoverTool,
  PreviewDialogTool,
  PreviewStatusTool,
  PreviewOpenTool,
  PreviewNavigateTool,
  PreviewResizeTool,
  PreviewSetAppearanceTool,
  PreviewActTool,
  PreviewEvaluateTool,
  PreviewWaitForTool,
  PreviewRecordingStartTool,
  PreviewRecordingStopTool,
);

export const PreviewSnapshotToolkit = Toolkit.make(PreviewSnapshotTool);

const devLinkDependencies = [
  McpInvocationContext.McpInvocationContext,
  ThreadManagementService.ThreadManagementService,
  DevLinks.DevLinks,
];

const ShareDevServerTool = Tool.make("share_dev_server", {
  description:
    "Get a public link to an HTTP dev server on the agent host's loopback. It opens the page to ANYONE with the link on the public internet, without signing in, for 24 hours or until you stop it. Use it only when the person asked for a link that works outside Nostreka. To show or test a page, use preview_open. Tell the person the link and when it ends. The page must call its API and hot reload through relative addresses: an absolute localhost URL does not work for visitors. A stopped server keeps its link and works again on the same port. Calling this again for the port returns the same link and does not extend it.",
  parameters: Schema.Struct({
    port: DevLinkCreateInput.fields.port.annotate({ description: "Dev-server TCP port." }),
    path: Schema.optional(DevLinkCreateInput.fields.path.schema).annotate({
      description: "Path, query and fragment to open, for example /settings?tab=account.",
    }),
  }),
  success: Schema.Struct({
    id: DevLink.fields.id,
    url: DevLink.fields.url,
    expiresAt: DevLink.fields.expiresAt,
  }),
  failure: OrchestratorMcpFailure,
  dependencies: devLinkDependencies,
})
  .annotate(Tool.Title, "Share a dev server publicly")
  .annotate(Tool.OpenWorld, true)
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutOwnerBrowser);

const StopSharingDevServerTool = Tool.make("stop_sharing_dev_server", {
  description:
    "End this conversation's public links to dev servers and close their open pages at once. Pass the `id` from share_dev_server or a `port`. Omit both to end all of them.",
  parameters: Schema.Struct({
    id: Schema.optional(DevLink.fields.id),
    port: Schema.optional(DevLink.fields.port),
  }),
  success: Schema.Struct({ stoppedPorts: Schema.Array(DevLink.fields.port) }),
  failure: OrchestratorMcpFailure,
  dependencies: devLinkDependencies,
})
  .annotate(Tool.Title, "Stop sharing a dev server")
  .annotate(Tool.OpenWorld, false)
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutOwnerBrowser);

/** Registered only where the embedding application publishes links. */
export const DevLinksToolkit = Toolkit.make(ShareDevServerTool, StopSharingDevServerTool);
