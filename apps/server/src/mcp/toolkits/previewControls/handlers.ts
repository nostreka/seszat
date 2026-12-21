import * as Effect from "effect/Effect";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as Preview from "../../../preview/Manager.ts";
import {
  resolveSharedPreviewThreadId,
  sharedServerBrowserAgentId,
} from "../../../preview/SharedThreadScope.ts";
import { requireThreadMcpCapability } from "../../McpInvocationContext.ts";
import { authorizeOwnerBrowser } from "../../BrowserTabs.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { unavailable } from "../../threadAccess.ts";
import { PreviewControlsToolkit } from "./tools.ts";
import * as PreviewAutomationBroker from "../../PreviewAutomationBroker.ts";

const access = Effect.gen(function* () {
  const scope = yield* requireThreadMcpCapability("preview");
  const threads = yield* ThreadManagementService.ThreadManagementService;
  if (!(yield* authorizeOwnerBrowser(threads.getThreadShell)(scope))) return yield* unavailable();
  const sharedThreadId = yield* resolveSharedPreviewThreadId(
    scope.thread.threadId,
    threads.getThreadShell,
    { requireUnarchived: true },
  );
  return { scope, sharedThreadId, manager: yield* Preview.PreviewManager };
});
export const layer = McpToolAccess.toLayer(PreviewControlsToolkit, {
  t3_preview_list: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, sharedThreadId, manager } = yield* access;
      const result = yield* manager.list({ threadId: sharedThreadId });
      const callerOwner = sharedServerBrowserAgentId(scope.environmentId, scope.thread.threadId);
      const isRoot = sharedThreadId === scope.thread.threadId;
      // Subagents only see tabs they own; root sees the full conversation tab list.
      // Browser descriptors belong to the owner client. preview_status authenticates live runs.
      const visible = result.sessions.filter(
        (session) => !session.remoteBrowser && (isRoot || session.automationOwner === callerOwner),
      );
      const start = input.cursor ?? 0;
      const end = start + (input.limit ?? 20);
      return {
        ...result,
        sessions: visible.slice(start, end),
        nextCursor: end < visible.length ? end : null,
      };
    }),
  ),
  t3_preview_close: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, sharedThreadId, manager } = yield* access;
      const { sessions } = yield* manager.list({ threadId: sharedThreadId });
      const match = sessions.find((session) => session.tabId === input.tabId);
      if (match?.runtime === "server") {
        const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
        yield* broker.invoke({
          scope,
          sharedThreadId,
          operation: "close",
          input: {},
          tabId: input.tabId,
        });
        return {};
      }
      // Subagents never close non-server tabs belonging to their parent thread.
      if (sharedThreadId !== scope.thread.threadId) {
        return yield* unavailable();
      }
      yield* manager
        .close({ threadId: scope.thread.threadId, tabId: input.tabId, source: "agent" })
        .pipe(Effect.mapError(unavailable));
      return {};
    }),
  ),
});
