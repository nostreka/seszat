import type { ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";

export const threadWorkspaceRoot = Effect.fn("threadWorkspaceRoot")(
  function* (threadId: ThreadId) {
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const shell = yield* threads.getThreadShell(threadId);
    return shell?.workspaceRoot ?? undefined;
  },
  Effect.orElseSucceed(() => undefined),
);
