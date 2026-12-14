import type { ProjectId } from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Layer from "effect/Layer";

import * as KeyedLock from "@seszat/shared/KeyedLock";

/** Shared by project deletion and thread launch so a project cannot disappear mid-launch. */
export class ProjectCommandExecutor extends Context.Service<
  ProjectCommandExecutor,
  KeyedLock.KeyedLock<ProjectId>
>()("@seszat/server/orchestration-v2/ProjectCommandExecutor") {}

export const layer = Layer.effect(ProjectCommandExecutor, KeyedLock.make<ProjectId>());
