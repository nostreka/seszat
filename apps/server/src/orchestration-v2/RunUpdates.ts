import type { OrchestrationV2Run } from "@seszat/contracts";

type RunLifecycleChanges = Partial<
  Omit<OrchestrationV2Run, "id" | "threadId" | "delegatedCompletion">
> & {
  readonly id?: never;
  readonly threadId?: never;
  readonly delegatedCompletion?: never;
};

/**
 * Lifecycle writers do not own completion delivery. Omitting its snapshot lets
 * both live and replay projections retain the latest cohort when this update lands.
 */
export function updateRunLifecycle(
  run: OrchestrationV2Run,
  changes: RunLifecycleChanges = {},
): OrchestrationV2Run {
  const { delegatedCompletion: _queue, ...lifecycle } = run;
  return { ...lifecycle, ...changes };
}
