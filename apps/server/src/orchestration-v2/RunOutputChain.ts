import type { OrchestrationV2Run } from "@seszat/contracts";

export const continuationSource = (run: OrchestrationV2Run | undefined) =>
  run?.pageContinuationOfRunId ?? run?.restartContinuationOfRunId;

/**
 * One request for a report can branch when a turn asks for several pages.
 * Only turns carrying the schema share that obligation. A written reply, for
 * example, still continues a page request but starts without the schema.
 */
export function runOutputChain(runs: readonly OrchestrationV2Run[], run: OrchestrationV2Run) {
  const byId = new Map(runs.map((candidate) => [candidate.id, candidate]));
  let root = run;
  for (;;) {
    const source = continuationSource(root);
    const parent = source && byId.get(source);
    if (!parent || !parent.outputSchema || parent.ordinal >= root.ordinal) break;
    root = parent;
  }
  // Projection reads are in ordinal order, including after a queue reorder.
  const ids = new Set([root.id]);
  const chain = [root];
  for (const candidate of runs) {
    if (!candidate.outputSchema || candidate.ordinal <= root.ordinal) continue;
    const source = continuationSource(candidate);
    if (source !== undefined && ids.has(source)) {
      ids.add(candidate.id);
      chain.push(candidate);
    }
  }
  return { root, runs: chain, report: chain.find((candidate) => candidate.output !== undefined) };
}

export function outstandingOutputSchema(
  runs: readonly OrchestrationV2Run[],
  run: OrchestrationV2Run | undefined,
  boundary: number,
) {
  if (!run?.outputSchema) return undefined;
  const { root, report } = runOutputChain(runs, run);
  return report === undefined && root.ordinal >= boundary ? run.outputSchema : undefined;
}
