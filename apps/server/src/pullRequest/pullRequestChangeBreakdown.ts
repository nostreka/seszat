import type { PullRequestChangeBreakdown } from "@seszat/contracts";
import { summarizeChangedFiles } from "@seszat/shared/changedFileKind";
import type { ProviderFileStats } from "@seszat/source-control-core/server/PullRequestProvider";

export function toChangeBreakdown(stats: ProviderFileStats): PullRequestChangeBreakdown {
  if (stats.truncated) return null;
  return summarizeChangedFiles(stats.files);
}
