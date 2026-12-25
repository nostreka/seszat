import { describe, expect, it } from "@effect/vitest";

import {
  activeCodexUsageLimit,
  codexHasPaidCredits,
  codexRateLimitsToLimits,
  codexRateLimitsToUpdate,
  mergeCodexRateLimits,
  type CodexRateLimitSnapshot,
} from "./codexUsageLimits.ts";

describe("codexUsageLimits paid credits", () => {
  const resetsAt = 1_800_000_000;
  const checkedAt = "2026-12-25T21:00:00.000Z";
  const spentWeekly: CodexRateLimitSnapshot = {
    planType: "pro",
    secondary: { usedPercent: 100, resetsAt, windowDurationMins: 7 * 24 * 60 },
  };

  it("treats positive paid credit balances and unlimited credits as credit-backed", () => {
    expect(
      codexHasPaidCredits({ ...spentWeekly, credits: { hasCredits: true, unlimited: false, balance: "45892" } }),
    ).toBe(true);
    expect(
      codexHasPaidCredits({ ...spentWeekly, credits: { hasCredits: false, unlimited: true, balance: "0" } }),
    ).toBe(true);
    expect(
      codexHasPaidCredits({ ...spentWeekly, credits: { hasCredits: true, unlimited: false, balance: "0" } }),
    ).toBe(false);
    expect(
      codexHasPaidCredits({ ...spentWeekly, credits: { hasCredits: false, unlimited: false, balance: "100" } }),
    ).toBe(false);
  });

  it("marks spent plan windows as exhausted: false when paid credits remain", () => {
    const withCredits: CodexRateLimitSnapshot = {
      ...spentWeekly,
      credits: { hasCredits: true, unlimited: false, balance: "45892" },
    };
    const limits = codexRateLimitsToLimits({ snapshot: withCredits, checkedAt });
    expect(limits.windows).toEqual([
      expect.objectContaining({ id: "secondary", usedPercent: 100, exhausted: false }),
    ]);
    expect(activeCodexUsageLimit(withCredits)).toBeUndefined();

    // When credits drop to zero, the window becomes exhausted again and emits an update.
    const withoutCredits: CodexRateLimitSnapshot = {
      ...spentWeekly,
      credits: { hasCredits: false, unlimited: false, balance: "0" },
    };
    const update = codexRateLimitsToUpdate(withoutCredits, withCredits);
    expect(update?.windows).toEqual([
      expect.objectContaining({ id: "secondary", usedPercent: 100 }),
    ]);
    expect(update?.windows[0]?.exhausted).toBeUndefined();
    expect(activeCodexUsageLimit(withoutCredits)).toEqual({
      resetAt: new Date(resetsAt * 1000).toISOString(),
    });
  });

  it("preserves credits across partial rate-limit notifications", () => {
    const initial: CodexRateLimitSnapshot = {
      ...spentWeekly,
      credits: { hasCredits: true, unlimited: false, balance: "45892" },
    };
    const merged = mergeCodexRateLimits(initial, {
      secondary: { usedPercent: 100, resetsAt: resetsAt + 60, windowDurationMins: 7 * 24 * 60 },
    });
    expect(merged?.credits).toEqual(initial.credits);
    const update = codexRateLimitsToUpdate(
      { secondary: { usedPercent: 100, resetsAt: resetsAt + 60, windowDurationMins: 7 * 24 * 60 } },
      initial,
    );
    expect(update?.windows[0]?.exhausted).toBe(false);
  });
});
