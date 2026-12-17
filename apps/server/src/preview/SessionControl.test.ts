import { expect, it } from "@effect/vitest";

import { BrowserControlInterrupted, SessionControl } from "./SessionControl.ts";

const expectControlReason = async (work: Promise<unknown>, reason: string) => {
  try {
    await work;
    expect.unreachable(`expected BrowserControlInterrupted(${reason})`);
  } catch (error) {
    expect(error).toBeInstanceOf(BrowserControlInterrupted);
    expect((error as BrowserControlInterrupted).reason).toBe(reason);
  }
};

// Catches normal human disconnect on an agent-owned tab immediately handing control back to the agent before explicit releaseControl.
it("preserves suspended human hold across disconnect on agent tabs until explicit release while allowing reads", async () => {
  const control = new SessionControl("agent-root", () => {}, "agent-root");

  await control.take("viewer-1", false);
  expect(control.controller).toBe("viewer-1");
  expect(control.isPrivate).toBe(false);
  expect(control.isHumanHeld).toBe(false);

  // Switching tabs / tearing down viewer triggers disconnect without releaseControl.
  await control.disconnect("viewer-1");
  expect(control.controller).toBeNull();
  expect(control.isPrivate).toBe(false);
  expect(control.isHumanHeld).toBe(true);
  expect(control.agentCanActNow("agent-root")).toBe(false);

  // Regular observation remains allowed during normal suspended human hold.
  expect(await control.observeAsAgent("agent-root", async () => "snapshot-ok")).toBe("snapshot-ok");
  // Mutating agent actions and agentPrivate stay blocked until explicit release.
  await expectControlReason(
    control.agent("agent-root", async () => "mutated"),
    "humanControl",
  );
  await expectControlReason(
    control.agentPrivate("agent-root", async () => "mutated"),
    "humanControl",
  );

  // Another viewer can reclaim control via takeControl and explicitly release it back to the agent.
  await control.take("viewer-2", false);
  expect(control.controller).toBe("viewer-2");
  expect(control.isPrivate).toBe(false);
  await control.release("viewer-2");
  expect(control.controller).toBeNull();
  expect(control.isHumanHeld).toBe(false);
  expect(control.agentCanActNow("agent-root")).toBe(true);
  expect(await control.agent("agent-root", async () => "resumed")).toBe("resumed");
});

// Catches suspended human hold leaking into non-agent-owned tabs or tangling with private login lock.
it("keeps suspended human hold isolated from non-agent tabs and private login lock", async () => {
  const userTab = new SessionControl(null, () => {}, "agent-root");
  await userTab.take("viewer-1", false);
  await userTab.disconnect("viewer-1");
  expect(userTab.controller).toBeNull();
  expect(userTab.isHumanHeld).toBe(false);
  expect(userTab.isPrivate).toBe(false);
  expect(userTab.agentCanActNow("agent-root")).toBe(true);

  const privateTab = new SessionControl("agent-root", () => {}, "agent-root");
  await privateTab.take("viewer-1", true);
  await expectControlReason(
    privateTab.observeAsAgent("agent-root", async () => "leaked"),
    "humanControl",
  );
  await privateTab.disconnect("viewer-1");
  expect(privateTab.controller).toBeNull();
  expect(privateTab.isPrivate).toBe(true);
  expect(privateTab.isHumanHeld).toBe(false);
  // Private lock continues blocking even reads across disconnect.
  await expectControlReason(
    privateTab.observeAsAgent("agent-root", async () => "leaked"),
    "humanControl",
  );
  await expectControlReason(
    privateTab.agent("agent-root", async () => "mutated"),
    "humanControl",
  );
  // Reclaiming and explicitly releasing clears private lock cleanly.
  await privateTab.take("viewer-2", false);
  expect(privateTab.isPrivate).toBe(true);
  await privateTab.release("viewer-2");
  expect(privateTab.isPrivate).toBe(false);
  expect(privateTab.isHumanHeld).toBe(false);
  expect(await privateTab.observeAsAgent("agent-root", async () => "public")).toBe("public");

  // Upgrading a suspended human hold to private login clears humanHold and hands off cleanly to privateControl.
  const upgraded = new SessionControl("agent-root", () => {}, "agent-root");
  await upgraded.take("viewer-1", false);
  await upgraded.disconnect("viewer-1");
  expect(upgraded.isHumanHeld).toBe(true);
  await upgraded.take("viewer-2", true);
  expect(upgraded.isPrivate).toBe(true);
  expect(upgraded.isHumanHeld).toBe(false);
  await upgraded.release("viewer-2");
  expect(upgraded.isPrivate).toBe(false);
  expect(upgraded.isHumanHeld).toBe(false);
  expect(upgraded.agentCanActNow("agent-root")).toBe(true);
});

// Catches unentitled siblings reading or mutating parent/sibling/unclaimed tabs while allowing root to access child tabs.
it("blocks sibling reads and writes while allowing root access to subagent tabs", async () => {
  const childTab = new SessionControl("agent-child-1", () => {}, "agent-root");

  expect(await childTab.observeAsAgent("agent-child-1", async () => "self-read")).toBe("self-read");
  expect(await childTab.observeAsAgent("agent-root", async () => "root-read")).toBe("root-read");
  expect(await childTab.agent("agent-root", async () => "root-act")).toBe("root-act");

  await expectControlReason(
    childTab.observeAsAgent("agent-child-2", async () => "sibling-read"),
    "agentMismatch",
  );
  await expectControlReason(
    childTab.agent("agent-child-2", async () => "sibling-act"),
    "agentMismatch",
  );

  const rootUnclaimed = new SessionControl(null, () => {}, "agent-root");
  expect(await rootUnclaimed.observeAsAgent("agent-root", async () => "ok")).toBe("ok");
  await expectControlReason(
    rootUnclaimed.observeAsAgent("agent-child-1", async () => "child-read"),
    "agentMismatch",
  );
  await expectControlReason(
    rootUnclaimed.agent("agent-child-1", async () => "child-act"),
    "agentMismatch",
  );
});
