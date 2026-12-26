import { DeviceHostId, DeviceId, type DeviceSummary } from "@seszat/contracts";
import {
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH,
} from "@seszat/provider-core/server/orchestrationInstructions";
import { describe, expect, it } from "@effect/vitest";

import { agentDeviceQuickStart } from "./handlers.ts";

const sampleDevice: DeviceSummary = {
  hostId: DeviceHostId.make("local"),
  id: DeviceId.make("SIM-123"),
  name: "iPhone 16",
  platform: "ios",
  booted: true,
  version: "iOS 18.2",
  physical: false,
};

describe("device install vs reinstall guidance", () => {
  it("explains state-preserving install vs destructive reinstall in agentDeviceQuickStart", () => {
    const quickStart = agentDeviceQuickStart(
      sampleDevice,
      [],
      "/tmp/agent-device",
      undefined,
      "darwin",
    );

    expect(quickStart).toContain("/tmp/agent-device install <app> <path-to-.app-or-.apk>");
    expect(quickStart).toContain("keeping local app data");
    expect(quickStart).toContain("`reinstall` uninstalls first and wipes local app data");
  });

  it("explains state-preserving install vs destructive reinstall in orchestration instructions", () => {
    for (const instructions of [
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
      T3_CODE_DEVICE_TOOL_INSTRUCTIONS_WITH_TOOL_SEARCH,
    ]) {
      expect(instructions).toContain("`install <app> <path>`");
      expect(instructions).toContain("keeping its local data");
      expect(instructions).toContain("`reinstall` uninstalls first and wipes local app data");
    }
  });
});
