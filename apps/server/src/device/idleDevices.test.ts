import { spawnSync } from "node:child_process";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  DeviceHostId,
  DeviceId,
  LOCAL_DEVICE_HOST_ID,
  ThreadId,
  type DeviceHostSummary,
} from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerSettings from "../serverSettings.ts";
import type * as DeviceHost from "./DeviceHost.ts";
import * as DeviceService from "./DeviceService.ts";
import { idleDeviceScript, type IdleDeviceRequest } from "./idleDevices.ts";

const simulator = "SIM-1";
const emulator = "emulator-5554";

/** A device host whose simulator and emulator run as the given pids. */
const makeScriptHost = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* fs.makeTempDirectoryScoped({ prefix: "idle-devices-test-" });
  const bin = path.join(home, "bin");
  yield* fs.makeDirectory(bin);
  const stub = (name: string, body: string) =>
    fs.writeFileString(path.join(bin, name), `#!/bin/sh\n${body}\n`, { mode: 0o755 });
  yield* stub("ps", 'cat "$HOME/ps"');
  yield* stub(
    "adb",
    `if [ "$1" = devices ]; then cat "$HOME/adb"; else [ -s "$HOME/emulator" ] && cat "$HOME/emulator"; fi`,
  );
  const setSimulator = (pid: number | null) =>
    fs.writeFileString(
      path.join(home, "ps"),
      pid === null
        ? "1 /sbin/launchd\n"
        : `  ${pid} launchd_sim /CoreSimulator/Devices/${simulator}/data/var/run/launchd_bootstrap.plist\n`,
    );
  const setEmulator = (pid: number | null, listed = pid !== null) =>
    Effect.all([
      fs.writeFileString(
        path.join(home, "adb"),
        `List of devices attached\n${listed ? `${emulator}\tdevice\n` : ""}`,
      ),
      fs.writeFileString(
        path.join(home, "emulator"),
        pid === null ? "" : `/run/avd/running/pid_${pid}.ini\nOK\n`,
      ),
    ]);
  yield* setSimulator(null);
  yield* setEmulator(null);
  const run = (request: IdleDeviceRequest) => {
    const result = spawnSync(process.execPath, ["-e", idleDeviceScript, JSON.stringify(request)], {
      encoding: "utf8",
      env: { ...process.env, HOME: home, PATH: `${bin}:${process.env.PATH}` },
    });
    if (result.status !== 0) throw new Error(result.stderr);
    return result.stdout;
  };
  const sweep = (idleMs: number, open: ReadonlyArray<string> = []) =>
    JSON.parse(run({ type: "sweep", open, idleMs })) as unknown;
  return { run, sweep, setSimulator, setEmulator };
});

it.layer(NodeServices.layer)("idle device records", (it) => {
  it.effect("reports only recorded devices, once no thread has them open", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setSimulator(100);
      yield* host.setEmulator(200);
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
      // A person's device stays unrecorded when a thread opens it.
      host.run({ type: "used", platform: "ios", id: simulator });
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });

      host.run({ type: "booted", platform: "ios", id: simulator });
      host.run({ type: "booted", platform: "android", id: emulator });
      expect(host.sweep(60_000)).toEqual({ remaining: 2, expired: [] });
      expect(host.sweep(0, [simulator])).toEqual({
        remaining: 2,
        expired: [{ platform: "android", id: emulator }],
      });
    }),
  );

  it.effect("forgets a device that was turned off and on again", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setSimulator(100);
      yield* host.setEmulator(200);
      host.run({ type: "booted", platform: "ios", id: simulator });
      host.run({ type: "booted", platform: "android", id: emulator });
      yield* host.setSimulator(101);
      yield* host.setEmulator(null);
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
      yield* host.setEmulator(200);
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
    }),
  );

  it.effect("keeps a device it cannot identify right now", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setEmulator(200);
      host.run({ type: "booted", platform: "android", id: emulator });
      yield* host.setEmulator(null, true);
      expect(host.sweep(0)).toEqual({ remaining: 1, expired: [] });
    }),
  );
});

const threadId = ThreadId.make("thread-1");
const deviceId = DeviceId.make(simulator);

const makeService = Effect.gen(function* () {
  let booted = false;
  let shutdowns = 0;
  let expires = false;
  let saved: ReadonlyArray<DeviceHostId> = [];
  const requests: Array<IdleDeviceRequest> = [];
  const summary: DeviceHostSummary = {
    id: LOCAL_DEVICE_HOST_ID,
    kind: "local",
    label: "Local",
    platforms: [{ platform: "ios", available: true }],
    hubInstalled: true,
    agentDeviceInstalled: true,
  };
  const ready: DeviceHost.DeviceHostReady = {
    nodePath: "node",
    hub: { origin: "http://127.0.0.1:1" },
    helpers: { serveSimAxSettings: null, serveSimCli: null },
    run: (_command, args) =>
      Effect.sync(() => {
        const request = JSON.parse(args[2]!) as IdleDeviceRequest;
        requests.push(request);
        const expired = expires && booted ? [{ platform: "ios", id: simulator }] : [];
        return {
          code: 0,
          stderr: "",
          stdout: JSON.stringify({ remaining: booted ? 1 : 0, expired }),
        };
      }),
    devices: {
      list: Effect.sync(() => ({
        devices: [
          {
            id: deviceId,
            name: "iPhone",
            platform: "ios" as const,
            version: "iOS 27.0",
            booted,
            physical: false,
          },
        ],
        detail: undefined,
      })),
      boot: () => Effect.sync(() => ((booted = true), simulator)),
      attach: () => Effect.void,
      shutdown: () => Effect.sync(() => ((booted = false), void shutdowns++)),
      screenshot: () => Effect.die("unused"),
    },
  };
  const host: DeviceHost.DeviceHost["Service"] = {
    id: LOCAL_DEVICE_HOST_ID,
    label: "Local",
    summary: Effect.succeed(summary),
    platformAvailability: (platform) => Effect.succeed({ platform, available: true }),
    ensureReady: () => Effect.succeed(ready),
    ensureAgentReady: () => Effect.die("unused"),
    current: Effect.succeed(ready),
    stopAgent: Effect.void,
    stop: Effect.void,
  };
  const service = yield* DeviceService.makeWithHosts(
    new Map([[host.id, host]]),
    undefined,
    undefined,
    undefined,
    undefined,
    { load: Effect.succeed([]), save: (ids) => Effect.sync(() => void (saved = ids)) },
  );
  return {
    service,
    shutdownIdleDevices: service.shutdownIdleDevices,
    requests,
    saved: () => saved,
    shutdowns: () => shutdowns,
    expire: () => (expires = true),
  };
});

const open = { threadId, hostId: LOCAL_DEVICE_HOST_ID, deviceId, platform: "ios" as const };

it.layer(
  Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    ServerSettings.layerTest({ enableDeviceSupport: true }),
  ),
)("idle device shutdown", (it) => {
  it.effect("shuts down a device an agent booted after its last thread closed it", () =>
    Effect.gen(function* () {
      const test = yield* makeService;
      yield* test.service.open(open, { byAgent: true });
      expect(test.requests).toEqual([{ type: "booted", platform: "ios", id: simulator }]);
      expect(test.saved()).toEqual([LOCAL_DEVICE_HOST_ID]);

      test.expire();
      yield* test.shutdownIdleDevices;
      expect(test.requests.at(-1)).toMatchObject({ type: "sweep", open: [simulator] });
      expect(test.shutdowns()).toBe(0);

      yield* test.service.close({ threadId });
      yield* test.shutdownIdleDevices;
      expect(test.requests.at(-1)).toMatchObject({ type: "sweep", open: [] });
      expect(test.shutdowns()).toBe(1);

      yield* test.shutdownIdleDevices;
      expect(test.saved()).toEqual([]);
    }),
  );

  it.effect("does not record a device a person booted from the Device panel", () =>
    Effect.gen(function* () {
      const test = yield* makeService;
      yield* test.service.open(open);
      yield* test.service.close({ threadId });
      yield* test.shutdownIdleDevices;
      expect(test.requests).toEqual([]);
      expect(test.shutdowns()).toBe(0);
    }),
  );
});
