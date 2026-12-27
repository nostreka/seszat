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
  yield* stub(
    "ps",
    `if [ "$1" = -o ]; then cat "$HOME/started" 2>/dev/null || LC_ALL=C date "+%a %b %e %H:%M:%S %Y"; else
  if [ -e "$HOME/ps-fails" ]; then rm "$HOME/ps-fails"; exit 1; fi; cat "$HOME/ps"; fi`,
  );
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
  // Simulators as "udid state" lines; each boot runs under this test's pid.
  yield* fs.writeFileString(path.join(home, "sims"), "LIKE Shutdown\n");
  yield* stub(
    "xcrun",
    `shift
case "$1" in
  list) node -e '
    const sims = require("fs").readFileSync(process.env.HOME + "/sims", "utf8").trim().split("\\n");
    console.log(JSON.stringify({ devices: { "iOS-27": sims.map(line => {
      const [udid, state] = line.split(" ");
      return { udid, state, deviceTypeIdentifier: "type.iPhone-18-Pro" };
    }) } }));' ;;
  create) id="NEW-$(wc -l < "$HOME/sims" | tr -d " ")"; echo "$id Shutdown" >> "$HOME/sims"; echo "$id" ;;
  boot) [ -e "$HOME/ps-fails-after-boot" ] && mv "$HOME/ps-fails-after-boot" "$HOME/ps-fails"
    sed -i.bak "s/^$2 .*/$2 Booted/" "$HOME/sims"
    echo "  ${process.pid} launchd_sim /CoreSimulator/Devices/$2/data/x.plist" >> "$HOME/ps"
    [ -e "$HOME/killed-after-boot" ] && rm "$HOME/killed-after-boot" && kill -9 $PPID
    true ;;
esac`,
  );
  const turnOff = (id: string) =>
    Effect.gen(function* () {
      for (const [name, from, to] of [
        ["sims", `${id} Booted`, `${id} Shutdown`],
        ["ps", `/Devices/${id}/`, "/Devices/off/"],
      ] as const) {
        const file = path.join(home, name);
        yield* fs.writeFileString(file, (yield* fs.readFileString(file)).replaceAll(from, to));
      }
    });
  const take = (thread: string, open: ReadonlyArray<string> = []) =>
    JSON.parse(run({ type: "separate", like: "LIKE", threadId: thread, open })) as {
      readonly id: string;
      readonly boot: string;
    };
  const separate = (thread: string, open?: ReadonlyArray<string>) => take(thread, open).id;
  const put = (name: string, text = "") => fs.writeFileString(path.join(home, name), text);
  const run = (request: IdleDeviceRequest) => {
    const result = spawnSync(process.execPath, ["-e", idleDeviceScript, JSON.stringify(request)], {
      encoding: "utf8",
      env: { ...process.env, HOME: home, PATH: `${bin}:${process.env.PATH}` },
    });
    if (result.status !== 0) throw new Error(result.stderr);
    return result.stdout;
  };
  const sweep = (idleMs: number, open: ReadonlyArray<string> = [], maxStepMs = 60_000) =>
    JSON.parse(run({ type: "sweep", open, idleMs, maxStepMs })) as {
      readonly remaining: number;
      readonly expired: ReadonlyArray<{ platform: string; id: string; boot: string }>;
    };
  /** Rewrites a record, as if time had passed or another process had its pid. */
  const editRecord = (name: string, change: Record<string, unknown>) =>
    Effect.gen(function* () {
      const file = path.join(home, ".seszat", "device", "booted", `${name}.json`);
      const record = JSON.parse(yield* fs.readFileString(file)) as Record<string, unknown>;
      yield* fs.writeFileString(file, JSON.stringify({ ...record, ...change }));
    });
  return { run, sweep, setSimulator, setEmulator, editRecord, separate, take, put, turnOff };
});

it.layer(NodeServices.layer)("idle device records", (it) => {
  it.effect("reports only recorded devices, once no thread has them open", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setSimulator(process.pid);
      yield* host.setEmulator(process.pid);
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
      // A person's device stays unrecorded when a thread opens it.
      host.run({ type: "used", platform: "ios", id: simulator, threadId });
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });

      host.run({ type: "booted", platform: "ios", id: simulator });
      host.run({ type: "booted", platform: "android", id: emulator });
      expect(host.sweep(60_000)).toEqual({ remaining: 2, expired: [] });
      expect(host.sweep(0, [simulator])).toEqual({
        remaining: 2,
        expired: [{ platform: "android", id: emulator, boot: expect.any(String) }],
      });
    }),
  );

  it.effect("forgets a device that was turned off and on again", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setSimulator(process.pid);
      yield* host.setEmulator(process.pid);
      host.run({ type: "booted", platform: "ios", id: simulator });
      host.run({ type: "booted", platform: "android", id: emulator });
      yield* host.setSimulator(process.ppid);
      yield* host.setEmulator(null);
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
      yield* host.setEmulator(process.pid);
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
    }),
  );

  it.effect("forgets a boot whose pid now belongs to another process", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setSimulator(process.pid);
      host.run({ type: "booted", platform: "ios", id: simulator });
      yield* host.editRecord(`ios-${simulator}`, { boot: `${process.pid}:earlier` });
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
    }),
  );

  it.effect("does not count the time a host slept", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setSimulator(process.pid);
      host.run({ type: "booted", platform: "ios", id: simulator });
      yield* host.editRecord(`ios-${simulator}`, { checkedAt: Date.now() - 10 * 3_600_000 });
      expect(host.sweep(7_200_000, [], 900_000)).toEqual({ remaining: 1, expired: [] });
      yield* host.editRecord(`ios-${simulator}`, { idleMs: 7_200_000 });
      expect(host.sweep(7_200_000).expired).toHaveLength(1);
    }),
  );

  it.effect("confirms an expired device only until another server opens it", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setSimulator(process.pid);
      host.run({ type: "booted", platform: "ios", id: simulator });
      const { boot } = host.sweep(0).expired[0]!;
      const confirm = { type: "confirm", platform: "ios", id: simulator, boot, idleMs: 0 } as const;
      host.run(confirm);
      expect(() => host.run({ ...confirm, boot: "1:other" })).toThrow("in use again");
      host.run({ type: "used", platform: "ios", id: simulator, threadId });
      expect(() => host.run(confirm)).toThrow("in use again");
      expect(host.sweep(1)).toEqual({ remaining: 1, expired: [] });
      // The other server's own sweep counted the use, which must not hide it.
      expect(() => host.run({ ...confirm, idleMs: 1 })).toThrow("in use again");
    }),
  );

  it.effect("reuses simulators Seszat created and never a person's", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      expect(host.separate("a")).toBe("NEW-1");
      expect(host.separate("b")).toBe("NEW-2");
      // After a server restart no session is open, and a thread gets its own back.
      expect(host.separate("a")).toBe("NEW-1");
      expect(host.separate("a", ["NEW-1"])).toBe("NEW-3");
      expect(
        host
          .sweep(0, ["NEW-2"])
          .expired.map(({ id }) => id)
          .sort(),
      ).toEqual(["NEW-1", "NEW-3"]);
      yield* host.turnOff("NEW-2");
      expect(host.separate("c")).toBe("NEW-2");
    }),
  );

  it.effect("releases a separate simulator only in its own boot and with no other thread", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      const { id, boot } = host.take("a");
      const release = { type: "release", id, boot } as const;
      host.run({ type: "used", platform: "ios", id, threadId: "a" });
      host.run(release);
      yield* host.put("ps-fails");
      host.run(release);
      // A person turned it off and on again.
      expect(() => host.run({ ...release, boot: "1:earlier" })).toThrow("restarted or opened");
      // A thread of another server opened it, which only the host knows.
      host.run({ type: "used", platform: "ios", id, threadId: "b" });
      expect(() => host.run(release)).toThrow("restarted or opened");
      yield* host.turnOff(id);
      host.run({ ...release, boot: host.take("c").boot });
    }),
  );

  it.effect("waits for a booted simulator to show among the processes", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.put("ps-fails-after-boot");
      expect(host.take("a")).toEqual({ id: "NEW-1", boot: expect.any(String) });
    }),
  );

  it.effect("finds the owner of a boot that was cut short", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.put("killed-after-boot");
      expect(() => host.take("a")).toThrow();
      expect(host.sweep(0).expired.map(({ id }) => id)).toEqual(["NEW-1"]);

      yield* host.put("killed-after-boot");
      expect(() => host.take("b")).toThrow();
      expect(host.separate("b")).toBe("NEW-2");
    }),
  );

  it.effect("does not take a person's later boot for one that was cut short", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.put("killed-after-boot");
      expect(() => host.take("a")).toThrow();
      yield* host.put("started", "Fri Jan  1 00:00:00 2100");
      expect(host.sweep(0)).toEqual({ remaining: 0, expired: [] });
    }),
  );

  it.effect("keeps a device it cannot identify right now", () =>
    Effect.gen(function* () {
      const host = yield* makeScriptHost;
      yield* host.setEmulator(process.pid);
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
  let confirms = true;
  let attaches = true;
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
        const expired = expires && booted ? [{ platform: "ios", id: simulator, boot: "1" }] : [];
        if (request.type === "separate") {
          booted = true;
          return { code: 0, stderr: "", stdout: JSON.stringify({ id: simulator, boot: "1" }) };
        }
        return {
          code: (request.type === "confirm" || request.type === "release") && !confirms ? 1 : 0,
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
      boot: (_device, _context, onStarted) =>
        Effect.sync(() => void (booted = true)).pipe(
          Effect.andThen(onStarted?.(simulator) ?? Effect.void),
          Effect.as(simulator),
        ),
      attach: () => (attaches ? Effect.void : Effect.die("no stream")),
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
    failAttach: () => (attaches = false),
    setConfirms: (value: boolean) => (confirms = value),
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
      test.setConfirms(false);
      yield* test.shutdownIdleDevices;
      expect(test.shutdowns()).toBe(0);
      test.setConfirms(true);
      yield* test.shutdownIdleDevices;
      expect(test.shutdowns()).toBe(1);

      yield* test.shutdownIdleDevices;
      expect(test.saved()).toEqual([]);
    }),
  );

  it.effect("turns a separate simulator off when its last thread closes it", () =>
    Effect.gen(function* () {
      const test = yield* makeService;
      const other = ThreadId.make("thread-2");
      yield* test.service.open(open, { byAgent: true, separate: true });
      expect(test.saved()).toEqual([LOCAL_DEVICE_HOST_ID]);
      yield* test.service.open({ ...open, threadId: other });
      yield* test.service.close({ threadId });
      expect(test.shutdowns()).toBe(0);
      yield* test.service.close({ threadId: other });
      expect(test.shutdowns()).toBe(1);
    }),
  );

  it.effect("leaves a separate simulator on when the host does not release it", () =>
    Effect.gen(function* () {
      const test = yield* makeService;
      yield* test.service.open(open, { byAgent: true, separate: true });
      test.setConfirms(false);
      yield* test.service.close({ threadId });
      expect(test.requests.at(-1)).toEqual({ type: "release", id: simulator, boot: "1" });
      expect(test.shutdowns()).toBe(0);
    }),
  );

  it.effect("turns a separate simulator off when opening it fails", () =>
    Effect.gen(function* () {
      const test = yield* makeService;
      test.failAttach();
      yield* test.service.open(open, { byAgent: true, separate: true }).pipe(Effect.exit);
      expect(test.shutdowns()).toBe(1);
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
