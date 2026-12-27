import { DeviceId } from "@seszat/contracts";
import * as Schema from "effect/Schema";

/** How long a device an agent booted stays on after the last thread had it open. */
export const IDLE_DEVICE_MS = 2 * 60 * 60_000;
export const IDLE_DEVICE_CHECK_MS = 10 * 60_000;

export type IdleDeviceRequest =
  /** An agent's `device_open` booted the device. */
  | { readonly type: "booted"; readonly platform: string; readonly id: string }
  /** A thread opened a device that was already on. */
  | { readonly type: "used"; readonly platform: string; readonly id: string }
  /**
   * Boots a simulator Seszat created that nobody uses, or a new one of the same model as `like`.
   * One left on belongs to the thread that took it, which gets it back after a server restart.
   */
  | {
      readonly type: "separate";
      readonly like: string;
      readonly threadId: string;
      readonly open: ReadonlyArray<string>;
    }
  /**
   * Adds the time since the last sweep to each device's idle time, at most `maxStepMs`. A host that
   * slept would otherwise wake with every device expired, before other servers report theirs open.
   */
  | {
      readonly type: "sweep";
      readonly open: ReadonlyArray<string>;
      readonly idleMs: number;
      readonly maxStepMs: number;
    }
  /** Fails unless the device is still in that boot and nobody opened it since the sweep. */
  | {
      readonly type: "confirm";
      readonly platform: string;
      readonly id: string;
      readonly boot: string;
      readonly idleMs: number;
    };

export const IdleDeviceSweep = Schema.fromJsonString(
  Schema.Struct({
    /** Devices agents booted that are still on. */
    remaining: Schema.Int,
    expired: Schema.Array(
      Schema.Struct({
        platform: Schema.Literals(["ios", "android"]),
        id: DeviceId,
        boot: Schema.String,
      }),
    ),
  }),
);

export const SeparateDevice = Schema.fromJsonString(Schema.Struct({ id: DeviceId }));

/**
 * Runs on the device host, where the records live, so every Seszat server using that host sees
 * when a device was last open. A record names the process of one boot: a device that a person
 * turned off and on again no longer matches, and is left alone.
 */
export const idleDeviceScript = String.raw`
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const request = JSON.parse(process.argv[1]);
const root = path.join(os.homedir(), '.seszat', 'device', 'booted');
const run = (command, args, timeout = 10000) => {
  const result = spawnSync(command, args, { encoding: 'utf8', timeout, maxBuffer: 16 * 1024 * 1024 });
  return result.status === 0 ? result.stdout : undefined;
};
// The process of the running device, null once it is off, undefined when that cannot be told.
const pidOf = ({ platform, id }) => {
  if (platform === 'ios') {
    const lines = run('ps', ['-axo', 'pid=,command='])?.split('\n');
    if (!lines) return undefined;
    const found = lines.find(value => value.includes('launchd_sim ') && value.includes('/Devices/' + id + '/'));
    return found ? found.trim().split(/\s+/)[0] : null;
  }
  const pid = /pid_(\d+)\.ini/.exec(run('adb', ['-s', id, 'emu', 'avd', 'discoverypath']) ?? '')?.[1];
  if (pid) return pid;
  const listed = run('adb', ['devices']);
  return listed === undefined || listed.split(/\s+/).includes(id) ? undefined : null;
};
// A pid can be used again, so a boot is the pid and its start time.
const bootOf = device => {
  const pid = pidOf(device);
  if (!pid) return pid;
  try {
    // ps derives the start time from a clock that drifts on Linux; these two never change.
    const started = process.platform === 'linux'
      ? fs.readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim() + ':' + fs.readFileSync('/proc/' + pid + '/stat', 'utf8').split(') ').pop().split(' ')[19]
      : run('ps', ['-o', 'lstart=', '-p', pid])?.trim();
    return started ? pid + ':' + started : undefined;
  } catch { return undefined; }
};
const fileOf = ({ platform, id }) => path.join(root, platform + '-' + encodeURIComponent(id) + '.json');
const read = file => { try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch { return null; } };
const write = (file, value) => {
  const staged = file + '.' + process.pid;
  fs.writeFileSync(staged, JSON.stringify(value), { mode: 0o600 });
  fs.renameSync(staged, file);
};
// Kept apart from the record, so another server's sweep cannot overwrite it.
const usedFile = file => file.replace(/json$/, 'used');
const usedSince = (file, time) => (read(usedFile(file)) ?? 0) >= time;
const recordBoot = ({ platform, id }) => {
  const boot = bootOf({ platform, id });
  if (!boot) throw Error('Could not identify the booted device ' + id);
  fs.mkdirSync(root, { recursive: true, mode: 0o700 });
  write(fileOf({ platform, id }), { platform, id, boot, idleMs: 0, checkedAt: Date.now() });
};
const alive = pid => { try { process.kill(pid, 0); return true; } catch (error) { return error.code === 'EPERM'; } };
// Two threads must not take the same free simulator.
const lockWhile = (file, work) => {
  const deadline = Date.now() + 90000;
  for (;;) {
    try { fs.writeFileSync(file, String(process.pid), { flag: 'wx', mode: 0o600 }); break; }
    catch (error) {
      if (error.code !== 'EEXIST') throw error;
      let holder = 0;
      try { holder = Number(fs.readFileSync(file, 'utf8')); } catch {}
      if (holder > 0 && !alive(holder)) fs.rmSync(file, { force: true });
      else if (Date.now() > deadline) throw Error('Another simulator is still being prepared. Lock: ' + file);
      else Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 200);
    }
  }
  try { return work(); } finally { fs.rmSync(file, { force: true }); }
};
const simctl = (args, timeout) => {
  const output = run('xcrun', ['simctl', ...args], timeout);
  if (output === undefined) throw Error('simctl ' + args[0] + ' failed');
  return output.trim();
};
const takeSeparate = () => {
  const created = path.join(path.dirname(root), 'created');
  fs.mkdirSync(created, { recursive: true, mode: 0o700 });
  return lockWhile(path.join(created, 'lock'), () => {
    const simulators = Object.entries(JSON.parse(simctl(['list', 'devices', '--json'], 30000)).devices)
      .flatMap(([runtime, devices]) => devices.map(device => ({ ...device, runtime })));
    const like = simulators.find(({ udid }) => udid === request.like);
    if (!like) throw Error('No simulator ' + request.like);
    const recordOf = id => path.join(created, id + '.json');
    const ours = simulators.filter(({ udid }) => fs.existsSync(recordOf(udid)));
    const free = ours.filter(({ udid, runtime, deviceTypeIdentifier }) =>
      runtime === like.runtime && deviceTypeIdentifier === like.deviceTypeIdentifier && !request.open.includes(udid));
    const mine = free.find(({ udid, state }) => {
      if (state !== 'Booted' || read(recordOf(udid))?.threadId !== request.threadId) return false;
      const device = { platform: 'ios', id: udid };
      const boot = read(fileOf(device))?.boot;
      return boot !== undefined && boot === bootOf(device);
    });
    if (mine) return mine.udid;
    let id = free.find(({ state }) => state === 'Shutdown')?.udid;
    if (!id) {
      const model = like.deviceTypeIdentifier.split('.').pop().replaceAll('-', ' ');
      id = simctl(['create', 'Seszat ' + model + ' ' + (ours.length + 1), like.deviceTypeIdentifier, like.runtime], 60000);
    }
    write(recordOf(id), { id, threadId: request.threadId });
    simctl(['boot', id], 60000);
    recordBoot({ platform: 'ios', id });
    return id;
  });
};
if (request.type === 'booted') {
  recordBoot(request);
} else if (request.type === 'separate') {
  const id = takeSeparate();
  run('xcrun', ['simctl', 'bootstatus', id], 120000);
  console.log(JSON.stringify({ id }));
} else if (request.type === 'used') {
  const file = fileOf(request);
  if (fs.existsSync(file)) write(usedFile(file), Date.now());
} else if (request.type === 'confirm') {
  const file = fileOf(request);
  const record = read(file);
  // A later sweep that counted a use has reset the idle time.
  if (record?.boot !== request.boot || record.idleMs < request.idleMs || bootOf(request) !== request.boot || usedSince(file, record.checkedAt))
    throw Error('Device ' + request.id + ' is in use again');
} else {
  const expired = [];
  let remaining = 0;
  const names = fs.existsSync(root) ? fs.readdirSync(root).filter(name => name.endsWith('.json')) : [];
  for (const name of names) {
    const file = path.join(root, name);
    const record = read(file);
    if (!record) continue;
    const boot = bootOf(record);
    if (boot === null || (boot !== undefined && boot !== record.boot)) {
      fs.rmSync(file, { force: true });
      fs.rmSync(usedFile(file), { force: true });
      continue;
    }
    remaining += 1;
    const now = Date.now();
    if (request.open.includes(record.id)) write(usedFile(file), now);
    const step = Math.min(Math.max(now - record.checkedAt, 0), request.maxStepMs);
    const idleMs = usedSince(file, record.checkedAt) ? 0 : record.idleMs + step;
    // Later than any use counted above, so confirm sees only newer ones.
    write(file, { ...record, idleMs, checkedAt: now + 1 });
    if (boot !== undefined && idleMs >= request.idleMs && !request.open.includes(record.id))
      expired.push({ platform: record.platform, id: record.id, boot });
  }
  console.log(JSON.stringify({ remaining, expired }));
}
`;
