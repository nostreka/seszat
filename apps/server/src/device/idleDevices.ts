import { DeviceId } from "@seszat/contracts";
import * as Schema from "effect/Schema";

/** How long a device an agent booted stays on after the last thread had it open. */
export const IDLE_DEVICE_MS = 2 * 60 * 60_000;
export const IDLE_DEVICE_CHECK_MS = 10 * 60_000;

export type IdleDeviceRequest =
  /** An agent's `device_open` booted the device. */
  | { readonly type: "booted"; readonly platform: string; readonly id: string }
  /** A thread opened a device that was already on. */
  | {
      readonly type: "used";
      readonly platform: string;
      readonly id: string;
      readonly threadId: string;
    }
  /**
   * Fails unless the simulator is still in the boot `separate` returned and only the thread that
   * took it has opened it, on any server. Otherwise the idle check decides.
   */
  | { readonly type: "release"; readonly id: string; readonly boot: string }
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

export const SeparateDevice = Schema.fromJsonString(
  Schema.Struct({ id: DeviceId, boot: Schema.String }),
);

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
// Another thread, possibly of another server, opened a simulator that one thread took as its own.
const sharedFile = file => file.replace(/json$/, 'shared');
const created = path.join(path.dirname(root), 'created');
const createdFile = id => path.join(created, id + '.json');
const wait = ms => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
const forget = file => { for (const name of [file, usedFile(file), sharedFile(file)]) fs.rmSync(name, { force: true }); };
// A record written before its boot has no boot yet. A process that started right after it is that
// boot; one that started later is somebody else's. Returns null once the record no longer holds.
const settle = (file, record) => {
  if (record.boot) return record;
  const boot = bootOf(record);
  if (boot === undefined) return record;
  if (boot === null) {
    if (Date.now() - record.bootingAt < 120000) return record;
    forget(file);
    return null;
  }
  const started = spawnSync('ps', ['-o', 'lstart=', '-p', boot.split(':')[0]], { encoding: 'utf8', timeout: 10000, env: { ...process.env, LC_ALL: 'C' } });
  const startedAt = Date.parse(started.stdout?.trim() ?? '');
  if (started.status !== 0 || Number.isNaN(startedAt)) return record;
  if (startedAt < record.bootingAt - 1000 || startedAt > record.bootingAt + 90000) {
    forget(file);
    return null;
  }
  const settled = { ...record, boot, checkedAt: Date.now() };
  write(file, settled);
  return settled;
};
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
  const deadline = Date.now() + 180000;
  for (;;) {
    try { fs.writeFileSync(file, String(process.pid), { flag: 'wx', mode: 0o600 }); break; }
    catch (error) {
      if (error.code !== 'EEXIST') throw error;
      let holder = 0;
      try { holder = Number(fs.readFileSync(file, 'utf8')); } catch {}
      const age = Date.now() - (fs.statSync(file, { throwIfNoEntry: false })?.mtimeMs ?? Date.now());
      if ((holder > 0 && !alive(holder)) || age > 300000 || (!holder && age > 10000)) fs.rmSync(file, { force: true });
      else if (Date.now() > deadline) throw Error('Another simulator is still being prepared. Lock: ' + file);
      else wait(200);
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
  fs.mkdirSync(created, { recursive: true, mode: 0o700 });
  return lockWhile(path.join(created, 'lock'), () => {
    const simulators = Object.entries(JSON.parse(simctl(['list', 'devices', '--json'], 30000)).devices)
      .flatMap(([runtime, devices]) => devices.map(device => ({ ...device, runtime })));
    const like = simulators.find(({ udid }) => udid === request.like);
    if (!like) throw Error('No simulator ' + request.like);
    const ours = simulators.filter(({ udid }) => fs.existsSync(createdFile(udid)));
    const free = ours.filter(({ udid, runtime, deviceTypeIdentifier }) =>
      runtime === like.runtime && deviceTypeIdentifier === like.deviceTypeIdentifier && !request.open.includes(udid));
    const mine = free.find(({ udid, state }) => {
      if (state === 'Shutdown' || read(createdFile(udid))?.threadId !== request.threadId) return false;
      const file = fileOf({ platform: 'ios', id: udid });
      const record = read(file);
      const boot = record && settle(file, record)?.boot;
      return boot && boot === bootOf(record);
    });
    if (mine) return { id: mine.udid, boot: read(fileOf({ platform: 'ios', id: mine.udid })).boot };
    let id = free.find(({ state }) => state === 'Shutdown')?.udid;
    if (!id) {
      const model = like.deviceTypeIdentifier.split('.').pop().replaceAll('-', ' ');
      id = simctl(['create', 'Seszat ' + model + ' ' + (ours.length + 1), like.deviceTypeIdentifier, like.runtime], 60000);
    }
    write(createdFile(id), { id, threadId: request.threadId });
    // Written first, so a boot that is cut short still has its owner. See settle.
    const file = fileOf({ platform: 'ios', id });
    fs.mkdirSync(root, { recursive: true, mode: 0o700 });
    forget(file);
    const now = Date.now();
    write(file, { platform: 'ios', id, boot: null, bootingAt: now, idleMs: 0, checkedAt: now });
    simctl(['boot', id], 60000);
    for (let attempt = 0; attempt < 20; attempt++) {
      const boot = settle(file, read(file))?.boot;
      if (boot) return { id, boot };
      wait(500);
    }
    throw Error('Could not identify the booted simulator ' + id);
  });
};
if (request.type === 'booted') {
  recordBoot(request);
} else if (request.type === 'separate') {
  const taken = takeSeparate();
  run('xcrun', ['simctl', 'bootstatus', taken.id], 120000);
  console.log(JSON.stringify(taken));
} else if (request.type === 'release') {
  const device = { platform: 'ios', id: request.id };
  // A Mac that is busy booting can take longer than the timeout to list its processes.
  let boot = bootOf(device);
  for (let attempt = 0; boot === undefined && attempt < 2; attempt++) {
    wait(500);
    boot = bootOf(device);
  }
  if (boot === undefined) throw Error('Could not identify the booted simulator ' + request.id);
  if (boot !== request.boot || fs.existsSync(sharedFile(fileOf(device))))
    throw Error('Simulator ' + request.id + ' was restarted or opened by another thread');
} else if (request.type === 'used') {
  const file = fileOf(request);
  if (fs.existsSync(file)) {
    const owner = read(createdFile(request.id))?.threadId;
    if (owner && owner !== request.threadId) write(sharedFile(file), request.threadId);
    write(usedFile(file), Date.now());
  }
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
    const found = read(file);
    if (!found) continue;
    const record = settle(file, found);
    if (!record) continue;
    if (!record.boot) {
      remaining += 1;
      continue;
    }
    const boot = bootOf(record);
    if (boot === null || (boot !== undefined && boot !== record.boot)) {
      forget(file);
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
