import * as Schema from "effect/Schema";

/** How long a device an agent booted stays on after the last thread had it open. */
export const IDLE_DEVICE_MS = 2 * 60 * 60_000;

export type IdleDeviceRequest =
  /** An agent's `device_open` booted the device. */
  | { readonly type: "booted"; readonly platform: string; readonly id: string }
  /** A thread opened a device that was already on. */
  | { readonly type: "used"; readonly platform: string; readonly id: string }
  | { readonly type: "sweep"; readonly open: ReadonlyArray<string>; readonly idleMs: number };

export const IdleDeviceSweep = Schema.fromJsonString(
  Schema.Struct({
    /** Devices agents booted that are still on. */
    remaining: Schema.Int,
    expired: Schema.Array(
      Schema.Struct({ platform: Schema.Literals(["ios", "android"]), id: Schema.String }),
    ),
  }),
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
const run = (command, args) => {
  const result = spawnSync(command, args, { encoding: 'utf8', timeout: 10000, maxBuffer: 16 * 1024 * 1024 });
  return result.status === 0 ? result.stdout : undefined;
};
// The pid of the running device, null once it is off, undefined when that cannot be told.
const bootOf = ({ platform, id }) => {
  if (platform === 'ios') {
    const line = run('ps', ['-axo', 'pid=,command='])?.split('\n');
    if (!line) return undefined;
    const found = line.find(value => value.includes('launchd_sim ') && value.includes('/Devices/' + id + '/'));
    return found ? found.trim().split(/\s+/)[0] : null;
  }
  const pid = /pid_(\d+)\.ini/.exec(run('adb', ['-s', id, 'emu', 'avd', 'discoverypath']) ?? '')?.[1];
  if (pid) return pid;
  const listed = run('adb', ['devices']);
  return listed === undefined || listed.split(/\s+/).includes(id) ? undefined : null;
};
const fileOf = ({ platform, id }) => path.join(root, platform + '-' + encodeURIComponent(id) + '.json');
const read = file => { try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch { return null; } };
const write = record => {
  fs.mkdirSync(root, { recursive: true, mode: 0o700 });
  const file = fileOf(record);
  const staged = file + '.' + process.pid;
  fs.writeFileSync(staged, JSON.stringify({ ...record, usedAt: Date.now() }), { mode: 0o600 });
  fs.renameSync(staged, file);
};
if (request.type === 'booted') {
  const boot = bootOf(request);
  if (!boot) throw Error('Could not identify the booted device ' + request.id);
  write({ platform: request.platform, id: request.id, boot });
} else if (request.type === 'used') {
  const record = read(fileOf(request));
  if (record) write(record);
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
      continue;
    }
    remaining += 1;
    if (request.open.includes(record.id)) write(record);
    else if (boot !== undefined && Date.now() - record.usedAt >= request.idleMs)
      expired.push({ platform: record.platform, id: record.id });
  }
  console.log(JSON.stringify({ remaining, expired }));
}
`;
