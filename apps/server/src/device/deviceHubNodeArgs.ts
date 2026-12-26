// expo-device-hub detaches emulators without hiding their Windows console. Closing that
// console terminates the emulator; keep the workaround scoped to the hub process.
const WINDOWS_EMULATOR_PRELOAD = `
import childProcess from "node:child_process";
import { syncBuiltinESMExports } from "node:module";
import { basename } from "node:path";
const spawn = childProcess.spawn;
childProcess.spawn = function(command, ...args) {
  if (typeof command === "string" && basename(command).toLowerCase() === "emulator.exe") {
    const index = Array.isArray(args[0]) ? 1 : 0;
    args[index] = { ...args[index], detached: false, windowsHide: true };
  }
  return Reflect.apply(spawn, this, [command, ...args]);
};
syncBuiltinESMExports();
`;

// serve-emu types with scrcpy's INJECT_TEXT, which drops characters the device's key map lacks,
// such as "ł" and emoji. Send those texts as SET_CLIPBOARD with paste instead. An app reads the
// clipboard only when it handles the paste, so the next paste waits before replacing the text.
const ANDROID_TEXT_PRELOAD = `
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";
const { SocketControlWriter } = await import(new URL("../../vendor/serve-emu/dist/control-input-queue.js", pathToFileURL(process.argv[1])));
const INJECT_TEXT = 1, SET_CLIPBOARD = 9;
const write = SocketControlWriter.prototype.write;
SocketControlWriter.prototype.write = async function(packet, signal) {
  if (packet[0] !== INJECT_TEXT || packet.subarray(5).every((byte) => byte < 0x80)) return write.call(this, packet, signal);
  const header = Buffer.alloc(10);
  header[0] = SET_CLIPBOARD;
  header[9] = 1;
  await this.lastPaste;
  await write.call(this, Buffer.concat([header, packet.subarray(1)]), signal);
  this.lastPaste = sleep(250, undefined, { signal }).catch(() => {});
};
`;

const importArgs = (source: string) => [
  "--import",
  `data:text/javascript,${encodeURIComponent(source)}`,
];

export const ANDROID_TEXT_ARGS = importArgs(ANDROID_TEXT_PRELOAD);

export const deviceHubNodeArgs = (entryPath: string, platform: NodeJS.Platform): string[] => [
  ...(platform === "win32" ? importArgs(WINDOWS_EMULATOR_PRELOAD) : []),
  ...ANDROID_TEXT_ARGS,
  entryPath,
];
