import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

const root = "/dev/shm";
const prefix = "seszat-test-";
const staleMs = 24 * 60 * 60 * 1000;

/**
 * Keeps the tests' databases and repositories in memory on Linux. Each test commits to its own
 * SQLite file, and on a busy disk they spend most of their time waiting for fsync.
 */
export default function setup() {
  if (process.platform !== "linux") return;
  try {
    NodeFS.accessSync(root, NodeFS.constants.W_OK);
  } catch {
    return;
  }
  // A killed run leaves its directory behind, and here that would hold memory until a restart.
  for (const name of NodeFS.readdirSync(root)) {
    const directory = NodePath.join(root, name);
    const info = NodeFS.lstatSync(directory, { throwIfNoEntry: false });
    if (!name.startsWith(prefix) || !info?.isDirectory() || info.uid !== process.getuid?.()) continue;
    if (Date.now() - info.mtimeMs > staleMs) NodeFS.rmSync(directory, { recursive: true, force: true });
  }
  const directory = NodeFS.mkdtempSync(NodePath.join(root, prefix));
  // Workers start after this and inherit it.
  process.env.TMPDIR = directory;
  return () => NodeFS.rmSync(directory, { recursive: true, force: true });
}
