import NodeFS from "node:fs";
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
  cleanStaleDirectories(root);
  const directory = NodeFS.mkdtempSync(NodePath.join(root, prefix));
  // Workers start after this and inherit it.
  process.env.TMPDIR = directory;
  return () => NodeFS.rmSync(directory, { recursive: true, force: true });
}

// A killed run leaves its directory behind, and here that would hold memory until a restart.
export function cleanStaleDirectories(parent: string) {
  for (const name of NodeFS.readdirSync(parent)) {
    if (!name.startsWith(prefix)) continue;
    const directory = NodePath.join(parent, name);
    try {
      const info = NodeFS.lstatSync(directory);
      if (!info.isDirectory() || info.uid !== process.getuid?.()) continue;
      if (Date.now() - info.mtimeMs <= staleMs) continue;
      makeDirectoriesWritable(directory);
      NodeFS.rmSync(directory, { recursive: true, force: true });
    } catch {
      // A leftover we cannot remove must not block other runs.
    }
  }
}

function makeDirectoriesWritable(directory: string) {
  // Tests can leave read-only fixtures behind. Never follow links out of the tree.
  NodeFS.chmodSync(directory, 0o700);
  for (const entry of NodeFS.readdirSync(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) makeDirectoriesWritable(NodePath.join(directory, entry.name));
  }
}
