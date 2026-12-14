import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

const root = NodeURL.fileURLToPath(new URL("../", import.meta.url));
const artifacts = NodePath.join(root, "artifacts");
NodeFS.mkdirSync(artifacts, { recursive: true });
for (const name of ["contracts", "sdk", "server"]) {
  NodeChildProcess.execFileSync(
    "npm",
    ["pack", "--offline", "--ignore-scripts", "--silent", "--pack-destination", artifacts],
    { cwd: NodePath.join(root, "dist", name), stdio: "inherit" },
  );
}
