import fs from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vite-plus/test";
import { cleanStaleDirectories } from "./memoryTemp.ts";

it.runIf(process.platform === "linux")("removes stale read-only trees without following links", () => {
  using root = fs.mkdtempDisposableSync(join(tmpdir(), "cleanup-"));
  const stale = join(root.path, "seszat-test-old");
  const fresh = join(root.path, "seszat-test-new");
  const moduleDir = join(stale, "scratch", "module");
  fs.mkdirSync(moduleDir, { recursive: true });
  fs.writeFileSync(join(moduleDir, "file"), "data");
  fs.mkdirSync(fresh);
  fs.symlinkSync(fresh, join(stale, "link"));
  fs.chmodSync(fresh, 0o555);
  fs.chmodSync(moduleDir, 0o555);
  fs.utimesSync(stale, 1, 1);
  try {
    cleanStaleDirectories(root.path);
    expect(fs.existsSync(stale)).toBe(false);
    expect(fs.statSync(fresh).mode & 0o777).toBe(0o555);
  } finally {
    if (fs.existsSync(moduleDir)) fs.chmodSync(moduleDir, 0o700);
  }
});

it.runIf(process.platform === "linux")("continues after a failed removal", () => {
  using root = fs.mkdtempDisposableSync(join(tmpdir(), "cleanup-"));
  for (const name of ["seszat-test-a", "seszat-test-b"]) {
    const dir = join(root.path, name);
    fs.mkdirSync(dir);
    fs.utimesSync(dir, 1, 1);
  }
  using remove = vi.spyOn(fs, "rmSync").mockImplementationOnce(() => {
    throw new Error("EACCES");
  });
  cleanStaleDirectories(root.path);
  expect(remove).toHaveBeenCalledTimes(2);
  expect(fs.readdirSync(root.path)).toHaveLength(1);
});
