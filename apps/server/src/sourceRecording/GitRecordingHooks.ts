// @effect-diagnostics nodeBuiltinImport:off
// Standalone Git hooks require a Node runtime independent of the Effect server.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeOS from "node:os";
import * as NodeUtil from "node:util";
import * as HostProcess from "@seszat/shared/HostProcess";

const execFileAsync = NodeUtil.promisify(NodeChildProcess.execFile);
const directoryName = "seszat-source-recording";
const hookNames = [
  "applypatch-msg",
  "pre-applypatch",
  "post-applypatch",
  "pre-commit",
  "pre-merge-commit",
  "prepare-commit-msg",
  "commit-msg",
  "post-commit",
  "pre-rebase",
  "post-checkout",
  "post-merge",
  "pre-push",
  "pre-receive",
  "update",
  "proc-receive",
  "post-receive",
  "post-update",
  "reference-transaction",
  "pre-auto-gc",
  "post-rewrite",
  "sendemail-validate",
  "fsmonitor-watchman",
  "p4-changelist",
  "p4-prepare-changelist",
  "p4-post-changelist",
  "p4-pre-submit",
  "post-index-change",
];

type Binding = { locationId: string; spoolDirectory: string };
type Manifest = {
  version: 1;
  environmentId: string;
  originalHooksPath: string;
  previousLocalHooksPaths: string[];
  bindings: Record<string, Binding>;
};

/** Location IDs contain colons; the encoded segment is shared with retention/diff queries. */
export function gitRecordingRefPrefix(locationId: string): string {
  return `refs/seszat/source-recording/${encodeURIComponent(locationId)}/`;
}

type RunGit = (cwd: string, args: string[]) => Promise<string>;

export interface GitRecordingHookLocation {
  runGit: RunGit;
  cwd: string;
  gitDirectory: string;
  gitCommonDirectory: string;
}
export interface InstallGitRecordingHooksOptions extends GitRecordingHookLocation {
  environmentId: string;
  locationId: string;
  spoolDirectory: string;
}

/**
 * Completed spool files are <event UUID>.json, each containing exactly one
 * SourceRecordingEvent. Import by id before deleting the file. Pins are
 * refs/seszat/source-recording/<encoded locationId>/<event UUID>/<oid>; reclaim outside hooks only.
 *
 * <spoolDirectory>/<UUID>.pending contains the raw
 * hook stdin, not a completed event. A launch-* file there means runtime startup
 * did not finish. Successful callbacks remove their pending file after fsyncing
 * the event. A crash between those steps can leave both: after importing the
 * matching event UUID, the consumer may remove that pending file. Other pending
 * files are incomplete evidence, never proof of a committed logical operation.
 * <UUID>.owner contains { pid, launchFile }: the shell PID and launch basename.
 * It is fsynced before launch→pending rename, retained on failure, and removed on
 * success. launch-<shell PID>-<random> also identifies a crash before Node starts.
 * An owner is gone when its PID is absent, a zombie, or held by a process that
 * started after the evidence was written; an unidentifiable owner stays pending.
 * <UUID>.error contains { id, observedAt, pending, error }; it is terminal failure
 * evidence regardless of its owner PID, cleared only by explicit reconciliation.
 * An owned per-gitDir `spool` symlink lets the shell create launch markers before
 * Node starts. Neither binding.json nor this symlink is the registry location.json.
 */
export function gitRecordingHookPaths(
  location: Pick<GitRecordingHookLocation, "gitDirectory" | "gitCommonDirectory">,
) {
  const common = NodePath.join(location.gitCommonDirectory, directoryName);
  const binding = NodePath.join(location.gitDirectory, directoryName);
  return {
    common,
    hooks: NodePath.join(common, "hooks"),
    manifest: NodePath.join(common, "manifest.json"),
    binding: NodePath.join(binding, "binding.json"),
    spool: NodePath.join(binding, "spool"),
  };
}

/**
 * Whether the hook shell that wrote `evidence` (its launch or owner file) is gone.
 * kill(pid, 0) alone cannot tell it from an unreaped zombie or an unrelated process
 * that reused its PID after a crash or reboot. The shell starts before it writes
 * its evidence, so a process that started later is not it. When ps cannot identify
 * the process, the owner stays protected.
 */
export async function gitRecordingCallbackOwnerExited(pid: number, evidence: string) {
  try {
    process.kill(pid, 0);
  } catch (error) {
    if (errorCode(error) === "ESRCH") return true;
  }
  // Compared with kernel process age and file mtimes, so this is wall-clock time.
  // @effect-diagnostics-next-line globalDate:off
  const checkedAt = Date.now();
  const writtenAt = await NodeFSP.stat(evidence).then(
    (stats) => stats.mtimeMs,
    () => null,
  );
  const observed = await execFileAsync("ps", ["-o", "stat=,etime=", "-p", String(pid)], {
    env: { ...process.env, LC_ALL: "C" },
    timeout: 5_000,
  }).then(
    (result) => /^(\S+)\s+(?:(?:(\d+)-)?(\d+):)?(\d+):(\d+)$/.exec(result.stdout.trim()),
    () => null,
  );
  if (writtenAt === null || observed === null) return false;
  if (observed[1]!.startsWith("Z")) return true;
  const [days, hours, minutes, seconds] = observed.slice(2).map((value) => Number(value ?? 0));
  const elapsed = ((days! * 24 + hours!) * 60 + minutes!) * 60 + seconds!;
  // etime truncates to whole seconds and mtime may be coarse; allow both.
  return checkedAt - (elapsed + 1) * 1000 > writtenAt + 1000;
}

async function configValues(git: RunGit, cwd: string, local: boolean, expandPath = false) {
  try {
    const output = await git(cwd, [
      "config",
      ...(local ? ["--local"] : []),
      ...(expandPath ? ["--path"] : []),
      "--null",
      "--get-all",
      "core.hooksPath",
    ]);
    return output.split("\0").filter((_, index, values) => index < values.length - 1);
  } catch (error) {
    if (typeof error === "object" && error !== null && "code" in error && error.code === 1)
      return [];
    throw error;
  }
}

async function readOptional(file: string) {
  try {
    return await NodeFSP.readFile(file, "utf8");
  } catch (error) {
    if (typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT")
      return null;
    throw error;
  }
}

function parseManifest(text: string): Manifest {
  const value = JSON.parse(text) as Manifest;
  if (
    value.version !== 1 ||
    typeof value.environmentId !== "string" ||
    typeof value.originalHooksPath !== "string" ||
    !Array.isArray(value.previousLocalHooksPaths) ||
    !value.previousLocalHooksPaths.every((entry) => typeof entry === "string") ||
    typeof value.bindings !== "object" ||
    value.bindings === null ||
    Array.isArray(value.bindings) ||
    !Object.values(value.bindings).every(
      (entry) =>
        entry &&
        typeof entry.locationId === "string" &&
        typeof entry.spoolDirectory === "string" &&
        NodePath.isAbsolute(entry.spoolDirectory),
    )
  ) {
    throw new Error("Invalid Git recorder manifest");
  }
  return value;
}

async function syncDirectory(directory: string) {
  const handle = await NodeFSP.open(directory, "r");
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function atomicWriteWithoutDirSync(file: string, content: string, mode = 0o600) {
  const temp = `${file}.${NodeCrypto.randomUUID()}.tmp`;
  try {
    const handle = await NodeFSP.open(temp, "wx", mode);
    try {
      await handle.writeFile(content);
      await handle.sync();
    } finally {
      await handle.close();
    }
    await NodeFSP.rename(temp, file);
  } finally {
    await NodeFSP.rm(temp, { force: true });
  }
}

async function atomicWrite(file: string, content: string, mode = 0o600) {
  await atomicWriteWithoutDirSync(file, content, mode);
  await syncDirectory(NodePath.dirname(file));
}

function quote(value: string) {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

// This small, dependency-free program runs in a fresh Node process, not the server.
const runtime = String.raw`"use strict";
const fs = require("node:fs");
const path = require("node:path");
const { randomUUID } = require("node:crypto");
const { spawnSync } = require("node:child_process");
const [common, gitDir, hook, pendingInput, phase] = process.argv.slice(2);
const bindingDir = path.join(gitDir, "seszat-source-recording");
let pending = pendingInput;
let owner;
const id = randomUUID();
function syncDirectory(directory) {
  const fd = fs.openSync(directory, "r");
  try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
}
function durable(file, value) {
  const temp = file + "." + randomUUID() + ".tmp";
  const fd = fs.openSync(temp, "wx", 0o600);
  try { fs.writeFileSync(fd, JSON.stringify(value) + "\n"); fs.fsyncSync(fd); }
  finally { fs.closeSync(fd); }
  fs.renameSync(temp, file);
  syncDirectory(path.dirname(file));
}
function removePending() {
  for (const file of [pending, owner]) {
    if (!file) continue;
    try { fs.unlinkSync(file); }
    catch (error) { if (error.code !== "ENOENT") throw error; }
  }
}
function git(args, input) {
  const result = spawnSync("git", args, { encoding: "utf8", input, timeout: 10000, maxBuffer: 16 * 1024 * 1024 });
  if (result.error) throw result.error;
  return result;
}
try {
  const spoolDirectory = fs.realpathSync(path.dirname(pendingInput));
  const launchFile = path.basename(pendingInput);
  const pid = Number(/^launch-(\d+)-/.exec(launchFile)?.[1]);
  if (!Number.isSafeInteger(pid) || pid <= 1) throw new Error("Invalid Git recorder launch owner");
  owner = path.join(spoolDirectory, id + ".owner");
  durable(owner, { pid, launchFile });
  pending = path.join(spoolDirectory, id + ".pending");
  fs.renameSync(pendingInput, pending);
  const rawInput = fs.readFileSync(0);
  fs.writeFileSync(pending, rawInput);
  const fd = fs.openSync(pending, "r");
  try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  syncDirectory(path.dirname(pending));
  const manifest = JSON.parse(fs.readFileSync(path.join(common, "manifest.json"), "utf8"));
  const binding = JSON.parse(fs.readFileSync(path.join(bindingDir, "binding.json"), "utf8"));
  const registered = manifest.bindings[gitDir];
  if (manifest.version !== 1 || !registered || binding.environmentId !== manifest.environmentId ||
      binding.locationId !== registered.locationId || binding.spoolDirectory !== registered.spoolDirectory)
    throw new Error("Git recorder binding does not match its owner manifest");
  const lines = rawInput.toString("utf8").split("\n").filter(Boolean);
  const pins = new Set();
  const oid = value => /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(value);
  // Symbolic updates (e.g. rebase reattaching HEAD) carry ref:<target>, not an object.
  const refValue = value => oid(value) || /^ref:refs\/\S+$/.test(value);
  const retain = value => { if (oid(value) && !/^0+$/.test(value)) pins.add(value); };
  const describe = value => JSON.stringify(typeof value === "string" ? value.slice(0, 100) : value ?? null);
  let payload;
  if (hook === "reference-transaction") {
    // Git names its transaction states with a single lowercase word and keeps
    // adding them ("preparing" landed after the original three). A state we do
    // not record is not a failure: refusing it would spool a terminal error and
    // poison the location's recording health, losing the prepared/committed
    // pair this very transaction still reports.
    if (typeof phase !== "string" || !/^[a-z]+$/.test(phase))
      throw new Error("Invalid ref transaction phase: " + describe(phase));
    if (!["prepared", "committed", "aborted"].includes(phase)) { removePending(); process.exit(0); }
    const zero = value => /^0+$/.test(value);
    // pack-refs reports pruning a loose copy as a deletion, though the packed ref is still
    // there. Only the repository can tell which of the two a committed deletion was.
    const known = ({ oldOid, newOid }) => oid(oldOid) && oid(newOid) &&
      (phase === "committed" ? zero(oldOid) || !zero(newOid) : !zero(oldOid));
    const parsed = [];
    for (const line of lines) {
      const [oldOid, newOid, ref, ...extra] = line.split(" ");
      if (!refValue(oldOid) || !refValue(newOid) || !ref || extra.length)
        throw new Error("Invalid ref transaction input: " + describe(line));
      if (/^refs\/(?:seszat|t3|t3code)\//.test(ref)) continue;
      parsed.push({ ref, oldOid, newOid });
    }
    if (!parsed.length) { removePending(); process.exit(0); }
    const needFullRef = [];
    const needOtherRef = [];
    for (const item of parsed) {
      if (!known(item)) {
        if (item.ref.startsWith("refs/")) needFullRef.push(item.ref);
        else needOtherRef.push(item.ref);
      }
    }
    const resolvedMap = new Map();
    const uniqueFullRefs = [...new Set(needFullRef)];
    for (let i = 0; i < uniqueFullRefs.length; i += 500) {
      const chunk = uniqueFullRefs.slice(i, i + 500);
      const res = git(["for-each-ref", "--format=%(refname) %(objectname)", "--", ...chunk]);
      if (res.status !== 0) throw new Error("Cannot resolve references");
      for (const entry of res.stdout.split("\n")) {
        if (!entry) continue;
        const sep = entry.indexOf(" ");
        if (sep < 1) throw new Error("Cannot resolve references");
        const refName = entry.slice(0, sep);
        const value = entry.slice(sep + 1);
        if (!oid(value)) throw new Error("Cannot resolve reference " + refName);
        resolvedMap.set(refName, value);
      }
    }
    for (const ref of new Set(needOtherRef)) {
      const resolved = git(["rev-parse", "--verify", "--end-of-options", ref]);
      const resolvedOid = resolved.status === 0 ? resolved.stdout.trim() : null;
      if ((resolved.status !== 0 && resolved.status !== 1 && resolved.status !== 128) ||
          (resolvedOid !== null && !oid(resolvedOid))) throw new Error("Cannot resolve reference " + ref);
      resolvedMap.set(ref, resolvedOid);
    }
    const updates = [];
    for (const { ref, oldOid, newOid } of parsed) {
      let resolvedOid;
      if (known({ oldOid, newOid })) {
        resolvedOid = phase === "committed"
          ? (zero(newOid) ? null : newOid)
          : oldOid;
      } else {
        resolvedOid = resolvedMap.get(ref) ?? null;
      }
      updates.push({ ref, oldOid, newOid, resolvedOid });
      if (phase === "prepared") { retain(oldOid); retain(newOid); retain(resolvedOid); }
    }
    payload = { type: hook, phase, updates };
  } else if (hook === "post-rewrite") {
    if (!["amend", "rebase"].includes(phase)) throw new Error("Unknown rewrite command");
    const rewrites = lines.map(line => {
      const [oldOid, newOid] = line.split(" ");
      if (!oid(oldOid) || !oid(newOid)) throw new Error("Invalid rewrite input");
      retain(oldOid); retain(newOid);
      return { oldOid, newOid };
    });
    payload = { type: hook, command: phase, rewrites,
      rebaseInProgress: ["rebase-merge", "rebase-apply"].some(name => fs.existsSync(path.join(gitDir, name))) };
  } else throw new Error("Unknown recorder hook");
  const event = { id, locationId: registered.locationId, observedAt: new Date().toISOString(), payload };
  if (pins.size) {
    const input = [...pins].map(value => "update refs/seszat/source-recording/" + encodeURIComponent(registered.locationId) + "/" + id + "/" + value + " " + value + "\n").join("");
    const result = git(["-c", "core.hooksPath=" + path.join(common, "empty-hooks"),
      "-c", "core.fsync=reference", "-c", "core.filesRefLockTimeout=1000", "update-ref", "--stdin"], input);
    if (result.status !== 0) throw new Error("Cannot retain Git objects: " + result.stderr.trim());
  }
  durable(path.join(registered.spoolDirectory, id + ".json"), event);
  removePending();
  syncDirectory(path.dirname(pending));
} catch (error) {
  const message = error instanceof Error ? error.message : String(error);
  try { durable(path.join(path.dirname(pending), id + ".error"), { id, observedAt: new Date().toISOString(), pending, error: message }); }
  catch { /* A broken filesystem cannot reliably persist its own failure. */ }
  process.stderr.write("Seszat Git recording incomplete: " + message + "\n");
  process.exitCode = 1;
}
`;

function wrapper(common: string, original: string, hook: string) {
  // An empty/dot hooksPath still means a file in the hook cwd, never PATH lookup.
  if (!original.includes("/")) original = `./${original}`;
  const forward = `[ ! -x ${quote(original)} ] || exec ${quote(original)} "$@"`;
  if (hook !== "reference-transaction" && hook !== "post-rewrite") {
    return `#!/bin/sh\n${forward}\nexit 0\n`;
  }
  return [
    "#!/bin/sh",
    ...(hook === "reference-transaction"
      ? [
          'case "$1" in',
          "  prepared|committed|aborted) ;;",
          "  *)",
          `    ${forward}`,
          "    exit 0",
          "    ;;",
          "esac",
        ]
      : []),
    "git_dir=$(git rev-parse --absolute-git-dir 2>/dev/null) || {",
    `  ${forward}`,
    "  exit 0",
    "}",
    `binding_dir="$git_dir/${directoryName}"`,
    'if [ ! -f "$binding_dir/binding.json" ]; then',
    `  ${forward}`,
    "  exit 0",
    "fi",
    'pending=$(mktemp "$binding_dir/spool/launch-$$-XXXXXXXX") || {',
    '  echo "Seszat Git recording incomplete: cannot create pending file" >&2',
    `  ${forward}`,
    "  exit 0",
    "}",
    // Hook protocols are newline-delimited text (no NUL). The sentinel preserves
    // trailing newlines in shell substitution. Keep original stdin in memory so
    // even an ENOSPC writing the spool cannot truncate the original hook's input.
    "hook_input=$(cat; printf '.')",
    "hook_input=${hook_input%.}",
    // A vanished interpreter (an exited AppImage mount, a removed release) stays
    // silent: Git GUIs may not drain stderr. The launch file records the gap.
    `if [ -x ${quote(process.execPath)} ]; then`,
    `  printf '%s' "$hook_input" | ELECTRON_RUN_AS_NODE=1 ${quote(process.execPath)} ${quote(NodePath.join(common, "runtime.cjs"))} ${quote(common)} "$git_dir" ${quote(hook)} "$pending" "$@"`,
    "fi",
    `if [ -x ${quote(original)} ]; then`,
    `  printf '%s' "$hook_input" | ${quote(original)} "$@"`,
    '  exit "$?"',
    "fi",
    "exit 0",
    "",
  ].join("\n");
}

function sameValues(left: string[], right: string[]) {
  return left.length === right.length && left.every((value, index) => value === right[index]);
}

async function setLocalConfig(git: RunGit, cwd: string, values: string[]) {
  if (values.length === 1) {
    await git(cwd, ["config", "--local", "--replace-all", "core.hooksPath", values[0]!]);
    return;
  }
  if ((await configValues(git, cwd, true)).length)
    await git(cwd, ["config", "--local", "--unset-all", "core.hooksPath"]);
  for (const value of values)
    await git(cwd, ["config", "--local", "--add", "core.hooksPath", value]);
}

async function restoreConfig(git: RunGit, cwd: string, hooks: string, previous: string[]) {
  if (sameValues(await configValues(git, cwd, true), [hooks]))
    await setLocalConfig(git, cwd, previous);
}

function errorCode(error: unknown) {
  return typeof error === "object" && error !== null && "code" in error ? error.code : undefined;
}

// Publish an already-populated directory: there is no unowned mkdir/write gap.
// Reapers remove only a unique dead owner's marker. A replacement live directory
// remains nonempty, so neither stale rmdir nor a competing rename can remove it.
async function withInstallLock<T>(common: string, action: () => Promise<T>) {
  const lock = `${common}.lock`;
  const token = NodeCrypto.randomUUID();
  const marker = `owner-${process.pid}-${token}.json`;
  const candidate = `${lock}.${token}`;
  await NodeFSP.mkdir(candidate, { mode: 0o700 });
  let acquired = false;
  try {
    await atomicWrite(
      NodePath.join(candidate, marker),
      JSON.stringify({ pid: process.pid, hostname: NodeOS.hostname() }),
    );
    while (!acquired) {
      try {
        await NodeFSP.rename(candidate, lock);
        acquired = true;
      } catch (error) {
        if (errorCode(error) !== "EEXIST" && errorCode(error) !== "ENOTEMPTY") throw error;
        let entries: string[];
        try {
          entries = await NodeFSP.readdir(lock);
        } catch (readError) {
          if (errorCode(readError) === "ENOENT") continue;
          throw readError;
        }
        if (!entries.length) continue; // The previous owner/reaper removed its marker.
        const previous = entries[0];
        if (entries.length !== 1 || !previous || !/^owner-\d+-[a-f0-9-]{36}\.json$/.test(previous))
          throw new Error(`Unknown Git recorder lock owner at ${lock}`, { cause: error });
        const text = await readOptional(NodePath.join(lock, previous));
        if (text === null) continue;
        const owner = JSON.parse(text) as { pid: number; hostname: string };
        if (
          !Number.isSafeInteger(owner.pid) ||
          owner.pid <= 1 ||
          owner.hostname !== NodeOS.hostname()
        )
          throw new Error(`Unknown or foreign Git recorder lock owner at ${lock}`, {
            cause: error,
          });
        try {
          process.kill(owner.pid, 0);
        } catch (liveError) {
          if (errorCode(liveError) === "ESRCH") {
            await NodeFSP.rm(NodePath.join(lock, previous), { force: true });
            continue;
          }
          throw new Error(`Cannot establish Git recorder lock owner liveness at ${lock}`, {
            cause: liveError,
          });
        }
        throw new Error(`Git recorder operation is active in process ${owner.pid}`, {
          cause: error,
        });
      }
    }
    return await action();
  } finally {
    if (acquired) {
      await releaseInstallLock(lock, marker);
    } else await NodeFSP.rm(candidate, { recursive: true, force: true });
  }
}

async function releaseInstallLock(lock: string, marker: string) {
  await NodeFSP.rm(NodePath.join(lock, marker), { force: true });
  try {
    await NodeFSP.rmdir(lock);
  } catch (error) {
    if (!["ENOENT", "ENOTEMPTY", "EEXIST"].includes(String(errorCode(error)))) throw error;
  }
}

type HookOperation = {
  environmentId: string;
  gitDirectory: string;
  manifest: string | null;
  binding: string | null;
  configBefore: string[];
  configAfter: string[];
  spoolTarget: string | null;
};

async function readSpoolTarget(file: string) {
  try {
    return await NodeFSP.readlink(file);
  } catch (error) {
    if (errorCode(error) === "ENOENT") return null;
    throw error;
  }
}

async function finishOperation(common: string) {
  await NodeFSP.rm(NodePath.join(common, "operation.json"), { force: true });
  const directory = await NodeFSP.open(common, "r");
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

/** Undo only this owner's interrupted metadata mutation; source evidence is never removed. */
async function recoverOperation(
  git: RunGit,
  common: string,
  gitCommonDirectory: string,
  environmentId: string,
) {
  const text = await readOptional(NodePath.join(common, "operation.json"));
  if (text === null) return;
  const operation = JSON.parse(text) as HookOperation;
  if (operation.environmentId !== environmentId)
    throw new Error("Interrupted Git recorder operation belongs to another environment");
  if (
    !NodePath.isAbsolute(operation.gitDirectory) ||
    !Array.isArray(operation.configBefore) ||
    !Array.isArray(operation.configAfter) ||
    ![...operation.configBefore, ...operation.configAfter].every(
      (value) => typeof value === "string",
    ) ||
    (operation.manifest !== null && typeof operation.manifest !== "string") ||
    (operation.binding !== null && typeof operation.binding !== "string") ||
    (operation.spoolTarget !== null && typeof operation.spoolTarget !== "string")
  )
    throw new Error("Invalid interrupted Git recorder operation");
  const paths = gitRecordingHookPaths({ gitDirectory: operation.gitDirectory, gitCommonDirectory });
  const currentManifest = await readOptional(paths.manifest);
  if (currentManifest !== null) {
    const manifest = parseManifest(currentManifest);
    if (Object.keys(manifest.bindings).length && manifest.environmentId !== environmentId)
      throw new Error("Git recorder manifest belongs to another environment");
  }
  const current = await configValues(git, gitCommonDirectory, true);
  // Only multi-valued restoration uses unset/add and can leave a prefix.
  // Single-value writes are atomic: an external unset is not ours to restore.
  const owned = [operation.configBefore, operation.configAfter].some(
    (values) =>
      sameValues(current, values) ||
      (values.length > 1 &&
        current.length < values.length &&
        current.every((value, index) => value === values[index])),
  );
  if (owned && !sameValues(current, operation.configBefore))
    await setLocalConfig(git, gitCommonDirectory, operation.configBefore);
  if (operation.manifest === null) await NodeFSP.rm(paths.manifest, { force: true });
  else await atomicWrite(paths.manifest, operation.manifest);
  if (operation.binding === null) await NodeFSP.rm(paths.binding, { force: true });
  else {
    await NodeFSP.mkdir(NodePath.dirname(paths.binding), { recursive: true, mode: 0o700 });
    await atomicWrite(paths.binding, operation.binding);
  }
  if ((await readSpoolTarget(paths.spool)) !== operation.spoolTarget) {
    await NodeFSP.rm(paths.spool, { force: true });
    if (operation.spoolTarget !== null)
      await NodeFSP.symlink(operation.spoolTarget, paths.spool, "dir");
  }
  await finishOperation(common);
}

/**
 * The runtime and wrappers whose installed content differs from what this process
 * would write, plus our own wrapper for a hook Git must no longer find. Wrappers
 * forward to the user's hooks, so the set follows the original hooks directory.
 */
async function outdatedHookFiles(
  paths: ReturnType<typeof gitRecordingHookPaths>,
  manifest: Manifest,
  cwd: string,
) {
  const originalDirectory = NodePath.resolve(cwd, manifest.originalHooksPath);
  const extraHooks = await NodeFSP.readdir(originalDirectory).catch(() => [] as string[]);
  // Git's default updateInstead checkout is replaced only by an executable hook.
  const forwardsPushCheckout = await NodeFSP.access(
    NodePath.join(originalDirectory, "push-to-checkout"),
    NodeFSP.constants.X_OK,
  ).then(
    () => true,
    (error: unknown) => {
      if (["ENOENT", "EACCES", "ENOTDIR"].includes(String(errorCode(error)))) return false;
      throw error;
    },
  );
  const wrapperFor = (hook: string) =>
    wrapper(paths.common, NodePath.join(manifest.originalHooksPath, hook), hook);
  const expected = [
    { file: NodePath.join(paths.common, "runtime.cjs"), content: runtime, mode: 0o600 },
    ...[
      ...new Set([
        ...hookNames,
        ...extraHooks.filter(
          (name) =>
            !name.endsWith(".sample") && (name !== "push-to-checkout" || forwardsPushCheckout),
        ),
      ]),
    ].map((hook) => ({
      file: NodePath.join(paths.hooks, hook),
      content: wrapperFor(hook),
      mode: 0o700,
    })),
  ];
  const checks = await Promise.all(
    expected.map(async (item) => {
      const current =
        (await readOptional(item.file)) === item.content &&
        (item.mode !== 0o700 ||
          (((await NodeFSP.stat(item.file).catch(() => null))?.mode ?? 0) & 0o100) !== 0);
      return current ? null : item;
    }),
  );
  const writes = checks.filter((item): item is (typeof expected)[number] => item !== null);
  const pushHook = NodePath.join(paths.hooks, "push-to-checkout");
  const removals =
    !forwardsPushCheckout && (await readOptional(pushHook)) === wrapperFor("push-to-checkout")
      ? [pushHook]
      : [];
  return { writes, removals };
}

async function verifyDirectories(input: GitRecordingHookLocation) {
  const directories = await input.runGit(input.cwd, [
    "rev-parse",
    "--path-format=absolute",
    "--absolute-git-dir",
    "--git-common-dir",
  ]);
  if (directories !== `${input.gitDirectory}\n${input.gitCommonDirectory}\n`) {
    throw new Error("Git recorder location no longer matches its Git directories");
  }
}

/** Refuses a repository the recorder cannot work in. Returns the hooks directory Git uses there. */
async function verifyConfig(input: GitRecordingHookLocation) {
  const values = new Map<string, string>();
  try {
    const output = await input.runGit(input.cwd, [
      "config",
      "--path",
      "--null",
      "--get-regexp",
      "^(core\\.hookspath|extensions\\.refstorage)$",
    ]);
    for (const entry of output.split("\0")) {
      const separator = entry.indexOf("\n");
      // The last value wins, as it does for Git.
      if (separator > 0) values.set(entry.slice(0, separator), entry.slice(separator + 1));
    }
  } catch (error) {
    if (errorCode(error) !== 1) throw error;
  }
  const backend = values.get("extensions.refstorage");
  if (backend && backend !== "files")
    throw new Error(`Unsupported Git reference backend: ${backend}`);
  return values.get("core.hookspath");
}

export async function installGitRecordingHooks(
  input: InstallGitRecordingHooksOptions,
): Promise<void> {
  if (HostProcess.Platform.defaultValue() === "win32")
    throw new Error("Git source recording hooks require a POSIX environment");
  await verifyDirectories(input);
  await verifyConfig(input);
  await input.runGit(input.cwd, [
    "check-ref-format",
    gitRecordingRefPrefix(input.locationId) + "probe",
  ]);
  if (!input.locationId.trim() || !input.environmentId.trim())
    throw new Error("Git recorder owner and location IDs must be nonempty");
  if (!NodePath.isAbsolute(input.spoolDirectory))
    throw new Error("Git recorder spool must be absolute");
  const paths = gitRecordingHookPaths(input);
  await withInstallLock(paths.common, async () => {
    await recoverOperation(
      input.runGit,
      paths.common,
      input.gitCommonDirectory,
      input.environmentId,
    );
    const oldManifestText = await readOptional(paths.manifest);
    const oldManifest = oldManifestText === null ? null : parseManifest(oldManifestText);
    const active = oldManifest && Object.keys(oldManifest.bindings).length > 0;
    if (active && oldManifest.environmentId !== input.environmentId) {
      throw new Error(`Git recorder is owned by environment ${oldManifest.environmentId}`);
    }
    const effective = (await configValues(input.runGit, input.cwd, false, true)).at(-1);
    const previousLocal = await configValues(input.runGit, input.cwd, true);
    if (active && effective !== paths.hooks)
      throw new Error("Effective core.hooksPath bypasses the Git recorder");
    if (
      !active &&
      effective &&
      NodePath.basename(effective) === "hooks" &&
      NodePath.basename(NodePath.dirname(effective)) === directoryName
    )
      throw new Error("Refusing to nest an unowned Git recorder wrapper");
    // A worktree-specific value outranks repo-local installation. Do not take it over.
    const scope = await input
      .runGit(input.cwd, ["config", "--show-scope", "--get", "core.hooksPath"])
      .catch((error: unknown) => {
        if (typeof error === "object" && error !== null && "code" in error && error.code === 1)
          return "";
        throw error;
      });
    if (!active && scope.startsWith("worktree\t"))
      throw new Error("Worktree core.hooksPath overrides recorder installation");
    const manifest: Manifest = active
      ? oldManifest
      : {
          version: 1,
          environmentId: input.environmentId,
          originalHooksPath: effective ?? NodePath.join(input.gitCommonDirectory, "hooks"),
          previousLocalHooksPaths: previousLocal,
          bindings: {},
        };
    const existing = manifest.bindings[input.gitDirectory];
    if (
      existing &&
      (existing.locationId !== input.locationId || existing.spoolDirectory !== input.spoolDirectory)
    ) {
      throw new Error("Git directory is already bound to another source location");
    }
    const oldBinding = await readOptional(paths.binding);
    await NodeFSP.mkdir(paths.hooks, { recursive: true, mode: 0o700 });
    await NodeFSP.mkdir(NodePath.join(paths.common, "empty-hooks"), {
      recursive: true,
      mode: 0o700,
    });
    await NodeFSP.mkdir(NodePath.dirname(paths.binding), { recursive: true, mode: 0o700 });
    await NodeFSP.mkdir(input.spoolDirectory, { recursive: true, mode: 0o700 });
    const priorSpoolTarget = await readSpoolTarget(paths.spool);
    if (
      priorSpoolTarget !== null &&
      priorSpoolTarget !== input.spoolDirectory &&
      oldBinding !== null
    )
      throw new Error("Git recorder spool link belongs to another binding");
    const bound = { locationId: input.locationId, spoolDirectory: input.spoolDirectory };
    const binding = JSON.stringify({ environmentId: input.environmentId, ...bound });
    const manifestText = JSON.stringify({
      ...manifest,
      bindings: { ...manifest.bindings, [input.gitDirectory]: bound },
    });
    const files = await outdatedHookFiles(paths, manifest, input.cwd);
    const configured = sameValues(previousLocal, [paths.hooks]);
    const verify = async () => {
      const health = await checkHooks(input, true);
      if (!health.ready) throw new Error(health.error ?? "Git recorder installation is incomplete");
    };
    // A sound installation is left untouched: every write below costs two fsyncs,
    // and Git shares these files with every worktree of the repository.
    if (
      !files.writes.length &&
      !files.removals.length &&
      oldBinding === binding &&
      oldManifestText === manifestText &&
      priorSpoolTarget === input.spoolDirectory &&
      configured
    )
      return verify();
    const operation: HookOperation = {
      environmentId: input.environmentId,
      gitDirectory: input.gitDirectory,
      manifest: oldManifestText,
      binding: oldBinding,
      configBefore: previousLocal,
      configAfter: [paths.hooks],
      spoolTarget: priorSpoolTarget,
    };
    await atomicWrite(NodePath.join(paths.common, "operation.json"), JSON.stringify(operation));
    try {
      if (priorSpoolTarget !== input.spoolDirectory) {
        if (priorSpoolTarget !== null) await NodeFSP.unlink(paths.spool);
        await NodeFSP.symlink(input.spoolDirectory, paths.spool, "dir");
      }
      if (files.removals.length) {
        await Promise.all(files.removals.map((file) => NodeFSP.unlink(file)));
      }
      if (files.writes.length) {
        await Promise.all(
          files.writes.map((item) => atomicWriteWithoutDirSync(item.file, item.content, item.mode)),
        );
      }
      const mutatedDirs = [
        ...new Set([
          ...files.removals.map((file) => NodePath.dirname(file)),
          ...files.writes.map((item) => NodePath.dirname(item.file)),
        ]),
      ];
      if (mutatedDirs.length) {
        await Promise.all(mutatedDirs.map(syncDirectory));
      }
      if (oldBinding !== binding) await atomicWrite(paths.binding, binding);
      if (oldManifestText !== manifestText) await atomicWrite(paths.manifest, manifestText);
      if (!configured)
        await input.runGit(input.cwd, [
          "config",
          "--local",
          "--replace-all",
          "core.hooksPath",
          paths.hooks,
        ]);
      await verify();
      await finishOperation(paths.common);
    } catch (error) {
      try {
        await recoverOperation(
          input.runGit,
          paths.common,
          input.gitCommonDirectory,
          input.environmentId,
        );
      } catch (restoreError) {
        throw new Error(
          `Git recorder installation failed and restoration failed: ${String(error)}; ${String(restoreError)}`,
          { cause: restoreError },
        );
      }
      throw error;
    }
  });
}

/**
 * Read the manifest's physical-location claim even when the old worktree is gone.
 * This is observation, not authorization to replace it: callers verify the old
 * registry row/common-directory identity; unbind rechecks owner and ID under lock.
 * A missing manifest/binding returns null; malformed or unreadable state fails.
 */
export async function readGitRecordingLocation(
  input: Pick<GitRecordingHookLocation, "gitDirectory" | "gitCommonDirectory">,
): Promise<string | null> {
  const text = await readOptional(gitRecordingHookPaths(input).manifest);
  if (text === null) return null;
  return parseManifest(text).bindings[input.gitDirectory]?.locationId ?? null;
}

/** The environment whose recorder is installed in this repository, if any location uses it. */
export async function readGitRecordingOwner(
  input: Pick<GitRecordingHookLocation, "gitDirectory" | "gitCommonDirectory">,
): Promise<string | null> {
  const text = await readOptional(gitRecordingHookPaths(input).manifest);
  if (text === null) return null;
  const manifest = parseManifest(text);
  return Object.keys(manifest.bindings).length ? manifest.environmentId : null;
}

/**
 * Read-only: whether this location's recorder is installed and current. The caller has just
 * validated the location, Git directories included. Callbacks still
 * running are not a fault here: the importer owns their evidence.
 */
export async function checkGitRecordingHooks(
  input: InstallGitRecordingHooksOptions,
): Promise<{ ready: boolean; error: string | null }> {
  return checkHooks(input, false);
}

async function checkHooks(
  input: InstallGitRecordingHooksOptions,
  installing: boolean,
): Promise<{ ready: boolean; error: string | null }> {
  try {
    const paths = gitRecordingHookPaths(input);
    if (!installing && (await readOptional(NodePath.join(paths.common, "operation.json"))) !== null)
      throw new Error("Git recorder installation is incomplete");
    const manifestText = await readOptional(paths.manifest);
    if (!manifestText) throw new Error("Git recorder owner manifest is missing");
    const manifest = parseManifest(manifestText);
    const registered = manifest.bindings[input.gitDirectory];
    const bindingText = await readOptional(paths.binding);
    if (!registered || !bindingText) throw new Error("Git recorder location binding is missing");
    const binding = JSON.parse(bindingText) as Binding & { environmentId: string };
    if (
      binding.environmentId !== manifest.environmentId ||
      binding.locationId !== registered.locationId ||
      binding.spoolDirectory !== registered.spoolDirectory
    ) {
      throw new Error("Git recorder location binding disagrees with its owner manifest");
    }
    if (
      manifest.environmentId !== input.environmentId ||
      registered.locationId !== input.locationId ||
      registered.spoolDirectory !== input.spoolDirectory
    )
      throw new Error("Git directory is bound to another source location");
    if ((await verifyConfig(input)) !== paths.hooks)
      throw new Error("Effective core.hooksPath bypasses the Git recorder");
    // The persisted wrappers may name a removed immutable release. Only bless the
    // current ones, whose interpreter is checked below.
    const files = await outdatedHookFiles(paths, manifest, input.cwd);
    const outdated = [...files.writes.map((item) => item.file), ...files.removals][0];
    if (outdated !== undefined)
      throw new Error(`Git recorder file is stale or modified: ${NodePath.basename(outdated)}`);
    await NodeFSP.access(process.execPath, NodeFSP.constants.X_OK);
    await NodeFSP.access(registered.spoolDirectory, NodeFSP.constants.W_OK);
    if ((await NodeFSP.readlink(paths.spool)) !== registered.spoolDirectory)
      throw new Error("Git recorder spool link disagrees with its binding");
    const spoolFiles = await NodeFSP.readdir(registered.spoolDirectory);
    if (spoolFiles.some((file) => file.endsWith(".error")))
      throw new Error(`Git recording failed; inspect ${registered.spoolDirectory}`);
    return { ready: true, error: null };
  } catch (error) {
    return { ready: false, error: error instanceof Error ? error.message : String(error) };
  }
}

/**
 * Remove one subscriber, including after its worktree was removed. The caller must
 * verify the recorded common-directory identity before cleanup. The last binding
 * restores only configuration still owned by us; retained evidence is not deleted.
 * If path reuse already replaced this location, or another environment owns the
 * recorder, the requested binding is absent and cleanup is a no-op.
 */
export async function unbindGitRecordingHooks(
  input: GitRecordingHookLocation & { environmentId: string; locationId: string },
): Promise<void> {
  const paths = gitRecordingHookPaths(input);
  await withInstallLock(paths.common, async () => {
    await recoverOperation(
      input.runGit,
      paths.common,
      input.gitCommonDirectory,
      input.environmentId,
    );
    const text = await readOptional(paths.manifest);
    if (!text) return;
    const manifest = parseManifest(text);
    const binding = manifest.bindings[input.gitDirectory];
    if (!binding) return;
    if (binding.locationId !== input.locationId) return;
    if (manifest.environmentId !== input.environmentId)
      throw new Error("Git recorder belongs to another environment");
    const before = await configValues(input.runGit, input.gitCommonDirectory, true);
    const operation: HookOperation = {
      environmentId: input.environmentId,
      gitDirectory: input.gitDirectory,
      manifest: text,
      binding: await readOptional(paths.binding),
      configBefore: before,
      configAfter:
        Object.keys(manifest.bindings).length === 1 && sameValues(before, [paths.hooks])
          ? manifest.previousLocalHooksPaths
          : before,
      spoolTarget: await readSpoolTarget(paths.spool),
    };
    await atomicWrite(NodePath.join(paths.common, "operation.json"), JSON.stringify(operation));
    if (Object.keys(manifest.bindings).length === 1)
      await restoreConfig(
        input.runGit,
        input.gitCommonDirectory,
        paths.hooks,
        manifest.previousLocalHooksPaths,
      );
    delete manifest.bindings[input.gitDirectory];
    await atomicWrite(paths.manifest, JSON.stringify(manifest));
    await NodeFSP.rm(paths.binding, { force: true });
    await finishOperation(paths.common);
    // Spool, pending input, pins and wrapper files survive for reconciliation/in-flight hooks.
  });
}
