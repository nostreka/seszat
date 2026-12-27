import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs/promises";
import * as NodePath from "node:path";

// Logins Git can use here without the credential helper naming them.
const UNNAMED_HTTP_LOGIN = /\.(?:cookiefile|sslcert|emptyauth)$/;

/** Null when the program could not be run to its end. */
const read = Effect.fnUntraced(function* (
  file: string,
  args: ReadonlyArray<string>,
  cwd: string,
  env: NodeJS.ProcessEnv,
) {
  return yield* Effect.promise(
    () =>
      new Promise<{ exitCode: number; stdout: string } | null>((resolve) => {
        NodeChildProcess.execFile(
          file,
          [...args],
          { cwd, env, timeout: 10_000, windowsHide: true },
          (error, stdout) => {
            const exitCode = error === null ? 0 : error.code;
            resolve(typeof exitCode === "number" ? { exitCode, stdout } : null);
          },
        );
      }),
  );
});

/** Changes whenever the file is replaced or written, without reading a key or password in it. */
const fileVersion = (file: string) =>
  Effect.promise(() =>
    NodeFS.stat(file, { bigint: true }).then(
      (stat) => `${stat.ino}:${stat.size}:${stat.mtimeNs}:${stat.ctimeNs}`,
      () => null,
    ),
  );

/** One-way and slow to guess, since a password can be short. Safe to keep on disk. */
const fingerprint = (address: string, parts: ReadonlyArray<unknown>) =>
  Effect.promise(
    () =>
      new Promise<string>((resolve, reject) => {
        NodeCrypto.scrypt(JSON.stringify(parts), `seszat-git-login\0${address}`, 32, (error, key) =>
          error ? reject(error) : resolve(key.toString("hex")),
        );
      }),
  );

/**
 * Which login HTTPS requests use: what Git's credential helper answered, or none for a public read.
 * Null when the login can come from somewhere this cannot see.
 */
export const httpsLoginFingerprint = Effect.fn("httpsLoginFingerprint")(function* (input: {
  readonly address: string;
  /** Output of `git credential fill`, or null when no helper had a login. */
  readonly credential: string | null;
  /** NUL-separated `http.*` settings, each a key, a newline and a value. */
  readonly httpConfig: string;
  readonly hasAskPass: boolean;
}) {
  const env = yield* HostProcess.Environment;
  const home = yield* HostProcess.HomeDirectory;
  const settings = input.httpConfig.split("\0").filter((record) => record !== "");
  if (
    (input.credential === null && input.hasAskPass) ||
    env.GIT_SSL_CERT ||
    settings.some((record) => UNNAMED_HTTP_LOGIN.test(record.split("\n", 1)[0]!))
  )
    return null;
  const login = input.credential
    ?.split(/\r?\n/)
    .filter((line) => /^(?:username|password|authtype|credential)=/.test(line));
  // Curl reads these on its own.
  const netrc = yield* Effect.forEach([".netrc", "_netrc"], (name) =>
    fileVersion(NodePath.join(home, name)),
  );
  return yield* fingerprint(input.address, [login ?? null, settings, netrc]);
});

/**
 * Whether a program named otherwise passes its arguments on to OpenSSH, found the way Git does it:
 * only OpenSSH prints its resolved configuration for `-G`, without connecting. A command with its
 * own arguments is not asked, since those can carry a password (`sshpass -p … ssh`).
 */
export const isOpenSshWrapper = Effect.fn("isOpenSshWrapper")(function* (
  command: string,
  cwd: string,
) {
  if (!/^(?:"[^"]+"|'[^']+'|[^\s"']+)$/.test(command)) return false;
  const env = yield* HostProcess.Environment;
  const resolved = yield* read("sh", ["-c", `${command} "$@"`, "ssh", "-G", "localhost"], cwd, env);
  return resolved?.exitCode === 0 && /^hostname /m.test(resolved.stdout);
});

/**
 * Which keys OpenSSH offers, in its own resolved configuration. The server alone knows the account
 * behind them, so any change to the keys counts as another login. Null when they cannot be listed.
 */
export const sshLoginFingerprint = Effect.fn("sshLoginFingerprint")(function* (input: {
  readonly address: string;
  readonly cwd: string;
  readonly command: string;
}) {
  const env = yield* HostProcess.Environment;
  const home = yield* HostProcess.HomeDirectory;
  if (!URL.canParse(input.address)) return null;
  const url = new URL(input.address);
  const host = url.hostname.replace(/^\[|\]$/g, "");
  const destination = url.username ? `${decodeURIComponent(url.username)}@${host}` : host;
  // Git also starts the configured command through a shell.
  const resolved = yield* read(
    "sh",
    [
      "-c",
      `${input.command} "$@"`,
      "ssh",
      "-G",
      ...(url.port && url.port !== "22" ? ["-p", url.port] : []),
      "--",
      destination,
    ],
    input.cwd,
    env,
  );
  if (resolved?.exitCode !== 0) return null;
  const options = resolved.stdout.split(/\r?\n/).map((line) => {
    const end = line.indexOf(" ");
    return [line.slice(0, end), line.slice(end + 1)] as const;
  });
  const option = (name: string) => options.find(([key]) => key === name)?.[1];
  if ((option("pkcs11provider") ?? "none") !== "none") return null;

  const tokens: Record<string, string | undefined> = {
    "%%": "%",
    "%d": home,
    "%h": option("hostname"),
    "%r": option("user"),
  };
  const expand = (value: string) => {
    let known = true;
    const expanded = value.replace(/^~(?=\/)/, home).replace(/%.|\$\{[^}]*\}/g, (token) => {
      const replacement = token.startsWith("%") ? tokens[token] : env[token.slice(2, -1)];
      if (replacement === undefined) known = false;
      return replacement ?? "";
    });
    return known ? NodePath.resolve(input.cwd, expanded) : null;
  };

  const files: Array<string | null> = [];
  for (const [key, value] of options) {
    if ((key !== "identityfile" && key !== "certificatefile") || value === "none") continue;
    const file = expand(value);
    if (file === null) return null;
    for (const suffix of ["", ".pub", "-cert.pub"]) files.push(yield* fileVersion(file + suffix));
  }

  const configured = option("identityagent") ?? "SSH_AUTH_SOCK";
  const socket =
    configured === "none"
      ? undefined
      : configured === "SSH_AUTH_SOCK"
        ? env.SSH_AUTH_SOCK
        : /^\$\w+$/.test(configured)
          ? env[configured.slice(1)]
          : expand(configured);
  if (socket === null) return null;
  let agentKeys = "";
  if (socket) {
    // Prints public keys only. A failure code means an agent without keys or no agent.
    const listed = yield* read("ssh-add", ["-L"], input.cwd, { ...env, SSH_AUTH_SOCK: socket });
    if (listed === null) return null;
    if (listed.exitCode === 0) agentKeys = listed.stdout;
  }
  return yield* fingerprint(input.address, [resolved.stdout, files, agentKeys]);
});
