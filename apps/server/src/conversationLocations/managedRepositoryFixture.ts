import { execFileSync } from "node:child_process";

import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { ServerConfig } from "../config.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { makeManagedRepositoryGit } from "./ManagedRepositoryGit.ts";

export const REMOTE_URL = "ssh://git@forge.test/team/app.git";

export const git = (cwd: string, ...args: Array<string>) =>
  execFileSync(
    "git",
    ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
    { cwd, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] },
  ).trim();

/** A remote behind a stand-in `ssh`, which counts connections and can fail or act before one. */
export const makeFixture = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
  const upstream = path.join(root, "remotes", "team", "app.git");
  yield* fs.makeDirectory(upstream, { recursive: true });
  git(upstream, "init", "-q", "-b", "main");
  const ssh = path.join(root, "ssh");
  const connectionLog = path.join(root, "connections");
  yield* fs.writeFileString(connectionLog, "");
  yield* fs.writeFileString(
    ssh,
    [
      "#!/bin/sh",
      `cd '${root}' || exit 1`,
      // The resolved configuration, which OpenSSH prints without connecting.
      `case " $* " in *" -G "*) printf 'hostname forge.test\\nidentityagent none\\nidentityfile %s\\n' '${root}/key'; exit;; esac`,
      "echo x >> connections",
      'if test -f "before-$(grep -c x connections)"; then sh "before-$(grep -c x connections)"; fi',
      "if test -f failure; then cat failure >&2; exit 255; fi",
      "for last; do :; done",
      'eval "set -- $last"',
      'exec git upload-pack "remotes$2"',
      "",
    ].join("\n"),
  );
  yield* fs.chmod(ssh, 0o755);
  const globalConfig = path.join(root, "gitconfig");
  yield* fs.writeFileString(globalConfig, "");

  const commit = Effect.fnUntraced(function* (files: Record<string, string>) {
    for (const [name, content] of Object.entries(files)) {
      const file = path.join(upstream, name);
      yield* fs.makeDirectory(path.dirname(file), { recursive: true });
      yield* fs.writeFileString(file, content);
      const blob = git(upstream, "hash-object", "-w", "--no-filters", "--", name);
      git(upstream, "update-index", "--add", "--cacheinfo", `100644,${blob},${name}`);
    }
    git(upstream, "commit", "-q", "--allow-empty", "-m", "change");
    return git(upstream, "rev-parse", "HEAD");
  });

  return {
    fs,
    path,
    root,
    upstream,
    globalConfig,
    commit,
    store: path.join(root, "stores", "app"),
    view: (name: string) => path.join(root, "views", name),
    connections: fs
      .readFileString(connectionLog)
      .pipe(Effect.map((log) => log.split("\n").length - 1)),
    env: {
      ...process.env,
      GIT_CONFIG_GLOBAL: globalConfig,
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_SSH_COMMAND: ssh,
      GIT_SSH: undefined,
      GIT_SSH_VARIANT: undefined,
    } satisfies NodeJS.ProcessEnv,
    config: yield* ServerConfig,
    driver: yield* GitVcsDriver,
    managed: makeManagedRepositoryGit({ git: yield* GitVcsDriver, fs, path }),
  };
});
