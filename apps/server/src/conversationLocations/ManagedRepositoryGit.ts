import { ConversationLocationError } from "@seszat/contracts";
import { parseGitRemoteRepository } from "@seszat/shared/git";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import type * as Path from "effect/Path";

import {
  type ExecuteGitInput,
  type GitVcsDriver,
  NoGitDownloads,
  RepositoryHooks,
} from "../vcs/GitVcsDriver.ts";
import { indexChecksum } from "../vcs/checkpointCaptureIndex.ts";
import { removeEmptyDirectory } from "../vcs/removeEmptyDirectory.ts";
import {
  httpsLoginFingerprint,
  isOpenSshWrapper,
  sshLoginFingerprint,
} from "./gitLoginFingerprint.ts";

const REMOTE = "origin";
const COMMIT_ID = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/;
const MAX_LISTING_BYTES = 128 * 1024 * 1024;
// Longer than an operating system's own connection timeout, whose diagnostic names the outage.
const REMOTE_HEAD_TIMEOUT_MS = 150_000;

/** The store's own configuration, which outranks the user's global settings in it and its views. */
const STORE_CONFIG: ReadonlyArray<readonly [key: string, value: string]> = [
  ["seszat.managedstore", "true"],
  ["core.hookspath", "/dev/null"],
  ["core.fsmonitor", "false"],
  ["core.sparsecheckout", "false"],
  ["submodule.recurse", "false"],
  ["fetch.recursesubmodules", "false"],
  ["protocol.allow", "never"],
  ["protocol.https.allow", "always"],
  ["protocol.ssh.allow", "always"],
  // Also stops an HTTPS redirect from continuing without TLS.
  ["protocol.http.allow", "never"],
];
const FETCH_ADDRESS_KEY = "seszat.fetchaddress";

/**
 * Views hold files exactly as committed. Conversions and filters depend on the host, can download
 * (Git LFS), and can make a fresh checkout look modified.
 */
const STORE_ATTRIBUTES = "* -text !filter !ident !working-tree-encoding\n";

// A stalled HTTPS transfer ends with a diagnostic instead of hanging.
const NETWORK_CONFIG = ["-c", "http.lowSpeedLimit=1", "-c", "http.lowSpeedTime=60"];
const NETWORK_ENV = {
  GIT_TERMINAL_PROMPT: "0",
  GCM_INTERACTIVE: "never",
  SSH_ASKPASS_REQUIRE: "never",
  // Git falls back to this desktop prompt for HTTPS as well.
  SSH_ASKPASS: "",
  // Failures are recognized by their English diagnostics.
  LC_ALL: "C",
  LANGUAGE: "C",
} satisfies NodeJS.ProcessEnv;

const DENIED =
  /permission denied|access denied|authentication failed|could not read (?:username|password)|requested URL returned error: 40[13]/i;
const UNTRUSTED_HOST =
  /host key verification failed|remote host identification has changed|^fatal: unable to access '[^'\n]*': .*(?:SSL|certificate)/im;
// Only what names a DNS, connection or timeout failure. "Could not read from remote repository"
// and dropped connections can also be a refusal.
const OFFLINE = [
  /^ssh: could not resolve hostname /im,
  /^ssh: connect to host \S+ port \d+: (?:connection refused|(?:connection|operation) timed out|no route to host|network is (?:unreachable|down)|host is down)/im,
  /^(?:connection timed out during banner exchange|timeout, server \S+ not responding|connection to \S+ port \d+ timed out)/im,
  /^fatal: unable to access '[^'\n]*': (?:could not resolve (?:host|proxy)|failed to connect to |couldn't connect to server|(?:connection|operation|resolving) timed out|operation too slow)/im,
  /^error: RPC failed; curl (?:6|7|28) /im,
];

const offlineErrors = new WeakSet<ConversationLocationError>();

/** True only for a recognized DNS, connection or timeout failure of the transport. */
export const isOfflineError = (error: ConversationLocationError): boolean =>
  offlineErrors.has(error);

const failure = (message: string) => new ConversationLocationError({ message });
const failWith = (message: string) => Effect.mapError(() => failure(message));

/** Reads Git's diagnostics without repeating them: they can carry credentials from a URL. */
function remoteFailure(stderr: string): ConversationLocationError {
  if (UNTRUSTED_HOST.test(stderr))
    return failure("The repository server's identity could not be verified.");
  if (DENIED.test(stderr)) return failure("The repository server denied access.");
  if (OFFLINE.some((pattern) => pattern.test(stderr))) {
    const error = failure("The repository server could not be reached.");
    offlineErrors.add(error);
    return error;
  }
  return failure(
    "The remote repository could not be read. It may not exist, or this host may lack access.",
  );
}

/** Where Git connects and as whom, without credentials. Null unless it is SSH or HTTPS. */
export function remoteAddress(value: string): { address: string; hasCredentials: boolean } | null {
  const repository = parseGitRemoteRepository(value);
  if (repository === null || /\p{Cc}/u.test(value)) return null;
  const at = (scheme: string, user: string, port: string) =>
    `${scheme}://${user}@${repository.host}:${port}/${repository.path}`;
  if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(value)) {
    const user = /^([^@/:]+)@/.exec(value)?.[1] ?? "";
    return { address: at("ssh", user, "22"), hasCredentials: false };
  }
  const url = new URL(value);
  const extra = url.password !== "" || url.search !== "" || url.hash !== "";
  if (url.protocol === "ssh:")
    return { address: at("ssh", url.username, url.port || "22"), hasCredentials: extra };
  if (url.protocol === "https:")
    // A token can stand in for the user name.
    return {
      address: at("https", "", url.port || "443"),
      hasCredentials: extra || url.username !== "",
    };
  return null;
}

function configText(entries: ReadonlyArray<readonly [string, string]>): string {
  return entries
    .map(([key, value]) => {
      const [section, ...rest] = key.split(".");
      const name = rest.pop();
      const subsection = rest.length === 0 ? "" : ` "${rest.join(".")}"`;
      return `[${section}${subsection}]\n\t${name} = "${value.replace(/[\\"]/g, "\\$&")}"\n`;
    })
    .join("");
}

/**
 * Git operations behind clean repository references: a private store without files of its own, and
 * detached views of single commits. The caller serializes work per store and checks disk space.
 */
export function makeManagedRepositoryGit({
  git,
  fs,
  path,
}: {
  readonly git: GitVcsDriver["Service"];
  readonly fs: FileSystem.FileSystem;
  readonly path: Path.Path;
}) {
  const run = (
    cwd: string,
    args: ReadonlyArray<string>,
    options?: Pick<ExecuteGitInput, "env" | "stdin" | "timeoutMs" | "maxOutputBytes">,
  ) =>
    git
      .execute({
        operation: "ManagedRepositoryGit",
        cwd,
        args,
        allowNonZeroExit: true,
        ...options,
      })
      .pipe(
        Effect.provideService(RepositoryHooks, { _tag: "none" }),
        failWith("Git did not complete the operation on this repository."),
      );

  // Named explicitly, so a damaged store never resolves to a repository around it.
  const storeArgs = (store: string) => ["--git-dir", path.join(store, ".git")];

  const isSymlink = (target: string) => fs.readLink(target).pipe(Effect.isSuccess);
  const isPlain = Effect.fnUntraced(function* (target: string, type: "Directory" | "File") {
    if (yield* isSymlink(target)) return false;
    const info = yield* fs.stat(target).pipe(Effect.option);
    return Option.isSome(info) && info.value.type === type;
  });

  const requireCommitId = (commitSha: string) =>
    COMMIT_ID.test(commitSha)
      ? Effect.void
      : Effect.fail(failure("A repository read needs a full commit ID."));

  const readCommit = Effect.fnUntraced(function* (cwd: string, revision: string) {
    const result = yield* run(cwd, ["rev-parse", "--verify", "--quiet", revision]);
    return result.exitCode === 0 ? result.stdout.trim() : null;
  });

  /** Whether everything the commit needs is here, trusting what existing refs already reach. */
  const isComplete = (cwd: string, commitSha: string) =>
    run(cwd, ["rev-list", "--objects", "--quiet", commitSha, "--not", "--all"], {
      timeoutMs: 120_000,
    }).pipe(
      Effect.provideService(NoGitDownloads, true),
      Effect.map((result) => result.exitCode === 0),
    );

  /** The URL after the user's `url.<base>.insteadOf` rules. It can carry credentials from them. */
  const fetchRemote = Effect.fnUntraced(function* (store: string, remote?: string) {
    // --get-url expands insteadOf without contacting the server or requiring an existing clone.
    const result = yield* run(
      store,
      remote
        ? ["ls-remote", "--get-url", "--", remote]
        : [...storeArgs(store), "remote", "get-url", "--all", REMOTE],
    );
    const [url, ...others] = result.stdout.replace(/\r?\n$/, "").split("\n");
    const effective =
      result.exitCode === 0 && url && others.length === 0 ? remoteAddress(url) : null;
    if (effective === null)
      return yield* failure(
        "Git on this host does not fetch this repository from a single SSH or HTTPS address.",
      );
    return { url: url!, address: effective.address };
  });
  const fetchAddress = (store: string) =>
    fetchRemote(store).pipe(Effect.map((remote) => remote.address));

  const createStore = Effect.fnUntraced(function* (cwd: string, remoteUrl: string) {
    const parent = path.dirname(cwd);
    yield* fs.makeDirectory(parent, { recursive: true, mode: 0o700 });
    // Built aside and renamed, so an interrupted attempt never looks like a store.
    const staging = path.join(
      yield* fs.makeTempDirectoryScoped({ directory: parent, prefix: ".creating-" }),
      "store",
    );
    yield* fs.makeDirectory(staging, { mode: 0o700 });
    const initialized = yield* run(staging, ["init", "--quiet", "--template=", "--", staging], {
      env: { GIT_DEFAULT_HASH: "sha1", GIT_DEFAULT_REF_FORMAT: "files" },
    });
    if (initialized.exitCode !== 0)
      return yield* failure("Git could not create a private copy of this repository.");
    const config = path.join(staging, ".git", "config");
    yield* fs.writeFileString(
      config,
      configText([
        ...STORE_CONFIG,
        [`remote.${REMOTE}.url`, remoteUrl],
        [`remote.${REMOTE}.fetch`, `+refs/heads/*:refs/remotes/${REMOTE}/*`],
      ]),
      { flag: "a" },
    );
    yield* fs.makeDirectory(path.join(staging, ".git", "info"), { recursive: true });
    yield* fs.writeFileString(path.join(staging, ".git", "info", "attributes"), STORE_ATTRIBUTES);
    const address = yield* fetchAddress(staging);
    yield* fs.writeFileString(config, configText([[FETCH_ADDRESS_KEY, address]]), { flag: "a" });
    yield* fs.rename(staging, cwd);
  }, Effect.scoped);

  const verifyStore = Effect.fnUntraced(function* (cwd: string, address: string) {
    const gitDirectory = path.join(cwd, ".git");
    const invalid = failure(
      `The private repository copy at ${JSON.stringify(cwd)} is not one Seszat can use.`,
    );
    if (!(yield* isPlain(cwd, "Directory")) || !(yield* isPlain(gitDirectory, "Directory")))
      return yield* invalid;
    const info = yield* fs.stat(cwd);
    const ownUid = process.getuid?.();
    // Windows has neither owner IDs nor these permission bits.
    if (
      ownUid !== undefined &&
      ((info.mode & 0o077) !== 0 || Option.getOrUndefined(info.uid) !== ownUid)
    )
      return yield* failure(
        `The private repository copy at ${JSON.stringify(cwd)} is open to other accounts.`,
      );
    const listed = yield* run(cwd, [
      "config",
      "--file",
      path.join(gitDirectory, "config"),
      "--null",
      "--list",
    ]);
    const config = new Map(
      listed.stdout.split("\0").map((record) => {
        const end = record.indexOf("\n");
        return [record.slice(0, end), record.slice(end + 1)] as const;
      }),
    );
    const attributes = yield* fs
      .readFileString(path.join(gitDirectory, "info", "attributes"))
      .pipe(Effect.orElseSucceed(() => null));
    if (
      listed.exitCode !== 0 ||
      config.get("core.bare") !== "false" ||
      STORE_CONFIG.some(([key, value]) => config.get(key) !== value) ||
      attributes !== STORE_ATTRIBUTES ||
      (yield* fs.exists(path.join(gitDirectory, "objects", "info", "alternates")))
    )
      return yield* invalid;
    if (
      remoteAddress(config.get(`remote.${REMOTE}.url`) ?? "")?.address !== address ||
      (yield* fetchAddress(cwd)) !== config.get(FETCH_ADDRESS_KEY)
    )
      return yield* failure(
        `The private repository copy at ${JSON.stringify(cwd)} was made from a different address or Git account.`,
      );
  });

  /** Creates the store when missing, without contacting the remote, or verifies the existing one. */
  const ensureStore = Effect.fn("ManagedRepositoryGit.ensureStore")(
    function* (cwd: string, remoteUrl: string) {
      const remote = remoteAddress(remoteUrl);
      if (remote === null)
        return yield* failure("Reading a repository by name needs an SSH or HTTPS address.");
      if (remote.hasCredentials)
        return yield* failure(
          "The repository address contains credentials. Use one without them and Git's own login.",
        );
      if (!(yield* fs.exists(cwd)) && !(yield* isSymlink(cwd))) yield* createStore(cwd, remoteUrl);
      yield* verifyStore(cwd, remote.address);
    },
    Effect.catchTag("PlatformError", () =>
      Effect.fail(failure("The private repository copy could not be created or read on disk.")),
    ),
  );

  /**
   * The user's own OpenSSH, also behind a wrapper script, with bounded waits. Null for any other
   * SSH program. A shared connection could still be signed in with a key that is no longer
   * configured.
   */
  const openSshCommand = Effect.fnUntraced(function* (cwd: string) {
    const env = yield* HostProcess.Environment;
    if (env.GIT_SSH || env.GIT_SSH_VARIANT) return null;
    const configured =
      env.GIT_SSH_COMMAND || (yield* run(cwd, ["config", "--get", "core.sshCommand"])).stdout;
    const command = configured.trim() || "ssh";
    if (!/^(?:\S*\/)?ssh(?:\s|$)/.test(command) && !(yield* isOpenSshWrapper(command, cwd)))
      return null;
    return `${command} -o ControlPath=none -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=4`;
  });

  /**
   * A one-way fingerprint of the login Git on this host uses for the store's remote right now, found
   * without contacting the remote. Null when that login cannot be told apart from another.
   */
  const loginFingerprint = Effect.fn("ManagedRepositoryGit.loginFingerprint")(
    function* (store: string, remote?: string) {
      const { url, address } = yield* fetchRemote(store, remote);
      if (address.startsWith("ssh:")) {
        const command = yield* openSshCommand(store);
        return command === null
          ? null
          : yield* sshLoginFingerprint({ address, cwd: store, command });
      }
      const env = yield* HostProcess.Environment;
      const filled = yield* run(store, ["credential", "fill"], {
        // Asks the helpers only; an empty GIT_ASKPASS turns off every prompt program.
        env: { ...NETWORK_ENV, GIT_ASKPASS: "" },
        stdin: `capability[]=authtype\nurl=${url}\n\n`,
        timeoutMs: 15_000,
      });
      const httpConfig = yield* run(store, ["config", "--null", "--get-regexp", "^http\\."]);
      if (httpConfig.exitCode > 1 || httpConfig.stdoutTruncated || filled.stdoutTruncated)
        return null;
      const askPass =
        env.GIT_ASKPASS ?? (yield* run(store, ["config", "--get", "core.askPass"])).stdout.trim();
      return yield* httpsLoginFingerprint({
        address,
        credential: filled.exitCode === 0 ? filled.stdout : null,
        httpConfig: httpConfig.stdout,
        hasAskPass: askPass !== "",
      });
    },
    Effect.catch(() => Effect.succeed(null)),
  );

  const readRemoteHead = Effect.fnUntraced(function* (
    cwd: string,
    remoteName: string,
    env: NodeJS.ProcessEnv,
  ) {
    const result = yield* run(
      cwd,
      [...NETWORK_CONFIG, "ls-remote", "--symref", "--", remoteName, "HEAD"],
      { env, timeoutMs: REMOTE_HEAD_TIMEOUT_MS },
    );
    if (result.exitCode !== 0) return yield* remoteFailure(result.stderr);
    const branch = /^ref: refs\/heads\/(.+)\tHEAD$/m.exec(result.stdout)?.[1];
    const commitSha = /^([0-9a-f]+)\tHEAD$/m.exec(result.stdout)?.[1];
    if (branch === undefined || commitSha === undefined || !COMMIT_ID.test(commitSha))
      return yield* failure("The remote repository has no default branch to read.");
    const checked = yield* run(cwd, ["check-ref-format", `refs/heads/${branch}`]);
    if (checked.exitCode !== 0)
      return yield* failure("The remote repository's default branch has an invalid name.");
    return { branch, commitSha };
  });

  /**
   * Asks the remote for its default branch and makes exactly that commit available here. Moves only
   * the branch's remote-tracking ref. Works in a store and in an ordinary checkout.
   */
  const fetchDefault = Effect.fn("ManagedRepositoryGit.fetchDefault")(function* (
    cwd: string,
    remoteName: string,
  ) {
    const sshCommand = yield* openSshCommand(cwd);
    const env = {
      ...NETWORK_ENV,
      ...(sshCommand === null ? {} : { GIT_SSH_COMMAND: sshCommand }),
    };
    // The branch can move or be renamed between the answer and the fetch.
    for (let attempt = 0; attempt < 2; attempt += 1) {
      const head = yield* readRemoteHead(cwd, remoteName, env);
      const trackingRef = `refs/remotes/${remoteName}/${head.branch}`;
      const readTracked = readCommit(cwd, trackingRef);
      if (yield* isComplete(cwd, head.commitSha)) {
        const tracked = yield* readTracked;
        if (tracked === head.commitSha) return head;
        const updated = yield* run(cwd, ["update-ref", trackingRef, head.commitSha, tracked ?? ""]);
        yield* git.invalidateRefs(cwd);
        if (updated.exitCode === 0) return head;
        continue;
      }
      const fetched = yield* run(
        cwd,
        [
          ...NETWORK_CONFIG,
          "fetch",
          "--quiet",
          "--no-tags",
          "--no-write-fetch-head",
          "--no-recurse-submodules",
          // Otherwise a mirror's configured refspec would move local branches too.
          "--refmap=",
          "--",
          remoteName,
          `+refs/heads/${head.branch}:${trackingRef}`,
        ],
        { env, timeoutMs: null },
      );
      yield* git.invalidateRefs(cwd);
      if (fetched.exitCode !== 0) {
        if (/couldn't find remote ref/i.test(fetched.stderr)) continue;
        return yield* remoteFailure(fetched.stderr);
      }
      if ((yield* readTracked) === head.commitSha) return head;
    }
    return yield* failure("The remote default branch kept changing while it was read. Try again.");
  });

  /** The caller has reserved and verified this empty directory. */
  const addView = Effect.fn("ManagedRepositoryGit.addView")(function* (
    store: string,
    cwd: string,
    commitSha: string,
  ) {
    yield* requireCommitId(commitSha);
    yield* run(
      store,
      [...storeArgs(store), "worktree", "add", "--quiet", "--detach", "--", cwd, commitSha],
      { timeoutMs: null },
    ).pipe(
      Effect.provideService(NoGitDownloads, true),
      Effect.filterOrFail(
        (result) => result.exitCode === 0,
        () => failure("Git could not check out the files of this repository."),
      ),
    );
  });

  const createView = Effect.fn("ManagedRepositoryGit.createView")(function* (
    store: string,
    cwd: string,
    commitSha: string,
  ) {
    yield* requireCommitId(commitSha);
    yield* fs
      .makeDirectory(path.dirname(cwd), { recursive: true, mode: 0o700 })
      .pipe(
        Effect.andThen(fs.makeDirectory(cwd, { mode: 0o700 })),
        failWith("A new folder for this repository read could not be created."),
      );
    yield* addView(store, cwd, commitSha).pipe(
      Effect.onError(() => removeEmptyDirectory(cwd).pipe(Effect.ignore)),
    );
  });

  /** The store's registration of this view, when both sides name each other. */
  const readRegistration = Effect.fnUntraced(
    function* (store: string, cwd: string) {
      const link = path.join(cwd, ".git");
      if (!(yield* isPlain(cwd, "Directory")) || !(yield* isPlain(link, "File"))) return null;
      const target = /^gitdir: (.+?)\r?\n?$/.exec(yield* fs.readFileString(link))?.[1];
      if (target === undefined) return null;
      const admin = yield* fs.realPath(path.resolve(cwd, target));
      const registrations = yield* fs.realPath(path.join(store, ".git", "worktrees"));
      if (path.dirname(admin) !== registrations) return null;
      const back = (yield* fs.readFileString(path.join(admin, "gitdir"))).replace(/\r?\n$/, "");
      const registered = yield* fs.realPath(path.resolve(admin, back));
      if (registered !== (yield* fs.realPath(link))) return null;
      // Settings of this one worktree, such as sparse checkout, would outrank the store's.
      return (yield* fs.exists(path.join(admin, "config.worktree"))) ? null : admin;
    },
    Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(null)),
    failWith("The folder of this repository read could not be inspected."),
  );

  // Every turn inspects its views again. These answers cannot change while their key is the same:
  // a commit names its files, and an index checksum covers all entries with their flags.
  const missingLfsFiles = new Map<string, boolean>();
  const plainIndexes = new Map<
    string,
    { readonly checksum: string; readonly submodules: ReadonlyArray<string> }
  >();
  const remember = <Value>(answers: Map<string, Value>, key: string, value: Value) => {
    if (answers.size >= 512) answers.clear();
    answers.set(key, value);
  };

  const isIncomplete = Effect.fnUntraced(function* (
    view: ReadonlyArray<string>,
    cwd: string,
    commitSha: string,
    submodules: ReadonlyArray<string>,
  ) {
    for (const submodule of submodules) {
      const populated = yield* fs
        .exists(path.join(cwd, submodule, ".git"))
        .pipe(Effect.orElseSucceed(() => false));
      if (!populated) return true;
    }
    const matches = Effect.fnUntraced(function* (pattern: string, ...pathspec: Array<string>) {
      const { exitCode } = yield* run(
        cwd,
        [...view, "grep", "--quiet", "-e", pattern, commitSha, "--", ...pathspec],
        { timeoutMs: 120_000 },
      ).pipe(Effect.provideService(NoGitDownloads, true));
      if (exitCode > 1) return yield* failure("Git could not search this repository's files.");
      return exitCode === 0;
    });
    const known = missingLfsFiles.get(commitSha);
    if (known !== undefined) return known;
    // Views keep Git LFS files as pointers. Only repositories that use LFS need the full search.
    const missing =
      (yield* matches("filter=lfs", ":(top,glob)**/.gitattributes")) &&
      (yield* matches("^version https://git-lfs.github.com/spec/", ":(top)"));
    remember(missingLfsFiles, commitSha, missing);
    return missing;
  });

  /** The view's submodules, or null when an entry is marked so that status does not look at it. */
  const readIndex = Effect.fnUntraced(function* (admin: string, cwd: string) {
    const indexPath = path.join(admin, "index");
    const checksum = yield* indexChecksum(fs, indexPath);
    const known = plainIndexes.get(admin);
    if (checksum !== null && known?.checksum === checksum) return known.submodules;
    const index = yield* run(
      cwd,
      ["--git-dir", admin, "--work-tree", cwd, "ls-files", "-v", "--stage", "-z"],
      { timeoutMs: 120_000, maxOutputBytes: MAX_LISTING_BYTES },
    );
    if (index.exitCode !== 0) return null;
    const submodules: Array<string> = [];
    for (const entry of index.stdout.split("\0")) {
      if (entry === "") continue;
      if (!entry.startsWith("H ")) return null;
      if (entry.startsWith("H 160000 ")) submodules.push(entry.slice(entry.indexOf("\t") + 1));
    }
    // An index replaced during the listing would pair one's checksum with the other's entries.
    if (checksum !== null && (yield* indexChecksum(fs, indexPath)) === checksum)
      remember(plainIndexes, admin, { checksum, submodules });
    return submodules;
  });

  /**
   * `invalid`: not this store's clean detached checkout of the commit. `extra`: it is, with untracked
   * or ignored files beside it. `incomplete`: submodules or Git LFS files are missing their contents.
   */
  const inspectView = Effect.fn("ManagedRepositoryGit.inspectView")(function* (
    store: string,
    cwd: string,
    commitSha: string,
  ) {
    yield* requireCommitId(commitSha);
    const invalid = { state: "invalid", incomplete: false } as const;
    const admin = yield* readRegistration(store, cwd);
    if (admin === null) return invalid;
    const view = ["--git-dir", admin, "--work-tree", cwd];

    const status = yield* run(
      cwd,
      [
        ...view,
        "status",
        "--porcelain=v2",
        "--branch",
        "-z",
        "--untracked-files=normal",
        "--ignored",
        "--no-renames",
        "--ignore-submodules=none",
      ],
      // Private read-only views can refresh racy stat entries once instead of rehashing every turn.
      { env: { GIT_OPTIONAL_LOCKS: "1" }, timeoutMs: 120_000, maxOutputBytes: MAX_LISTING_BYTES },
    );
    const records = status.stdout.split("\0").filter((record) => record !== "");
    const extra = records.some((record) => /^[?!] /.test(record));
    if (
      status.exitCode !== 0 ||
      !records.includes(`# branch.oid ${commitSha}`) ||
      !records.includes("# branch.head (detached)") ||
      records.some((record) => !/^[#?!] /.test(record))
    )
      return invalid;

    // Status trusts entries marked skip-worktree or assume-unchanged without looking at the files.
    const submodules = yield* readIndex(admin, cwd);
    if (submodules === null) return invalid;
    return {
      state: extra ? ("extra" as const) : ("clean" as const),
      incomplete: yield* isIncomplete(view, cwd, commitSha, submodules),
    };
  });

  /**
   * Copies a commit from the store into an ordinary repository without the network. No ref names it
   * there yet, so use it before Git's own cleanup of unreachable objects.
   */
  const transferCommit = Effect.fn("ManagedRepositoryGit.transferCommit")(function* (
    store: string,
    destination: string,
    commitSha: string,
  ) {
    yield* requireCommitId(commitSha);
    if (yield* isComplete(destination, commitSha)) return;
    const fetched = yield* run(
      destination,
      [
        // Version 2 serves a commit by ID even when no ref names it.
        "-c",
        "protocol.version=2",
        "-c",
        "protocol.file.allow=always",
        "fetch",
        "--quiet",
        "--no-tags",
        "--no-write-fetch-head",
        "--no-recurse-submodules",
        "--refmap=",
        "--",
        path.join(store, ".git"),
        commitSha,
      ],
      { timeoutMs: null },
    );
    const found = yield* readCommit(destination, `${commitSha}^{commit}`);
    if (fetched.exitCode !== 0 || found !== commitSha)
      return yield* failure(
        "The commit that was read could not be copied to the working repository.",
      );
  });

  return {
    ensureStore,
    loginFingerprint,
    fetchDefault,
    addView,
    createView,
    inspectView,
    transferCommit,
  };
}
