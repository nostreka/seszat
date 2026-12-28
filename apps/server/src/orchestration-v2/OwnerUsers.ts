import { RUN_AS_LAUNCHER } from "@seszat/shared/AgentScope";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as NodeOS from "node:os";

import * as OidcAuth from "../auth/OidcAuth.ts";
import * as ProcessRunner from "../processRunner.ts";

export class OwnerUserMissingError extends Schema.TaggedError<OwnerUserMissingError>()(
  "OwnerUserMissingError",
  {
    user: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `This thread's owner works on this machine as the Linux user "${this.user}", which does not exist here. Ask the machine's owner to create it.`;
  }
}

export class OwnerFolderError extends Schema.TaggedError<OwnerFolderError>()("OwnerFolderError", {
  user: Schema.String,
  folder: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Could not create ${this.folder} as the Linux user "${this.user}". Check that this machine lets Seszat run commands as them.`;
  }
}

export interface OwnerUser {
  readonly user: string;
  readonly home: string;
}

/** Where an owner with their own Linux user keeps the folders of threads without a project. */
export const ownerScratchRoot = (owner: OwnerUser) => `${owner.home}/.local/share/seszat/scratch`;

/** `threadTempRoot` for an owner with their own Linux user, whose agents can't use the server's. */
export const ownerTempRoot = (owner: OwnerUser) => `${owner.home}/.local/share/seszat/tmp`;

// Only the folder itself is private: the parents also hold scratch folders the server reads.
const PRIVATE_FOLDER_SCRIPT =
  'mkdir -p -- "$1" && [ ! -L "$1" ] && { mkdir -m 700 -- "$2" 2>/dev/null || [ -d "$2" ]; } && [ ! -L "$2" ] && [ "$(stat -c %u:%a -- "$2")" = "$(id -u):700" ]';

// mkdir's own exit status does not tell an existing folder from a failure.
const CLAIM_FOLDER_SCRIPT =
  'mkdir -p -- "$1" && { mkdir -- "$2" 2>/dev/null || { [ -d "$2" ] && exit 17; mkdir -- "$2"; }; }';
const FOLDER_EXISTS = 17;

/**
 * The Linux user a thread owner's agents run as. Admission names it for the people who have
 * their own; everyone else, the environment owner included, runs as the server's user.
 */
export class OwnerUsers extends Context.Service<
  OwnerUsers,
  {
    /** False when admission names no one, so callers skip reading the thread. */
    readonly configured: boolean;
    /**
     * The owner's user and home; the environment owner's for an ownerless thread. Undefined
     * for the server's own user. Fails for a named user this machine does not have, so their
     * agents never fall back to the server's user.
     */
    readonly forOwner: (
      ownerSubject: string | null | undefined,
    ) => Effect.Effect<OwnerUser | undefined, OwnerUserMissingError>;
    /** Run as the owner without requiring access to the server's working directory or files. */
    readonly run: (
      owner: OwnerUser,
      input: Pick<
        ProcessRunner.ProcessRunInput,
        "command" | "args" | "stdin" | "onStdoutChunk" | "maxOutputBytes" | "outputMode" | "timeout"
      >,
    ) => Effect.Effect<ProcessRunner.ProcessRunOutput, ProcessRunner.ProcessRunError>;
    /**
     * Creates `folder` in `root` as the owner's user, so it is theirs. False when a folder of
     * that name already exists, as a non-recursive mkdir reports it.
     */
    readonly claimFolder: (
      owner: OwnerUser,
      root: string,
      folder: string,
    ) => Effect.Effect<boolean, OwnerFolderError>;
    /** Creates `folder` in `root` as the owner's user, closed to everyone else, unless it exists. */
    readonly ensurePrivateFolder: (
      owner: OwnerUser,
      root: string,
      folder: string,
    ) => Effect.Effect<void, OwnerFolderError>;
  }
>()("@seszat/server/orchestration-v2/OwnerUsers") {}

const make = Effect.fn("OwnerUsers.make")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const runner = yield* ProcessRunner.ProcessRunner;
  // Read once, like account login itself: admission changes apply on the next launch.
  const people = yield* OidcAuth.loadPeople();
  const serverUser = NodeOS.userInfo().username;
  const users = Object.fromEntries(
    Object.entries(people?.users ?? {}).filter(([, user]) => user !== serverUser),
  );
  const configured = Object.keys(users).length > 0;
  if (configured) {
    yield* Effect.logInfo("Some people's agents run as their own Linux user.", {
      users: [...new Set(Object.values(users))],
    });
  }

  const forOwner: OwnerUsers["Service"]["forOwner"] = Effect.fn("OwnerUsers.forOwner")(
    function* (ownerSubject) {
      if (people === null) return undefined;
      const user = users[ownerSubject ?? people.environmentOwnerSubject];
      if (user === undefined) return undefined;
      // Read each time: an account created after launch works without a restart.
      const entries = yield* fs
        .readFileString("/etc/passwd")
        .pipe(Effect.mapError((cause) => new OwnerUserMissingError({ user, cause })));
      const fields = entries
        .split("\n")
        .map((line) => line.split(":"))
        .find(([name]) => name === user);
      const home = fields?.[5];
      if (home === undefined || !home.startsWith("/")) {
        return yield* new OwnerUserMissingError({ user });
      }
      return { user, home };
    },
  );

  const run: OwnerUsers["Service"]["run"] = (owner, { command, args, ...options }) =>
    runner.run({
      ...options,
      command: "sudo",
      args: ["--non-interactive", `--user=${owner.user}`, "--", RUN_AS_LAUNCHER, command, ...args],
      // The server's own directory may be closed to the other user.
      cwd: "/",
    });

  const runFolderScript = (owner: OwnerUser, script: string, root: string, folder: string) =>
    run(owner, {
      command: "sh",
      args: ["-c", script, "sh", root, folder],
      timeout: "15 seconds",
    }).pipe(Effect.mapError((cause) => new OwnerFolderError({ user: owner.user, folder, cause })));

  const claimFolder: OwnerUsers["Service"]["claimFolder"] = Effect.fn("OwnerUsers.claimFolder")(
    function* (owner, root, folder) {
      const result = yield* runFolderScript(owner, CLAIM_FOLDER_SCRIPT, root, folder);
      if (result.code === 0) return true;
      if (result.code === FOLDER_EXISTS) return false;
      return yield* new OwnerFolderError({
        user: owner.user,
        folder,
        cause: result.stderr.trim() || `exit ${result.code}`,
      });
    },
  );

  const ensurePrivateFolder: OwnerUsers["Service"]["ensurePrivateFolder"] = Effect.fn(
    "OwnerUsers.ensurePrivateFolder",
  )(function* (owner, root, folder) {
    const result = yield* runFolderScript(owner, PRIVATE_FOLDER_SCRIPT, root, folder);
    if (result.code === 0) return;
    return yield* new OwnerFolderError({
      user: owner.user,
      folder,
      cause: result.stderr.trim() || `exit ${result.code}`,
    });
  });

  return OwnerUsers.of({ configured, forOwner, run, claimFolder, ensurePrivateFolder });
});

export const layer = Layer.effect(OwnerUsers, make());
