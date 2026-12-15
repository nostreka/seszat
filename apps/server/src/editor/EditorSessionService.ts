// Each conversation and location owns its Neovim PTY and socket; sharing them would
// let another conversation drive its editor. Filenames stay argv entries, never shell or Vimscript.
// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto has no incremental digest.
import * as NodeCrypto from "node:crypto";
import * as NodeOS from "node:os";
import * as NodeProcess from "node:process";

import * as HostProcess from "@seszat/shared/HostProcess";
import * as KeyedLock from "@seszat/shared/KeyedLock";
import { resolveCommandPath } from "@seszat/shared/shell";
import {
  EditorSessionBusyError,
  EditorSessionLocationError,
  EditorSessionTargetError,
  EditorSessionUnavailableError,
  editorSessionTerminalId,
  type EditorSessionOpenInput,
  type EditorSessionOpenResult,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

import * as ServerConfig from "../config.ts";
import { TerminalManager } from "../terminal/Manager.ts";
import type { TerminalError } from "@seszat/contracts";

const NVIM_COMMAND = "nvim";

/**
 * A stale socket answers nothing but can still accept a connection, so the
 * probe is bounded. Well under a click's patience, well over a local round trip.
 */
const REMOTE_TIMEOUT_MS = 1_500;

export type EditorSessionOpenError =
  | EditorSessionUnavailableError
  | EditorSessionTargetError
  | EditorSessionBusyError
  | EditorSessionLocationError
  | TerminalError;

export class EditorSessionService extends Context.Service<
  EditorSessionService,
  {
    readonly openFile: (
      input: EditorSessionOpenInput,
    ) => Effect.Effect<EditorSessionOpenResult, EditorSessionOpenError>;
  }
>()("@seszat/server/editor/EditorSessionService") {}

const shortDigest = (...parts: ReadonlyArray<string>): string =>
  NodeCrypto.createHash("sha256").update(parts.join("\u0000"), "utf8").digest("hex").slice(0, 16);

// Namespace sockets by runtime and session owner to isolate servers and conversations.
// Digests keep the path under the roughly 108-byte Unix socket limit.
const socketPathFor = (
  path: Path.Path,
  input: { readonly stateDir: string; readonly threadId: string; readonly terminalId: string },
): string =>
  path.join(
    NodeProcess.env.XDG_RUNTIME_DIR ?? NodeOS.tmpdir(),
    `seszat-nvim-${shortDigest(input.stateDir)}`,
    `${shortDigest(input.threadId, input.terminalId)}.sock`,
  );

const make = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const terminals = yield* TerminalManager;
  const { stateDir } = yield* ServerConfig.ServerConfig;

  // One open at a time per session. Two rapid first clicks would otherwise both
  // find no editor and both launch one, the second landing on the first's socket.
  const openLocks = yield* KeyedLock.make<string>();

  let cachedExecutable: {
    readonly pathEnv: string | undefined;
    readonly executable: string;
  } | null = null;
  const resolveNvimExecutable = Effect.fn("editorSession.resolveExecutable")(function* (
    forceRefresh = false,
  ) {
    const env = yield* HostProcess.Environment;
    const pathEnv = env.PATH ?? env.Path ?? env.path;
    if (!forceRefresh && cachedExecutable !== null && cachedExecutable.pathEnv === pathEnv) {
      return { executable: cachedExecutable.executable, fromCache: true as const };
    }
    const executable = yield* resolveCommandPath(NVIM_COMMAND);
    if (executable === null) {
      cachedExecutable = null;
      return null;
    }
    cachedExecutable = { pathEnv, executable };
    return { executable, fromCache: false as const };
  });

  /**
   * Resolve the click target inside its location. A path that escapes the
   * location, or no longer exists, is reported rather than opened: the caller
   * keeps the recorded view instead of editing some other checkout's file.
   */
  const resolveTarget = Effect.fn("editorSession.resolveTarget")(function* (
    input: EditorSessionOpenInput,
  ) {
    const root = path.resolve(input.cwd);
    const absolute = path.resolve(root, input.relativePath);
    const relative = path.relative(root, absolute);
    if (relative === "" || relative.startsWith("..") || path.isAbsolute(relative)) {
      return yield* new EditorSessionTargetError({
        reason: "outside-location",
        cwd: input.cwd,
        relativePath: input.relativePath,
      });
    }

    const stat = yield* fileSystem
      .stat(absolute)
      .pipe(Effect.catchTags({ PlatformError: () => Effect.succeed(null) }));
    if (stat === null) {
      return yield* new EditorSessionTargetError({
        reason: "missing",
        cwd: input.cwd,
        relativePath: input.relativePath,
      });
    }
    if (stat.type !== "File") {
      return yield* new EditorSessionTargetError({
        reason: "not-a-file",
        cwd: input.cwd,
        relativePath: input.relativePath,
      });
    }
    return absolute;
  });

  const runNvimClient = (executable: string, args: ReadonlyArray<string>) =>
    spawner
      .exitCode(
        ChildProcess.make(executable, [...args], {
          stdin: "ignore",
          stdout: "ignore",
          stderr: "ignore",
        }),
      )
      .pipe(
        Effect.timeoutOption(REMOTE_TIMEOUT_MS),
        Effect.map((exitCode) => exitCode._tag === "Some" && exitCode.value === 0),
        Effect.catchCause(() => Effect.succeed(false)),
      );

  /**
   * Navigate a running editor. `--remote` takes the file as an argument; the
   * installed help states `--remote +{cmd}` is unsupported, so the line is a
   * separate expression carrying nothing but a validated integer.
   */
  const navigateExistingSession = Effect.fn("editorSession.navigate")(function* (
    executable: string,
    socket: string,
    absolutePath: string,
    line: number | undefined,
  ) {
    const opened = yield* runNvimClient(executable, ["--server", socket, "--remote", absolutePath]);
    if (!opened) return false;
    if (line !== undefined) {
      yield* runNvimClient(executable, [
        "--server",
        socket,
        "--remote-expr",
        `cursor(${Math.trunc(line)},1)`,
      ]);
    }
    return true;
  });

  const openFileInContext = Effect.fn("editorSession.openFile")(function* (
    input: EditorSessionOpenInput,
  ) {
    if (NodeProcess.platform === "win32") {
      // The PTY's own shell resolution and nvim's socket semantics differ enough
      // on Windows that claiming support without exercising it would be a lie.
      return yield* new EditorSessionUnavailableError({ reason: "unsupported-platform" });
    }

    const resolved = yield* resolveNvimExecutable();
    if (resolved === null) {
      return yield* new EditorSessionUnavailableError({
        reason: "not-installed",
        command: NVIM_COMMAND,
      });
    }
    let executable = resolved.executable;

    // `cwd` is the directory the RPC boundary verified against this
    // conversation's attached locations; see `resolveEditorLocationCwd`.
    const cwd = input.cwd;
    const absolutePath = yield* resolveTarget(input);
    const terminalId = editorSessionTerminalId({
      ...(input.locationId === undefined ? {} : { locationId: input.locationId }),
      cwd,
    });
    const socket = socketPathFor(path, {
      stateDir,
      threadId: input.threadId,
      terminalId,
    });

    const socketExists = yield* fileSystem.exists(socket).pipe(Effect.orElseSucceed(() => false));
    let reused = socketExists
      ? yield* navigateExistingSession(executable, socket, absolutePath, input.line)
      : false;
    if (
      socketExists &&
      !reused &&
      resolved.fromCache &&
      !(yield* fileSystem.exists(executable).pipe(Effect.orElseSucceed(() => false)))
    ) {
      const refreshed = yield* resolveNvimExecutable(true);
      if (refreshed === null) {
        return yield* new EditorSessionUnavailableError({
          reason: "not-installed",
          command: NVIM_COMMAND,
        });
      }
      if (refreshed.executable !== executable) {
        executable = refreshed.executable;
        reused = yield* navigateExistingSession(executable, socket, absolutePath, input.line);
      }
    }
    if (reused) {
      return {
        terminalId,
        outcome: "reused" as const,
        cwd,
        relativePath: input.relativePath,
      };
    }

    // A busy editor can miss the probe while holding unsaved buffers. If its PTY
    // is still running, leave its socket alone instead of launching over it.
    const owned = yield* terminals.status({ threadId: input.threadId, terminalId });
    if (owned !== null && owned.status === "running") {
      return yield* new EditorSessionBusyError({ terminalId, cwd });
    }

    // No editor of ours is running, so a leftover socket file is stale and
    // would otherwise block --listen.
    yield* fileSystem
      .makeDirectory(path.dirname(socket), { recursive: true })
      .pipe(Effect.ignoreCause);
    if (socketExists) {
      yield* fileSystem.remove(socket).pipe(Effect.ignoreCause);
    }

    const openTerminal = (bin: string) =>
      terminals.open({
        threadId: input.threadId,
        terminalId,
        cwd,
        ...(input.worktreePath === undefined ? {} : { worktreePath: input.worktreePath }),
        commandArgv: [
          bin,
          "--listen",
          socket,
          ...(input.line === undefined ? [] : [`+${Math.trunc(input.line)}`]),
          "--",
          absolutePath,
        ],
      });

    yield* openTerminal(executable).pipe(
      Effect.catch((error) =>
        Effect.gen(function* () {
          if (!resolved.fromCache) return yield* Effect.fail(error);
          const refreshed = yield* resolveNvimExecutable(true);
          if (refreshed === null) {
            return yield* new EditorSessionUnavailableError({
              reason: "not-installed",
              command: NVIM_COMMAND,
            });
          }
          if (refreshed.executable === executable) {
            return yield* Effect.fail(error);
          }
          return yield* openTerminal(refreshed.executable);
        }),
      ),
    );

    return {
      terminalId,
      outcome: "launched" as const,
      cwd,
      relativePath: input.relativePath,
    };
  });

  // Platform services are resolved once here, so callers see a plain effect.
  const openFile: EditorSessionService["Service"]["openFile"] = Effect.fn(
    "editorSession.openFileWithLock",
  )(
    function* (input: EditorSessionOpenInput) {
      // The lock is keyed the same way the session is, so opens race only with
      // opens of the same editor.
      return yield* openLocks.withLock(
        `${input.threadId}\u0000${editorSessionTerminalId({
          ...(input.locationId === undefined ? {} : { locationId: input.locationId }),
          cwd: input.cwd,
        })}`,
        openFileInContext(input),
      );
    },
    Effect.provideService(FileSystem.FileSystem, fileSystem),
    Effect.provideService(Path.Path, path),
  );

  return { openFile } as const;
});

export const layer = Layer.effect(EditorSessionService)(make);
