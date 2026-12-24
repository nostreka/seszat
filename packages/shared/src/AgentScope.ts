import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Scope from "effect/Scope";

export interface AgentProcess {
  readonly agent: string;
  readonly threadId?: string | undefined;
  readonly registeredAt: number;
}

export interface AgentScopeShape {
  /** On macOS the native monitor can only identify an agent tree by its live root PID. */
  readonly processes?: {
    readonly roots: ReadonlyMap<number, AgentProcess>;
    readonly register: (pid: number, agent: string, threadId?: string) => () => void;
  };
  readonly wrap: (input: {
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly name: string;
    readonly threadId?: string | undefined;
    readonly env?: NodeJS.ProcessEnv | undefined;
    /** The thread's temporary directory, for a command that `runAs` starts as another user. */
    readonly tempDir?: string | undefined;
    /** Terminals may survive restarts; agents must remain eligible for orphan cleanup. */
    readonly survivesRestart?: boolean | undefined;
    /**
     * Keep a shared process running after a tool OOM when supported.
     * Falls back to ordinary scope behavior on older systemd.
     */
    readonly shared?: boolean | undefined;
  }) => Effect.Effect<AgentScopeCommand>;
  readonly oomKilled: (threadId: string) => Effect.Effect<boolean>;
  /**
   * Reaps processes left after the owning agent exits, including setsid
   * descendants outside its process group. Preserves systemd OOM diagnosis.
   */
  readonly stop: (unit: string) => Effect.Effect<void>;
  /**
   * Windows has no scope to launch into: once the agent is running, this puts it in a job
   * object that `stop` ends, so background work whose shell has exited ends with it.
   * Elsewhere the scope already holds the agent.
   */
  readonly hold: (unit: string, pid: number) => Effect.Effect<void>;
  /** Windows only: the processes in the unit's job, including workers whose shell has exited. */
  readonly windowsJobPids?: (unit: string) => ReadonlyArray<number>;
  /**
   * SIGKILLs every process in the thread's own scope, which works even while
   * the kernel throttles them. Shared scopes serve other threads and are never
   * killed here. Succeeds with whether a scope was killed.
   */
  readonly kill: (threadId: string) => Effect.Effect<boolean>;
  /**
   * Where agents' memory can be read: the cgroup of the agents slice and of each
   * live agent scope, with the thread that owns it. Undefined without scopes.
   */
  readonly controlGroups: Effect.Effect<AgentControlGroups | undefined>;
  /**
   * Forgets the thread's scope. The session manager calls it before it opens
   * a provider session, so a scope only answers for the session that launched
   * it, even when the next session runs without one (Cursor, OpenCode).
   */
  readonly clear: (threadId: string) => Effect.Effect<void>;
  /**
   * Names the Linux user a thread's agents run as when its owner is someone other than the
   * server's own user, or undefined for the server's. The session manager sets it before it
   * opens a provider session; `wrap` then starts that thread's commands as the user.
   */
  readonly runAs: (threadId: string, user: string | undefined) => Effect.Effect<void>;
  /** The user `runAs` named for the thread. */
  readonly runsAs: (threadId: string) => string | undefined;
}

export function trackAgentProcess(
  { processes }: AgentScopeShape,
  scope: Scope.Scope,
  pid: number,
  agent: string,
  threadId?: string,
) {
  if (!processes) return Effect.void;
  return Effect.uninterruptible(
    Effect.sync(() => processes.register(pid, agent, threadId)).pipe(
      Effect.flatMap((unregister) => Scope.addFinalizer(scope, Effect.sync(unregister))),
    ),
  );
}

export interface AgentControlGroups {
  /** Relative to the cgroup root, such as `/user.slice/.../app-seszat-agents.slice`. */
  readonly slice: string;
  readonly scopes: ReadonlyArray<{
    readonly path: string;
    /** Undefined for a process several threads share. */
    readonly threadId: string | undefined;
    /** What launched it, such as `claude` or `codex`. */
    readonly agent: string;
  }>;
}

export interface AgentScopeCommand {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  /** The systemd scope the command runs in, or the Windows job it is held in, for `stop`. */
  readonly unit?: string | undefined;
  /** The POSIX shell that runs the launch script; hosts without /bin/sh resolve another. */
  readonly shell?: string | undefined;
}

export const AgentScope = Context.Reference<AgentScopeShape>("@seszat/shared/AgentScope", {
  defaultValue: () => ({
    wrap: ({ command, args }) => Effect.succeed({ command, args }),
    oomKilled: () => Effect.succeed(false),
    stop: () => Effect.void,
    hold: () => Effect.void,
    kill: () => Effect.succeed(false),
    controlGroups: Effect.undefined,
    clear: () => Effect.void,
    runAs: () => Effect.void,
    runsAs: () => undefined,
  }),
});

export const AgentScopeThreadId = Context.Reference<string | undefined>(
  "@seszat/shared/AgentScope/ThreadId",
  { defaultValue: () => undefined },
);

// Above the user manager's default (200) so agents die before the session, but close
// to it: jobs agents detach with `systemd-run --user` get that default, so a detached
// job using most of memory dies before an agent does.
export const AGENT_OOM_SCORE_ADJ = 300;

export const RAISE_OOM_SCORE_LINE = `{ echo ${AGENT_OOM_SCORE_ADJ} >/proc/self/oom_score_adj; } 2>/dev/null`;

const LAUNCH_SCRIPT = [RAISE_OOM_SCORE_LINE, 'exec "$@"'].join("\n");

// systemd-run needs XDG_RUNTIME_DIR to reach this user's manager.
const SCOPED_LAUNCH_SCRIPT = [
  RAISE_OOM_SCORE_LINE,
  ': "${XDG_RUNTIME_DIR:=$1}"',
  "export XDG_RUNTIME_DIR",
  "shift",
  'exec "$@"',
].join("\n");

export interface AgentSystemdScope {
  readonly systemdRun: string;
  readonly slice: string;
  readonly unit: string;
  readonly runtimeDir: string;
  readonly options: ReadonlyArray<string>;
}

const DEFAULT_SHELL = "/bin/sh";

const quoteShell = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;

/** An executable file for launchers that take a path, not a command line, such as Playwright. */
export function agentScopeLauncherScript(launch: AgentScopeCommand): string {
  const command = [launch.command, ...launch.args].map(quoteShell).join(" ");
  const shell = launch.shell ?? DEFAULT_SHELL;
  const interpreter = shell.startsWith("/") && !/[\s\0]/.test(shell) ? shell : DEFAULT_SHELL;
  return `#!${interpreter}\nexec ${command} "$@"\n`;
}

/** Exec at every step preserves the agent PID, stdio, and signals; systemd-run places it and descendants in the scope. */
export function agentScopeCommand(input: {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly scope?: AgentSystemdScope | undefined;
  readonly shell?: string | undefined;
}): AgentScopeCommand {
  const { command, args, scope, shell = DEFAULT_SHELL } = input;
  if (scope === undefined) {
    return { command: shell, args: ["-c", LAUNCH_SCRIPT, "t3-agent", command, ...args], shell };
  }
  return {
    command: shell,
    args: [
      "-c",
      SCOPED_LAUNCH_SCRIPT,
      "t3-agent",
      scope.runtimeDir,
      scope.systemdRun,
      "--user",
      "--scope",
      "--quiet",
      // systemd < 250 forks pkttyagent when stdin is a tty, and it stays as the command's child.
      "--no-ask-password",
      `--slice=${scope.slice}`,
      `--unit=${scope.unit}`,
      ...scope.options,
      "--",
      command,
      ...args,
    ],
    shell,
  };
}

/**
 * The host's entry point for commands Seszat starts as another Linux user. It runs as that
 * user, loads their own agent environment and executes the command it is given, found on
 * their PATH. The host allows the server's user to run it through sudo without a password.
 */
export const RUN_AS_LAUNCHER = "/usr/local/libexec/seszat-run-as";

// What Seszat sets for one session. Everything else, such as HOME, PATH and credentials,
// is the other user's own: sudo starts from an empty environment and the launcher fills it.
const RUN_AS_ENVIRONMENT = /^(SESZAT$|SESZAT_|CLAUDE_CODE_|CLAUDE_AGENT_SDK_|MCP_)/;
const RUN_AS_SECRET = /TOKEN|KEY|SECRET|PASSWORD|CREDENTIAL/;

export const TEMP_DIRECTORY_VARIABLES = ["TMPDIR", "TMP", "TEMP"] as const;

/** Every name tools look up their temporary directory by, set to `directory`. */
export const tempDirectoryEnvironment = (directory: string): Record<string, string> =>
  Object.fromEntries(TEMP_DIRECTORY_VARIABLES.map((name) => [name, directory]));

/** The same command, started as `user` with only Seszat's session variables carried over. */
export function runAsCommand(input: {
  readonly sudo: string;
  readonly user: string;
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly env: NodeJS.ProcessEnv;
  readonly tempDir?: string | undefined;
}): { readonly command: string; readonly args: ReadonlyArray<string> } {
  const kept = Object.keys(input.env)
    .filter(
      (name) =>
        input.env[name] !== undefined && RUN_AS_ENVIRONMENT.test(name) && !RUN_AS_SECRET.test(name),
    )
    .sort();
  return {
    command: input.sudo,
    args: [
      "--non-interactive",
      ...(kept.length === 0 ? [] : [`--preserve-env=${kept.join(",")}`]),
      `--user=${input.user}`,
      "--",
      RUN_AS_LAUNCHER,
      // glibc drops TMPDIR when it loads a setuid program such as sudo, so set it afterwards.
      ...(input.tempDir === undefined
        ? []
        : [
            "env",
            ...Object.entries(tempDirectoryEnvironment(input.tempDir)).map(
              ([name, value]) => `${name}=${value}`,
            ),
          ]),
      input.command,
      ...input.args,
    ],
  };
}
