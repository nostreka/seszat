// Standalone sweeps cannot see sessions started outside Seszat, so OS activity can veto deletion.
// Exact purges use their caller's per-session active set instead of this shared-home guard.
import * as Effect from "effect/Effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

import { collectUint8StreamText } from "@seszat/provider-core/server/collectStreamText";

export interface HomeActivity {
  readonly inUse: boolean;
  readonly detail: string;
}

const PROBE_TIMEOUT = "15 seconds";

// lsof exits 1 with no output when nothing matched; other failures cannot prove the home idle.
const LSOF_NOTHING_FOUND = 1;

export interface HomeActivityProbe {
  readonly inspect: (homePath: string, ownPids: ReadonlySet<number>) => Effect.Effect<HomeActivity>;
}

export const makeHomeActivityProbe = Effect.gen(function* () {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const inspect = Effect.fn("NativeHomeActivity.inspect")(
    function* (homePath: string, ownPids: ReadonlySet<number>) {
      if (homePath.trim().length === 0) {
        return { inUse: true, detail: "the provider home is not resolved" };
      }
      const child = yield* spawner.spawn(
        // Without -a, lsof ORs the user and directory filters and always reports this user busy.
        ChildProcess.make(
          "lsof",
          ["-t", "-a", "-u", String(process.getuid?.() ?? ""), "+D", homePath],
          { extendEnv: true },
        ),
      );
      const [output, errors, code] = yield* Effect.all(
        [
          collectUint8StreamText({ stream: child.stdout, maxBytes: 1024 * 1024 }),
          collectUint8StreamText({ stream: child.stderr, maxBytes: 64 * 1024 }),
          child.exitCode,
        ],
        { concurrency: "unbounded" },
      );
      const exitCode = Number(code);
      if (
        output.truncated ||
        output.invalidUtf8 ||
        errors.bytes > 0 ||
        output.text.split("\n").some((line) => line.trim() !== "" && !/^\d+$/.test(line.trim()))
      ) {
        return { inUse: true, detail: "the provider home inspection was incomplete or unreadable" };
      }
      const pids = output.text
        .split("\n")
        .map((line) => Number.parseInt(line.trim(), 10))
        .filter((pid) => Number.isInteger(pid) && pid > 0);

      if (exitCode !== 0 && !(exitCode === LSOF_NOTHING_FOUND && pids.length === 0)) {
        return {
          inUse: true,
          detail: `the provider home could not be inspected (lsof exited ${exitCode})`,
        };
      }
      const external = pids.filter((pid) => !ownPids.has(pid) && pid !== process.pid);
      return external.length === 0
        ? { inUse: false, detail: "no other process holds this provider home open" }
        : {
            inUse: true,
            detail: `${external.length} other process(es) hold this provider home open`,
          };
    },
    Effect.scoped,
    Effect.timeout(PROBE_TIMEOUT),
    // A probe that cannot run at all -- no lsof, no permission, too slow --
    // leaves the home unproven, and unproven means untouched.
    Effect.catchCause(() =>
      Effect.succeed({
        inUse: true,
        detail: "the provider home could not be inspected, so it is treated as in use",
      }),
    ),
  );

  const probe: HomeActivityProbe = { inspect };
  return probe;
});
