// @effect-diagnostics-next-line nodeBuiltinImport:off -- FileSystem does not expose filesystem capacity.
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { ServerConfig } from "../config.ts";
import { WorkspaceStorageReservations } from "./WorkspaceStorageReservations.ts";

const GiB = 1024 ** 3;

class AutomaticWorkStorageProbeError extends Schema.TaggedError<AutomaticWorkStorageProbeError>()(
  "AutomaticWorkStorageProbeError",
  { path: Schema.String, cause: Schema.Defect() },
) {}

export const storageBlockReason = (path: string, available: number, total: number) => {
  const required = Math.max(10 * GiB, total * 0.05);
  return available < required
    ? `Automatic work is waiting for disk space at ${path}: ${(available / GiB).toFixed(1)} GiB available; ${(required / GiB).toFixed(1)} GiB required.`
    : null;
};

export class AutomaticWorkAdmission extends Context.Service<
  AutomaticWorkAdmission,
  { readonly blockedReason: Effect.Effect<string | null> }
>()("@seszat/server/maintenance/AutomaticWorkAdmission") {}

const make = Effect.fn("AutomaticWorkAdmission.make")(function* (
  recover?: (directory: string) => Effect.Effect<void>,
) {
  const config = yield* ServerConfig;
  const blockedReason = Effect.fn("AutomaticWorkAdmission.blockedReason")(function* () {
    for (const path of new Set([config.stateDir, NodeOS.homedir()])) {
      const probe = Effect.tryPromise({
        try: async () => {
          const space = await NodeFSP.statfs(path);
          return storageBlockReason(path, space.bavail * space.bsize, space.blocks * space.bsize);
        },
        catch: (cause) => new AutomaticWorkStorageProbeError({ path, cause }),
      }).pipe(Effect.orElseSucceed(() => undefined));
      let reason = yield* probe;
      if (reason && recover) {
        yield* recover(path);
        reason = yield* probe;
      }
      if (reason === undefined)
        return `Automatic work is waiting: disk space at ${path} could not be checked.`;
      if (reason !== null) return reason;
    }
    return null;
  });
  return AutomaticWorkAdmission.of({ blockedReason: blockedReason() });
});

export const layer = Layer.effect(AutomaticWorkAdmission, make());
export const layerRecovering = Layer.effect(
  AutomaticWorkAdmission,
  WorkspaceStorageReservations.pipe(Effect.flatMap(({ recover }) => make(recover))),
);
