import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { ThreadId } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ManagedPnpmStore from "./ManagedPnpmStore.ts";

const thread = { id: ThreadId.make("thread:pnpm-store") };

type Location = { readonly cwd: string; readonly role: "working" | "reference" };

const withStore = <A, E>(
  test: (input: {
    readonly store: ManagedPnpmStore.ManagedPnpmStore["Service"];
    readonly fs: FileSystem.FileSystem;
    readonly path: Path.Path;
    readonly config: ServerConfig.ServerConfig["Service"];
    readonly locations: Array<Location>;
    readonly makeCheckout: (
      relative: string,
      files?: Readonly<Record<string, string>>,
    ) => Effect.Effect<string>;
  }) => Effect.Effect<A, E>,
  options: { readonly umask?: number; readonly environment?: NodeJS.ProcessEnv } = {},
) => {
  const locations: Array<Location> = [];
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig.ServerConfig;
    return yield* test({
      store: yield* ManagedPnpmStore.ManagedPnpmStore,
      fs,
      path,
      config,
      locations,
      makeCheckout: (relative, files = {}) =>
        Effect.gen(function* () {
          const checkout = path.join(config.baseDir, relative);
          yield* fs.makeDirectory(checkout, { recursive: true });
          for (const [name, content] of Object.entries(files)) {
            yield* fs.makeDirectory(path.dirname(path.join(checkout, name)), { recursive: true });
            yield* fs.writeFileString(path.join(checkout, name), content);
          }
          return checkout;
        }).pipe(Effect.orDie),
    });
  }).pipe(
    Effect.provide(
      ManagedPnpmStore.layer.pipe(
        Layer.provide(ServerSettings.layerTest({})),
        Layer.provide(
          Layer.mock(ConversationLocationStore)({ roots: () => Effect.sync(() => [...locations]) }),
        ),
        Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "pnpm-store-" })),
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
    Effect.provideService(HostProcess.Umask, options.umask ?? 0o077),
    Effect.provideService(HostProcess.Environment, options.environment ?? {}),
    Effect.scoped,
  );
};

const installedFrom = (store: string) => ({
  "node_modules/.modules.yaml": JSON.stringify({ storeDir: `${store}/v11` }),
});

for (const umask of [0o077, 0o002]) {
  it.effect(`gives managed worktrees one private store for umask ${umask.toString(8)}`, () =>
    withStore(
      ({ store, fs, path, config, makeCheckout }) =>
        Effect.gen(function* () {
          const first = yield* store.forThread({
            thread,
            cwd: yield* makeCheckout("worktrees/app/one"),
          });
          const second = yield* store.forThread({
            thread,
            cwd: yield* makeCheckout("worktrees/prepared/two"),
          });
          const directory = first.pnpm_config_store_dir!;
          assert.deepEqual(second, first);
          assert.equal(path.dirname(directory), config.worktreesDir);
          assert.isTrue(directory.endsWith(umask === 0o077 ? "-077" : "-002"));
          assert.equal((yield* fs.stat(directory)).mode & 0o777, 0o700);
        }),
      { umask },
    ),
  );
}

it.effect("gives setup and the agent the same answer when the user's checkout is attached", () =>
  withStore(({ store, locations, makeCheckout }) =>
    Effect.gen(function* () {
      const own = yield* makeCheckout("projects/app");
      const scratch = yield* makeCheckout("scratch/thread");
      const prepared = yield* makeCheckout("worktrees/prepared/one");
      assert.deepEqual(yield* store.forThread({ thread, cwd: own }), {});
      assert.deepEqual(yield* store.forThread({ thread, cwd: own, checkout: prepared }), {});

      // Reading a checkout does not install into it.
      locations.push({ cwd: own, role: "reference" });
      const agent = yield* store.forThread({ thread, cwd: scratch });
      assert.isDefined(agent.pnpm_config_store_dir);
      assert.deepEqual(yield* store.forThread({ thread, cwd: scratch, checkout: prepared }), agent);

      locations.push({ cwd: own, role: "working" });
      assert.deepEqual(yield* store.forThread({ thread, cwd: scratch, checkout: prepared }), {});
    }),
  ),
);

it.effect("keeps the store a project, the user or an earlier install chose", () =>
  withStore(({ store, makeCheckout }) =>
    Effect.gen(function* () {
      const chosen = yield* makeCheckout("worktrees/app/chosen", {
        "pnpm-workspace.yaml": "storeDir: ../store\n",
      });
      const installed = yield* makeCheckout(
        "worktrees/app/installed",
        installedFrom("/home/user/.local/share/pnpm/store"),
      );
      const plain = yield* makeCheckout("worktrees/app/plain", {
        "pnpm-workspace.yaml": "packages:\n  - apps/*\n",
      });
      assert.deepEqual(yield* store.forThread({ thread, cwd: chosen }), {});
      assert.deepEqual(yield* store.forThread({ thread, cwd: installed }), {});
      assert.isDefined((yield* store.forThread({ thread, cwd: plain })).pnpm_config_store_dir);
    }),
  ).pipe(
    Effect.andThen(
      withStore(
        ({ store, makeCheckout }) =>
          Effect.gen(function* () {
            const checkout = yield* makeCheckout("worktrees/app/one");
            assert.deepEqual(yield* store.forThread({ thread, cwd: checkout }), {});
          }),
        { environment: { PNPM_CONFIG_STORE_DIR: "/data/pnpm" } },
      ),
    ),
  ),
);

it.effect("follows the store a worktree was installed from after the umask changed", () =>
  withStore(
    ({ store, path, config, makeCheckout }) =>
      Effect.gen(function* () {
        const fresh = yield* makeCheckout("worktrees/app/fresh");
        const current = (yield* store.forThread({ thread, cwd: fresh })).pnpm_config_store_dir!;
        const earlier = path.join(
          config.worktreesDir,
          path.basename(current).replace(/-002$/, "-077"),
        );
        const installed = yield* makeCheckout("worktrees/app/installed", installedFrom(earlier));
        const expected = { pnpm_config_store_dir: earlier };
        assert.deepEqual(yield* store.forThread({ thread, cwd: installed }), expected);
        assert.deepEqual(yield* store.forInstalled(installed), expected);
        assert.deepEqual(yield* store.forInstalled(fresh), {});
      }),
    { umask: 0o002 },
  ),
);

it.effect("refuses a store that others can write to or that points elsewhere", () =>
  withStore(({ store, fs, makeCheckout }) =>
    Effect.gen(function* () {
      const cwd = yield* makeCheckout("worktrees/app/one");
      const elsewhere = yield* makeCheckout("elsewhere");
      const directory = (yield* store.forThread({ thread, cwd })).pnpm_config_store_dir!;
      yield* fs.chmod(directory, 0o777);
      assert.deepEqual(yield* store.forThread({ thread, cwd }), {});
      yield* fs.remove(directory, { recursive: true });
      yield* fs.symlink(elsewhere, directory);
      assert.deepEqual(yield* store.forThread({ thread, cwd }), {});
    }),
  ),
);
