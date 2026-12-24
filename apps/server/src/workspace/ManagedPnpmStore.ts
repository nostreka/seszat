import {
  linkOriginIsFenced,
  type OrchestrationV2LinkOrigin,
  type ThreadId,
} from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import { isNetworkPath } from "@seszat/shared/path";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import { scratchFolderRoot } from "../project/ManagedProjectFolders.ts";
import * as ServerSettings from "../serverSettings.ts";
import { isFilesystemRoot, managedWorktreesDirectories } from "../worktreesDirectory.ts";

const STORE_VARIABLE = "pnpm_config_store_dir";
const STORE_PREFIX = ".pnpm-store-";

/** pnpm reads its variables in either case. */
export const isPnpmStoreVariable = (name: string) => name.toLowerCase() === STORE_VARIABLE;

/** Whether a folder directly inside a managed worktrees folder is a store, not a repository. */
export const isManagedPnpmStoreName = (name: string) => name.startsWith(STORE_PREFIX);

type StoreEnvironment = Readonly<Record<string, string>>;
const NONE: StoreEnvironment = {};

/**
 * The pnpm store managed worktrees share. It lives in the managed worktrees folder, so packages
 * can be cloned or hard linked, and is named after the OS user and umask: pnpm copies every file
 * instead of linking it when the store's modes do not match the installing process's umask.
 */
export class ManagedPnpmStore extends Context.Service<
  ManagedPnpmStore,
  {
    /**
     * What a thread's agent and setup processes add to their environment. The variable overrides
     * a project's own `storeDir` and applies wherever the process runs pnpm, and pnpm refuses to
     * add packages to a folder installed from another store. So it is set only when every folder
     * the thread works in, and the `checkout` about to be set up, can use the same store.
     */
    readonly forThread: (input: {
      readonly thread: {
        readonly id: ThreadId;
        readonly linkOrigin?: OrchestrationV2LinkOrigin | undefined;
      };
      readonly cwd: string;
      readonly checkout?: string;
    }) => Effect.Effect<StoreEnvironment>;
    /** For the user's terminals: the store a checkout was already installed from, if managed. */
    readonly forInstalled: (checkout: string) => Effect.Effect<StoreEnvironment>;
  }
>()("@seszat/server/workspace/ManagedPnpmStore") {}

const decodeModulesManifest = Schema.decodeUnknownEffect(
  Schema.Struct({ storeDir: Schema.String }),
);
const decodeWorkspaceManifest = Schema.decodeUnknownEffect(
  Schema.NullOr(Schema.Struct({ storeDir: Schema.optional(Schema.Unknown) })),
);

export const layer = Layer.effect(
  ManagedPnpmStore,
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig.ServerConfig;
    const settingsService = yield* ServerSettings.ServerSettingsService;
    const locations = yield* ConversationLocationStore;
    const home = yield* HostProcess.HomeDirectory;
    const isWindows = yield* HostProcess.isWindows;
    const uid = yield* HostProcess.UserId;
    const umask = yield* HostProcess.Umask;
    const environment = yield* HostProcess.Environment;

    const userChoseStore = Object.keys(environment).some(isPnpmStoreVariable);
    const ownPrefix = `${STORE_PREFIX}${uid ?? "user"}-`;
    const storeName = `${ownPrefix}${umask.toString(8).padStart(3, "0")}`;

    const realPath = (target: string) =>
      fs.realPath(target).pipe(Effect.orElseSucceed(() => path.resolve(target)));
    const within = (root: string, target: string) => {
      const relative = path.relative(root, target);
      return (
        relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative)
      );
    };
    const managedRoots = Effect.gen(function* () {
      const settings = yield* settingsService.getSettings.pipe(
        Effect.orElseSucceed(() => ({ worktreesDirectory: "", previousWorktreesDirectories: [] })),
      );
      const roots = yield* Effect.forEach(
        managedWorktreesDirectories(settings, config.worktreesDir, path, home),
        realPath,
      );
      return roots.filter((root) => !isFilesystemRoot(root, path));
    });

    const readYaml = (file: string) =>
      Effect.gen(function* () {
        if (!(yield* fs.exists(file))) return Option.none<unknown>();
        const text = yield* fs.readFileString(file);
        const { parse } = yield* Effect.promise(() => import("yaml"));
        return Option.some<unknown>(yield* Effect.try(() => parse(text)));
      });

    /** The store a checkout was installed from: null before its first install. */
    const installedStore = Effect.fnUntraced(function* (checkout: string) {
      const manifest = yield* readYaml(path.join(checkout, "node_modules", ".modules.yaml"));
      if (Option.isNone(manifest)) return null;
      // pnpm records the store with its layout version appended, such as `<store>/v11`.
      return path.dirname((yield* decodeModulesManifest(manifest.value)).storeDir);
    });

    const setsOwnStore = Effect.fnUntraced(function* (checkout: string) {
      const manifest = yield* readYaml(path.join(checkout, "pnpm-workspace.yaml"));
      return (
        Option.isSome(manifest) &&
        (yield* decodeWorkspaceManifest(manifest.value))?.storeDir !== undefined
      );
    });

    /** A worktrees folder can be shared, so never trust a store someone else put there. */
    const usableStore = Effect.fnUntraced(function* (store: string) {
      if (isNetworkPath(store)) return false;
      yield* fs.makeDirectory(store, { recursive: true, mode: 0o700 });
      if ((yield* fs.realPath(store)) !== store) return false;
      if (isWindows) return true;
      const info = yield* fs.stat(store);
      return (
        info.type === "Directory" &&
        Option.getOrUndefined(info.uid) === uid &&
        (info.mode & 0o077) === 0
      );
    });

    const isOwnStoreIn = (root: string, store: string) =>
      path.dirname(store) === root && path.basename(store).startsWith(ownPrefix);

    const withoutStore = <E>(effect: Effect.Effect<StoreEnvironment, E>) =>
      effect.pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Could not select the pnpm store for managed worktrees.", {
            cause,
          }).pipe(Effect.as(NONE)),
        ),
      );

    return ManagedPnpmStore.of({
      forThread: Effect.fn("ManagedPnpmStore.forThread")(function* (input) {
        const { linkOrigin } = input.thread;
        if (userChoseStore || (linkOrigin !== undefined && linkOriginIsFenced(linkOrigin)))
          return NONE;
        return yield* Effect.gen(function* () {
          const roots = yield* managedRoots;
          const cwd = yield* realPath(input.cwd);
          const scratch = yield* realPath(scratchFolderRoot(config.baseDir, path));
          const attached = (yield* locations.roots(input.thread.id))
            .filter((location) => location.role === "working")
            .map((location) => location.cwd);
          const checkouts = new Set(
            yield* Effect.forEach(
              [...attached, ...(input.checkout === undefined ? [] : [input.checkout])],
              realPath,
            ),
          );
          // A scratch folder is neutral: the thread prepares its worktrees in the default folder.
          if (!within(scratch, cwd)) checkouts.add(cwd);
          if (checkouts.size === 0) checkouts.add(yield* realPath(config.worktreesDir));

          const stores = new Set<string>();
          const checkoutRoots = new Set<string>();
          for (const checkout of checkouts) {
            const root = roots.find((candidate) => within(candidate, checkout));
            if (root === undefined || (yield* setsOwnStore(checkout))) return NONE;
            checkoutRoots.add(root);
            const installed = yield* installedStore(checkout);
            if (installed === null) continue;
            if (!isOwnStoreIn(root, installed)) return NONE;
            stores.add(installed);
          }
          const [root, otherRoot] = checkoutRoots;
          if (root === undefined || otherRoot !== undefined || stores.size > 1) return NONE;
          const [store = path.join(root, storeName)] = stores;
          return (yield* usableStore(store)) ? { [STORE_VARIABLE]: store } : NONE;
        }).pipe(withoutStore);
      }),
      forInstalled: Effect.fn("ManagedPnpmStore.forInstalled")(function* (checkout) {
        if (userChoseStore) return NONE;
        return yield* Effect.gen(function* () {
          const target = yield* realPath(checkout);
          const root = (yield* managedRoots).find((candidate) => within(candidate, target));
          if (root === undefined) return NONE;
          const store = yield* installedStore(target);
          return store !== null && isOwnStoreIn(root, store) && (yield* usableStore(store))
            ? { [STORE_VARIABLE]: store }
            : NONE;
        }).pipe(withoutStore);
      }),
    });
  }),
);

/** Leaves pnpm's own store in place, for runtimes without managed worktrees and for tests. */
export const layerNone = Layer.succeed(
  ManagedPnpmStore,
  ManagedPnpmStore.of({
    forThread: () => Effect.succeed(NONE),
    forInstalled: () => Effect.succeed(NONE),
  }),
);
