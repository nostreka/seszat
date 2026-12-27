import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerSettingsPatch,
  type SharedPreferenceValues,
  type SharedPreferenceWrite,
} from "@seszat/contracts";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";
import { Command } from "effect/cli";
import { HttpClient, HttpClientResponse } from "effect/http";

import { settingsSyncCommand } from "./cli/settingsSync.ts";
import * as ServerConfig from "./config.ts";
import { HostSettingsServiceReader } from "./HostExtension.ts";
import * as Keybindings from "./keybindings.ts";
import * as ServerSettings from "./serverSettings.ts";
import * as SettingsSync from "./settingsSync.ts";
import { preferenceText } from "./sharedPreferences.ts";

/** What an embedding application does with `/v1/preferences`, in memory. */
function makeRecord() {
  const values = new Map<string, { value: unknown; revision: number; at: number }>();
  const acknowledged = new Map<string, number>();
  const record = {
    id: "record-1",
    revision: 0,
    online: true,
    writes: [] as Array<SharedPreferenceWrite>,
    get values(): Record<string, unknown> {
      return Object.fromEntries([...values].map(([key, { value }]) => [key, value]));
    },
    handle(url: URL, write: SharedPreferenceWrite | undefined) {
      if (!record.online) return new Response(null, { status: 503 });
      const known = url.searchParams.get("record");
      if (known !== null && known !== record.id) return new Response(null, { status: 409 });
      if (!write && Number(url.searchParams.get("after") ?? -1) === record.revision)
        return new Response(null, { status: 204 });
      if (write && write.sequence > (acknowledged.get(write.writerId) ?? 0)) {
        record.writes.push(write);
        record.revision += 1;
        acknowledged.set(write.writerId, write.sequence);
        for (const [key, value] of Object.entries(write.changes)) {
          const saved = values.get(key);
          if (saved && write.seen! < saved.revision && write.at! < saved.at) continue;
          values.set(key, { value, revision: record.revision, at: write.at! });
        }
      }
      return Response.json({
        record: record.id,
        revision: record.revision,
        // A home answers with an object's fields in another order than a server writes them.
        values: JSON.parse(preferenceText(record.values)),
        ...(write ? { acknowledgedSequence: write.sequence } : {}),
      });
    },
  };
  return record;
}

/** One computer. Settings and files outlive `restart`, as they do on disk. */
const makeComputer = Effect.fn(function* (
  record: ReturnType<typeof makeRecord>,
  overrides: ServerSettingsPatch = {},
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "settings-sync-host-" });
  const { stateDir } = yield* ServerConfig.deriveServerPaths(baseDir, undefined, {
    baseDirIsExplicit: true,
  });
  yield* fs.makeDirectory(stateDir, { recursive: true });
  const settings = yield* Effect.service(ServerSettings.ServerSettingsService).pipe(
    Effect.provide(ServerSettings.ServerSettingsService.layerTest()),
  );
  yield* settings.updateSettings(overrides);
  const network = { online: true };
  const client = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const body = request.body._tag === "Uint8Array" ? request.body.body : undefined;
      return HttpClientResponse.fromWeb(
        request,
        network.online
          ? record.handle(url, body && JSON.parse(new TextDecoder().decode(body)))
          : new Response(null, { status: 503 }),
      );
    }),
  );
  const layer = SettingsSync.layer.pipe(
    Layer.provideMerge(Keybindings.layer),
    Layer.provide(
      Layer.mergeAll(
        ServerConfig.ServerConfig.layerTest(baseDir, baseDir),
        Layer.succeed(HttpClient.HttpClient, client),
        Layer.succeed(ServerSettings.ServerSettingsService, settings),
        Layer.succeed(HostSettingsServiceReader, () => ({
          url: "http://127.0.0.1:1",
          token: "token",
        })),
        NodeCrypto.layer,
      ),
    ),
  );
  let scope = yield* Scope.make();
  const start = Effect.gen(function* () {
    const context = yield* Layer.build(layer).pipe(Effect.provideService(Scope.Scope, scope));
    const keybindings = yield* Effect.service(Keybindings.Keybindings).pipe(
      Effect.provideContext(context),
    );
    yield* keybindings.start;
    return {
      keybindings,
      sync: yield* Effect.service(SettingsSync.SettingsSync).pipe(Effect.provideContext(context)),
    };
  });
  let running = yield* start;
  const connection = path.join(stateDir, SettingsSync.HOST_CONNECTION_FILE);
  yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void));
  return {
    network,
    settings,
    baseDir,
    stateDir,
    get sync() {
      return running.sync;
    },
    get keybindings() {
      return running.keybindings;
    },
    connect: (use?: "shared" | "local", id = "first") =>
      fs.writeFileString(connection, JSON.stringify({ id, ...(use ? { use } : {}) })),
    disconnect: fs.remove(connection),
    restart: Effect.gen(function* () {
      yield* Scope.close(scope, Exit.void);
      scope = yield* Scope.make();
      running = yield* start;
    }),
    state: fs
      .readFileString(path.join(stateDir, SettingsSync.HOST_STATE_FILE))
      .pipe(
        Effect.map((text) => JSON.parse(text) as Record<string, any>),
        Effect.orElseSucceed((): Record<string, any> => ({})),
      ),
  };
});

/** The servers poll on the test clock but use real files, so the clock must not outrun the disk. */
const second = TestClock.adjust("1 second").pipe(
  Effect.andThen(Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 2)))),
);
/** Longer than two polls. */
const pause = Effect.repeat(second, { times: 40 });
const until = <E, R>(check: Effect.Effect<boolean, E, R>) =>
  Effect.gen(function* () {
    for (let attempt = 0; attempt < 600; attempt++) {
      if (yield* check) return;
      yield* second;
    }
    throw new Error("The computers did not settle.");
  });

const codex = ProviderInstanceId.make("codex_work");
const setup = {
  providerInstances: {
    [codex]: {
      driver: ProviderDriverKind.make("codex"),
      displayName: "Work",
      enabled: true,
      environment: [{ name: "PRIVATE_VALUE", value: "stays-here", sensitive: false }],
      config: { homePath: "/only/here", customModels: ["model-a"] },
    },
  },
} as unknown as ServerSettingsPatch;
const shortcut = { key: "mod+shift+y", command: "chat.new" } as const;

it.effect("keeps two computers together through edits, resets, a restart and time offline", () =>
  Effect.gen(function* () {
    const record = makeRecord();
    const a = yield* makeComputer(record, setup);
    const b = yield* makeComputer(record);
    const both = [a, b] as const;
    // Nothing leaves a computer before the owner connects it.
    yield* pause;
    expect(record.writes).toEqual([]);

    for (const computer of both) {
      yield* computer.connect();
      yield* computer.restart;
      yield* until(computer.state.pipe(Effect.map((state) => state.record === record.id)));
    }
    // The provider reaches the other computer without its path or environment.
    yield* until(
      b.settings.getSettings.pipe(Effect.map((s) => s.providerInstances[codex] !== undefined)),
    );
    const received = (yield* b.settings.getSettings).providerInstances[codex]!;
    expect(received).toMatchObject({ displayName: "Work", config: { customModels: ["model-a"] } });
    expect(received.environment).toBeUndefined();
    expect(JSON.stringify(record.values)).not.toMatch(/only\/here|PRIVATE_VALUE|stays-here/);

    // An edit and its reset, in each category and in both directions.
    for (const [from, to] of [both, [b, a] as const]) {
      const model = from === a ? "model-from-a" : "model-from-b";
      for (const [models, mode, startFromOrigin] of [
        [[model], "worktree", true],
        [[], null, false],
      ] as const) {
        const instance = (yield* from.settings.getSettings).providerInstances[codex]!;
        yield* from.sync.updateServer(
          { defaultThreadEnvMode: mode, newWorktreesStartFromOrigin: startFromOrigin },
          {
            operation: "upsert",
            instanceId: codex,
            instance: { ...instance, config: { ...(instance.config as {}), customModels: models } },
          },
        );
        yield* models.length > 0
          ? from.sync.upsertKeybinding(shortcut)
          : from.sync.removeKeybinding(shortcut);
        yield* until(
          Effect.gen(function* () {
            const settings = yield* to.settings.getSettings;
            const rules = yield* to.keybindings.getCustomRules;
            return (
              settings.defaultThreadEnvMode === mode &&
              settings.newWorktreesStartFromOrigin === startFromOrigin &&
              JSON.stringify((settings.providerInstances[codex]!.config as any).customModels) ===
                JSON.stringify(models) &&
              rules.some((rule) => rule.key === shortcut.key) === models.length > 0
            );
          }),
        );
      }
    }
    expect((yield* a.settings.getSettings).providerInstances[codex]).toMatchObject({
      config: { homePath: "/only/here" },
      environment: [{ name: "PRIVATE_VALUE", value: "stays-here" }],
    });

    // Receiving a value is not an edit, so the computers fall silent.
    const writes = record.writes.length;
    yield* pause;
    expect(record.writes.length).toBe(writes);

    // An edit made offline survives a restart, and a newer one from elsewhere beats it.
    b.network.online = false;
    yield* b.sync.updateServer({ defaultThreadEnvMode: "worktree", sidebarAutoSettleAfterDays: 9 });
    yield* pause;
    yield* a.sync.updateServer({ sidebarAutoSettleAfterDays: 5 });
    yield* until(Effect.sync(() => record.values["server.sidebarAutoSettleAfterDays"] === 5));
    yield* b.restart;
    expect((yield* b.settings.getSettings).defaultThreadEnvMode).toBe("worktree");
    b.network.online = true;
    yield* until(
      Effect.gen(function* () {
        const [left, right] = [yield* a.settings.getSettings, yield* b.settings.getSettings];
        return (
          left.defaultThreadEnvMode === "worktree" &&
          right.sidebarAutoSettleAfterDays === 5 &&
          left.sidebarAutoSettleAfterDays === 5
        );
      }),
    );

    // Disconnected, a computer keeps its settings, takes edits and neither sends nor receives.
    yield* b.disconnect;
    yield* b.restart;
    const sent = record.writes.length;
    yield* b.sync.updateServer({ sidebarAutoSettleAfterDays: 11 });
    yield* b.sync.upsertKeybinding(shortcut);
    yield* a.sync.updateServer({ sidebarAutoSettleAfterDays: 4 });
    yield* until(Effect.sync(() => record.writes.length > sent));
    yield* pause;
    expect(record.writes.length).toBe(sent + 1);
    expect((yield* b.settings.getSettings).sidebarAutoSettleAfterDays).toBe(11);
    expect((yield* b.keybindings.getCustomRules).at(-1)).toMatchObject(shortcut);
    // Coming back, its own edits are differences for the owner to settle.
    yield* b.connect(undefined, "again");
    yield* b.restart;
    yield* until(b.state.pipe(Effect.map((state) => state.differences?.length === 2)));
    yield* b.connect("shared", "again");
    yield* until(
      b.settings.getSettings.pipe(Effect.map((s) => s.sidebarAutoSettleAfterDays === 4)),
    );

    // Removing a provider removes it everywhere.
    yield* a.sync.updateServer({}, { operation: "remove", instanceId: codex });
    yield* until(
      b.settings.getSettings.pipe(Effect.map((s) => s.providerInstances[codex] === undefined)),
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("changes nothing while values differ, then follows the owner's choice", () =>
  Effect.gen(function* () {
    for (const use of ["shared", "local"] as const) {
      const record = makeRecord();
      const a = yield* makeComputer(record, { defaultThreadEnvMode: "worktree" });
      const b = yield* makeComputer(record, { sidebarAutoSettleAfterDays: 9 });
      yield* a.connect();
      yield* a.restart;
      yield* until(Effect.sync(() => record.writes.length === 1));
      yield* b.connect();
      yield* b.restart;
      yield* until(b.state.pipe(Effect.map((s) => s.differences?.length > 0)));
      expect((yield* b.state).differences.map(({ key }: { key: string }) => key)).toEqual([
        "server.sidebarAutoSettleAfterDays",
        "server.defaultThreadEnvMode",
      ]);
      // Editing meanwhile stays here, so one shortcut cannot replace the shared list.
      yield* b.sync.upsertKeybinding(shortcut);
      yield* pause;
      expect(record.writes.length).toBe(1);
      expect((yield* b.settings.getSettings).defaultThreadEnvMode).toBeNull();

      yield* b.connect(use);
      yield* until(b.state.pipe(Effect.map((s) => s.record === record.id && s.queue.length === 0)));
      const mode = use === "shared" ? "worktree" : null;
      for (const computer of [a, b]) {
        // The settings update can finish before the shortcut file is written.
        yield* until(
          Effect.gen(function* () {
            const settings = yield* computer.settings.getSettings;
            const rules = yield* computer.keybindings.getCustomRules;
            return (
              settings.defaultThreadEnvMode === mode &&
              rules.some((rule) => rule.key === shortcut.key) === (use === "local")
            );
          }),
        );
      }
    }
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("uses a choice made through the CLI after starting offline without another restart", () =>
  Effect.gen(function* () {
    const record = makeRecord();
    const a = yield* makeComputer(record, { ...setup, defaultThreadEnvMode: "worktree" });
    yield* a.connect();
    yield* a.restart;
    yield* until(Effect.sync(() => record.writes.length === 1));
    record.online = false;
    const b = yield* makeComputer(record, setup);
    const output: string[] = [];
    const run = Command.runWith(settingsSyncCommand, { version: "0.0.0" });
    const cli = (...args: string[]) =>
      run([...args, "--base-dir", b.baseDir]).pipe(
        Effect.provideService(Console.Console, {
          ...globalThis.console,
          log: (s: string) => output.push(s),
        }),
      );
    yield* b.connect();
    yield* b.restart;
    yield* cli("status");
    expect(output.at(-1)).toBe("Waiting to reach the shared settings.");
    expect((yield* b.state).connectionId).toBe("first");
    yield* b.sync.updateServer({}, { operation: "remove", instanceId: codex });
    yield* cli("connect", "--host", "--use", "local");
    record.online = true;
    yield* until(Effect.sync(() => record.values["server.defaultThreadEnvMode"] === null));
    expect(record.values[`providers.${codex}`]).toBeNull();
    expect((yield* b.state).record).toBe(record.id);
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

it.effect("keeps a provider removal made while joining until the owner chooses a side", () =>
  Effect.gen(function* () {
    for (const use of ["local", "shared"] as const) {
      const record = makeRecord();
      const key = `providers.${codex}`;
      const shared = {
        driver: "codex",
        displayName: "Other",
        accentColor: null,
        enabled: true,
        customModels: [],
      };
      record.handle(new URL("http://record/"), {
        writerId: "other",
        sequence: 1,
        changes: { [key]: shared },
        at: 1,
        seen: 0,
      });
      const computer = yield* makeComputer(record, setup);
      yield* computer.connect();
      yield* computer.restart;
      yield* until(computer.state.pipe(Effect.map((s) => s.differences?.[0]?.key === key)));
      yield* computer.sync.updateServer({}, { operation: "remove", instanceId: codex });
      yield* until(
        computer.state.pipe(Effect.map((s) => !!s.record || s.differences?.[0]?.local === null)),
      );
      expect((yield* computer.state).differences).toEqual([{ key, shared, local: null }]);
      yield* computer.restart;
      yield* pause;
      expect((yield* computer.state).differences).toEqual([{ key, shared, local: null }]);
      expect((yield* computer.settings.getSettings).providerInstances[codex]).toBeUndefined();
      expect(record.writes).toHaveLength(1);
      yield* Command.runWith(settingsSyncCommand, { version: "0.0.0" })([
        "connect",
        "--host",
        "--use",
        use,
        "--base-dir",
        computer.baseDir,
      ]);
      yield* until(computer.state.pipe(Effect.map((s) => !!s.record && s.queue.length === 0)));
      expect(record.values[key]).toEqual(use === "local" ? null : shared);
      yield* until(
        computer.settings.getSettings.pipe(
          Effect.map((s) =>
            use === "shared"
              ? s.providerInstances[codex]?.displayName === "Other"
              : s.providerInstances[codex] === undefined,
          ),
        ),
      );
    }
  }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

for (const removedFirst of [true, false]) {
  it.effect(
    `keeps a queued provider removal when its computer joins ${removedFirst ? "first" : "last"}`,
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const record = makeRecord();
        const removed = yield* makeComputer(record);
        const other = yield* makeComputer(record, setup);
        const legacy = path.join(removed.stateDir, "settings-sync-state.json");
        const key = `providers.${codex}`;
        const waiting = JSON.stringify({
          version: 1,
          writerId: "earlier",
          sequence: 1,
          revision: 0,
          values: {},
          queue: [{ writerId: "earlier", sequence: 1, changes: { [key]: null } }],
        });
        yield* fs.writeFileString(legacy, waiting);
        const [first, last] = removedFirst ? [removed, other] : [other, removed];
        yield* first.connect();
        yield* first.restart;
        yield* until(Effect.sync(() => record.writes.length === 1));
        if (removedFirst) expect(record.values[key]).toBeNull();
        yield* last.connect();
        yield* last.restart;
        yield* until(last.state.pipe(Effect.map((s) => !!s.record || !!s.differences)));
        expect((yield* last.state).differences).toEqual([
          {
            key,
            shared: removedFirst ? null : expect.any(Object),
            local: removedFirst ? expect.any(Object) : null,
          },
        ]);
        expect((yield* removed.settings.getSettings).providerInstances[codex]).toBeUndefined();
        yield* last.connect(removedFirst ? "shared" : "local");
        yield* until(
          other.settings.getSettings.pipe(Effect.map((s) => !s.providerInstances[codex])),
        );
        expect(record.values[key]).toBeNull();
        expect(yield* fs.readFileString(legacy)).toBe(waiting);
      }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
}

it.effect(
  "remembers a provider removed while disconnected until the owner settles the difference",
  () =>
    Effect.gen(function* () {
      for (const use of ["local", "shared"] as const) {
        const record = makeRecord();
        const computer = yield* makeComputer(record, setup);
        const future = { driver: "codex", unknown: true };
        record.handle(new URL("http://record/"), {
          writerId: "newer",
          sequence: 1,
          changes: { "providers.future": future },
          at: 1,
          seen: 0,
        });
        yield* computer.connect();
        yield* computer.restart;
        yield* until(computer.state.pipe(Effect.map((s) => !!s.record && s.queue.length === 0)));
        yield* computer.disconnect;
        yield* computer.restart;
        yield* computer.sync.updateServer({}, { operation: "remove", instanceId: codex });
        yield* computer.connect(undefined, "again");
        record.online = false;
        yield* computer.restart;
        record.online = true;
        yield* computer.restart;
        yield* until(
          computer.state.pipe(
            Effect.map((s) => s.connectionId === "again" && (!!s.record || !!s.differences)),
          ),
        );
        const key = `providers.${codex}`;
        expect((yield* computer.state).differences).toEqual([
          { key, shared: record.values[key], local: null },
        ]);
        yield* computer.restart;
        yield* computer.connect(use, "again");
        yield* until(computer.state.pipe(Effect.map((s) => !!s.record && s.queue.length === 0)));
        yield* until(
          computer.settings.getSettings.pipe(
            Effect.map((s) => !!s.providerInstances[codex] === (use === "shared")),
          ),
        );
        expect(record.values[key] === null).toBe(use === "local");
        expect(record.values["providers.future"]).toEqual(future);
      }
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("joins and leaves without a restart", () =>
  Effect.gen(function* () {
    const record = makeRecord();
    const a = yield* makeComputer(record, setup);
    const b = yield* makeComputer(record, setup);
    yield* a.connect();
    yield* until(a.state.pipe(Effect.map((s) => s.record === record.id && s.queue.length === 0)));

    // A removal between connecting and the next poll is still a difference, not a missing provider.
    yield* b.connect();
    yield* b.sync.updateServer({}, { operation: "remove", instanceId: codex });
    yield* until(b.state.pipe(Effect.map((s) => s.differences?.length > 0)));
    expect((yield* b.state).differences).toMatchObject([
      { key: `providers.${codex}`, local: null },
    ]);
    // Connecting again joins again, with the choice.
    yield* b.connect("local", "second");
    yield* until(Effect.sync(() => record.values[`providers.${codex}`] === null));
    yield* until(b.state.pipe(Effect.map((s) => s.connectionId === "second" && !!s.record)));

    yield* b.disconnect;
    yield* pause;
    const { length } = record.writes;
    yield* b.sync.updateServer({ defaultThreadEnvMode: "worktree" });
    yield* a.sync.updateServer({ sidebarAutoSettleAfterDays: 9 });
    yield* pause;
    expect(record.writes).toHaveLength(length + 1);
    expect(record.values["server.defaultThreadEnvMode"]).toBeNull();
    expect((yield* b.settings.getSettings).sidebarAutoSettleAfterDays).not.toBe(9);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

it.effect("leaves an earlier service, another record and newer values alone", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const record = makeRecord();
    const a = yield* makeComputer(record);
    // A configured service stays the only source, and its unsent edits keep their file.
    const legacy = path.join(a.stateDir, "settings-sync.json");
    const legacyState = path.join(a.stateDir, "settings-sync-state.json");
    const waiting = JSON.stringify({
      version: 1,
      writerId: "earlier",
      sequence: 4,
      revision: 7,
      values: { "server.defaultThreadEnvMode": "worktree" },
      queue: [{ writerId: "earlier", sequence: 4, changes: { "server.sidebarAutoSettleAfterDays": 8 } }],
    });
    yield* fs.writeFileString(legacyState, waiting);
    yield* fs.writeFileString(
      legacy,
      JSON.stringify({ url: "http://127.0.0.1:9", tokenFile: "/missing", modelRouting: false }),
    );
    yield* a.connect();
    yield* a.restart;
    yield* pause;
    expect(record.writes).toEqual([]);

    // The earlier client had already applied its unsent edit here, so joining carries it over.
    yield* fs.remove(legacy);
    yield* a.restart;
    yield* until(Effect.sync(() => record.writes.length === 1));
    expect(record.values["server.sidebarAutoSettleAfterDays"]).toBe(8);
    yield* a.sync.updateServer({ defaultThreadEnvMode: "local" });
    yield* until(Effect.sync(() => record.values["server.defaultThreadEnvMode"] === "local"));
    // The earlier service's values are not applied again.
    yield* a.restart;
    expect((yield* a.settings.getSettings).defaultThreadEnvMode).toBe("local");
    expect(yield* fs.readFileString(legacyState)).toBe(waiting);

    // A newer server may share values and commands this one cannot read.
    const newer: SharedPreferenceValues = {
      "server.defaultThreadEnvMode": "somewhere-new",
      "providers.future": { driver: "codex", unknown: true },
      "keybindings.rules": [
        ...(record.values["keybindings.rules"] as ReadonlyArray<never>),
        { key: "mod+shift+u", command: 5 } as never,
      ],
      "server.sidebarAutoSettleAfterDays": 6,
    };
    record.handle(new URL("http://record/"), {
      writerId: "newer",
      sequence: 1,
      changes: newer,
      at: 1e12,
      seen: 1,
    });
    yield* until(a.settings.getSettings.pipe(Effect.map((s) => s.sidebarAutoSettleAfterDays === 6)));
    expect((yield* a.settings.getSettings).defaultThreadEnvMode).toBe("local");
    yield* a.sync.upsertKeybinding(shortcut);
    yield* until(
      Effect.sync(() => JSON.stringify(record.values["keybindings.rules"]).includes(shortcut.key)),
    );
    expect(JSON.stringify(record.values["keybindings.rules"])).toContain("mod+shift+u");
    expect(record.values["server.defaultThreadEnvMode"]).toBe("somewhere-new");

    // Paired elsewhere, it stops instead of mixing two people's or two homes' values.
    record.id = "record-2";
    const before = record.writes.length;
    yield* a.sync.updateServer({ sidebarAutoSettleAfterDays: 2 });
    yield* until(a.state.pipe(Effect.map((state) => state.refused === true)));
    expect(record.writes.length).toBe(before);
    expect((yield* a.settings.getSettings).sidebarAutoSettleAfterDays).toBe(2);
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
