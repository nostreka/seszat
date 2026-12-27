// oxlint-disable effecttsgo/node-builtin-import -- Private host state next to the Browser socket.
import { readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import {
  RemoteBrowserDescriptor,
  truncatePreviewTitle,
  type PreviewSessionSnapshot,
  type EnvironmentId,
  type ThreadId,
} from "@seszat/contracts";
import { Schema } from "effect";
import type { geckoAutomation } from "./GeckoAutomation.ts";

const descriptor = Schema.Struct({
  ...RemoteBrowserDescriptor.fields,
  tab: Schema.String.check(Schema.isUUID()),
});
const recordSchema = Schema.Struct({
  ...descriptor.fields,
  environment: Schema.String,
  generation: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  state: Schema.Literals(["opening", "live"]),
  controller: Schema.Literals(["executor", "owner"]),
  owner: Schema.NullOr(Schema.String),
  private: Schema.Boolean,
  origin: Schema.NullOr(Schema.String),
  title: Schema.NullOr(Schema.String),
  /** The last request the owner explicitly returned with this tab. */
  returned: Schema.optional(Schema.String),
  /** The tab whose page opened this one. */
  opener: Schema.optional(Schema.NullOr(Schema.String)),
  /** A page the owner opened again after its tab expired. */
  replaces: Schema.optional(descriptor.fields.tab),
  /** The person's own page. It is listed only while this thread is invited to it. */
  personal: Schema.optional(Schema.Boolean),
});
type Record = typeof recordSchema.Type;
const isRecord = Schema.is(recordSchema);
const isCatalog = Schema.is(
  Schema.Struct({
    tabs: Schema.Array(recordSchema),
    online: Schema.Array(Schema.String),
    /** Tabs closed on purpose, for example a sign-in window that finished. */
    closed: Schema.optional(Schema.Array(Schema.String)),
  }),
);
const saved = Schema.Struct({
  environment: Schema.String,
  tabs: Schema.Array(
    Schema.Struct({ ...descriptor.fields, personal: Schema.optional(Schema.Boolean) }),
  ),
});
export type Tab = {
  descriptor: RemoteBrowserDescriptor;
  state: NonNullable<PreviewSessionSnapshot["remoteBrowserState"]>;
  personal?: boolean | undefined;
  record?: Record | undefined;
  automation?: ReturnType<typeof geckoAutomation> | undefined;
};

export const controls = (t: Tab) =>
  t.state === "live" &&
  t.record?.controller === "executor" &&
  t.record.owner === null &&
  !t.record.private;
const DEV_ORIGIN_PATTERN =
  /^http:\/\/(nostreka-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.localhost):(\d+)(?:[/?#]|$)/;

export const isDevOrigin = (value: string | null | undefined): boolean => {
  if (typeof value !== "string") return false;
  const match = DEV_ORIGIN_PATTERN.exec(value);
  if (!match) return false;
  const port = Number(match[2]);
  if (!Number.isInteger(port) || port < 1 || port > 65_535) return false;
  const url = URL.parse(value);
  return (
    url !== null &&
    url.protocol === "http:" &&
    url.hostname === match[1] &&
    url.origin.length <= 2048
  );
};

export const browserOrigin = (value: string | null | undefined) => {
  const url = typeof value === "string" ? URL.parse(value) : null;
  if (!url || url.origin.length > 2048) return null;
  if (url.protocol === "https:") return url.origin;
  return isDevOrigin(value) ? url.origin : null;
};
export const origin = (t: Tab) => (t.record?.private ? null : browserOrigin(t.record?.origin));
export const navStatus = (t: Tab): PreviewSessionSnapshot["navStatus"] => {
  const url = origin(t);
  return url
    ? {
        _tag: t.state === "opening" ? "Loading" : "Success",
        url,
        title: truncatePreviewTitle(t.record?.title ?? ""),
      }
    : { _tag: "Idle" };
};

export async function browserCatalog(dir: string, environment: EnvironmentId) {
  const path = join(dir, "tabs.json");
  const tabs = new Map<string, Tab>();
  const stored = await readFile(path, "utf8").catch((e: NodeJS.ErrnoException) => {
    if (e.code !== "ENOENT") throw e;
    return null;
  });
  if (stored !== null) {
    const data = Schema.decodeUnknownSync(Schema.fromJsonString(saved))(stored);
    if (data.environment === environment)
      for (const { personal, ...d } of data.tabs)
        tabs.set(d.tab, { descriptor: d, personal, state: "offline" });
  }
  let writing = Promise.resolve();
  let dirty = false;
  function flush() {
    if (!dirty) return writing;
    dirty = false;
    const data = JSON.stringify({
      environment,
      tabs: Array.from(tabs.values(), (t) => ({
        ...t.descriptor,
        ...(t.personal && { personal: true }),
      })),
    });
    const write = writing.then(async () => {
      // Creating the directory here would turn Browser back on after its access ended.
      const temp = `${path}.${crypto.randomUUID()}`;
      await writeFile(temp, data, { mode: 0o600, flag: "wx" });
      await rename(temp, path);
    });
    writing = write.catch(() => {
      dirty = true;
    });
    return write;
  }
  function matches(d: RemoteBrowserDescriptor, r: Record) {
    return (
      d.thread === r.thread &&
      d.tab === r.tab &&
      d.browser === r.browser &&
      d.worker === r.worker &&
      d.peer === r.peer
    );
  }
  function set(t: Tab, state: Tab["state"], record?: Record) {
    if (
      !record ||
      record.private ||
      t.record?.generation !== record.generation ||
      t.record.controller !== record.controller ||
      t.record.owner !== record.owner ||
      t.record.origin !== record.origin ||
      state !== t.state
    )
      t.automation = undefined;
    t.record = record;
    t.state = state;
  }
  let closed: { by: ThreadId; descriptor: RemoteBrowserDescriptor }[] = [];
  // Every change of an invitation raises the generation of its page.
  const invited = new Map<string, number>();
  function accept(thread: ThreadId, record: unknown, expected?: Tab) {
    if (!isRecord(record) || record.environment !== environment || record.thread !== thread)
      throw new Error("Invalid Browser tab scope.");
    const { browser, worker, peer, tab } = record;
    let t = tabs.get(tab);
    if (
      (expected && t !== expected) ||
      (t && (!matches(t.descriptor, record) || t.state === "expired"))
    )
      throw new Error("Browser tab incarnation expired.");
    if (!t) {
      t = { descriptor: { browser, worker, peer, thread, tab }, state: record.state };
      tabs.set(tab, t);
      dirty = true;
    }
    if (record.personal) {
      if (!t.personal) dirty = true;
      t.personal = true;
      invited.set(tab, record.generation);
    }
    set(t, record.state, record);
    return t;
  }
  const owned = (thread: ThreadId) =>
    [...tabs.values()].filter((t) => t.descriptor.thread === thread);
  function reconcile(thread: ThreadId, meta: unknown) {
    if (!isCatalog(meta)) throw new Error("Invalid Browser catalog.");
    const online = new Set(meta.online);
    const seen = new Set<string>();
    for (const r of meta.tabs) {
      if (r.environment !== environment || r.thread !== thread || !online.has(r.browser)) continue;
      let current = tabs.get(r.tab);
      if (r.personal) {
        // A late answer from before the page went to another thread.
        if (r.generation < (invited.get(r.tab) ?? 0)) {
          seen.add(r.tab);
          continue;
        }
        if (
          current?.descriptor.browser === r.browser &&
          (!matches(current.descriptor, r) || current.state === "expired")
        ) {
          discard(current);
          if (current.descriptor.thread !== thread)
            closed.push({ by: thread, descriptor: current.descriptor });
          current = undefined;
        }
      }
      if (current && (!matches(current.descriptor, r) || current.state === "expired")) continue;
      if (seen.has(r.tab)) throw new Error("Ambiguous Browser tab.");
      seen.add(r.tab);
      accept(thread, r);
    }
    for (const t of owned(thread)) {
      const { browser, tab } = t.descriptor;
      if (seen.has(tab) || (t.state === "expired" && !t.personal)) continue;
      // Without an invitation the thread has nothing left to reopen.
      if (meta.closed?.includes(tab) || (t.personal && online.has(browser))) {
        discard(t);
        closed.push({ by: thread, descriptor: t.descriptor });
      } else set(t, online.has(browser) ? "expired" : "offline");
    }
    return online.size > 0;
  }
  function discard(t: Tab) {
    tabs.delete(t.descriptor.tab);
    dirty = true;
  }
  function offline(thread?: ThreadId) {
    for (const t of tabs.values())
      if ((thread === undefined || thread === t.descriptor.thread) && t.state !== "expired")
        set(t, "offline");
  }
  /** Tabs that reconcile(thread) removed since the last call, also from another thread. */
  const takeClosed = (thread: ThreadId) => {
    const taken = closed.filter((c) => c.by === thread);
    closed = closed.filter((c) => c.by !== thread);
    return taken.map((c) => c.descriptor);
  };
  return { tabs, owned, reconcile, accept, discard, flush, offline, takeClosed };
}
