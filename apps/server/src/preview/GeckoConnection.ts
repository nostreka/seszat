// oxlint-disable effecttsgo/node-builtin-import -- The Gecko host speaks framed JSON on a private Unix socket.
import { createConnection } from "node:net";

export interface Target {
  id: number;
  x: number;
  v: number;
  name: string;
  link?: boolean;
  field?: boolean;
  /** An editor that owns its document. Its text is never mirrored here. */
  rich?: boolean;
  selected?: boolean;
  options?: { id: number; label: string; value: string; selected: boolean; disabled: boolean }[];
  truncated?: boolean;
}
export interface Scene {
  rev: number;
  y: number;
  height: number;
  url: string;
  title: string;
  loading: boolean;
  text: string;
  controls: Target[];
  selected?: string[];
  refused?: string;
  outcome?: string;
  closed?: boolean;
  back?: boolean;
  forward?: boolean;
  loginScope?: string;
  newTabScope?: string;
  focus?: { id: number; value: string; start: number; end: number };
  tabstop?: { id: number };
  rich?: { id: number };
  /** The page moved the focus before all of the text was typed. */
  changed?: boolean;
  /** Page width, height and density. Absent if the Browser cannot resize tabs. */
  size?: [number, number, number];
  /** An agent set this size. Otherwise the page follows the view of the person in control. */
  pinned?: boolean;
  /** The Browser supports modifier flags (`ctrl`, `shift`) on `point`. */
  clickModifiers?: boolean;
  canvasInput?: boolean;
  shape?: number;
  hit?: { id?: number; blocked?: boolean };
  /** The page waits for an answer. Absent from every reply once it goes on. */
  dialog?: { id: number; type: string; origin: string | null; message: string; value?: string };
  /** The page waits for files. Absent once it has them or moved on. */
  picker?: { id: number; multiple: boolean; accept: string };
  passkey?: { type: string; url: string };
  /** Where an unfinished upload goes on. */
  upload?: string;
  file?: number;
  offset?: number;
  received?: number;
}
export type Command = Record<string, unknown> & { op: string };
export type Reply = { meta: Partial<Scene>; packet: Buffer; pixels: Buffer };

// There are no wire request IDs. Never retry a write or let a late response
// become the response to a different command.
function bind(path: string, binding: string, onLost: () => void) {
  const socket = createConnection({ path });
  let connected = false;
  socket.once("connect", () => {
    connected = true;
  });
  const input = socket.iterator();
  let buffered = Buffer.alloc(0) as Buffer;
  const lost = () => {
    socket.destroy();
    onLost();
  };
  socket.on("error", lost);
  socket.on("end", lost);
  socket.on("timeout", lost);
  // Let an idle FIN reach the end handler while the iterator waits between requests.
  socket.on("readable", () => {
    if (socket.readableLength === 0) socket.read(0);
  });
  socket.write(binding);
  async function read(size: number) {
    const result = Buffer.allocUnsafe(size);
    for (let offset = 0; offset < size;) {
      if (!buffered.length) {
        const next = await input.next();
        if (next.done) throw new Error("Gecko disconnected.");
        buffered = next.value;
      }
      const copied = buffered.copy(result, offset, 0, Math.min(buffered.length, size - offset));
      buffered = buffered.subarray(copied);
      offset += copied;
    }
    return result;
  }
  async function exchange(line: string): Promise<Reply> {
    if (socket.destroyed) throw new Error("Gecko disconnected.");
    socket.setTimeout(30000);
    try {
      socket.write(line);
      const size = (await read(4)).readUInt32BE();
      if (size < 4 || size > 32 * 1024 * 1024) throw new Error("Invalid Gecko packet.");
      const packet = await read(size);
      const end = 4 + packet.readUInt32BE();
      if (end > size) throw new Error("Invalid Gecko metadata.");
      const meta = JSON.parse(packet.toString("utf8", 4, end)) as Partial<Scene>;
      if (!meta || typeof meta !== "object" || Array.isArray(meta))
        throw new Error("Invalid Gecko reply.");
      return { packet, meta, pixels: packet.subarray(end) };
    } catch {
      lost();
      throw new Error("Gecko host unavailable.");
    } finally {
      socket.setTimeout(0);
    }
  }
  return {
    exchange,
    get connected() {
      return connected;
    },
    destroy: () => socket.destroy(),
  };
}

export function connectGecko(
  path: string,
  environment: string,
  thread: string,
  tab: string,
  invalidate: () => void,
) {
  const binding = JSON.stringify({ op: "bind", environment, thread, tab }) + "\n";
  let generation = 0;
  let destroyed = false;
  let lostBinding = false;
  function open() {
    const channel = bind(path, binding, () => {
      if (current !== channel) return;
      lostBinding = channel.connected;
      current = undefined;
      generation++;
      invalidate();
    });
    return channel;
  }
  let current: ReturnType<typeof bind> | undefined = open();
  let tail = Promise.resolve();
  return {
    get generation() {
      return generation;
    },
    get disconnected() {
      return !current;
    },
    get lostBinding() {
      return !current && lostBinding;
    },
    send(command: Command, check: () => void) {
      const submitted = current;
      const line = JSON.stringify(command) + "\n";
      if (Buffer.byteLength(line) > 128 * 1024) throw new Error("Gecko command too large.");
      const result = tail.then(() => {
        check();
        if (destroyed) throw new Error("Firefox tab closed.");
        // Only a new observation or an explicit close can recover a lost binding.
        // Never let a queued mutation cross over to the replacement connection.
        if (
          !["attach", "inspect", "snapshot", "close"].includes(command.op) &&
          (!submitted || submitted !== current)
        )
          throw new Error("Gecko disconnected. Refresh the snapshot.");
        current ??= open();
        return current.exchange(line);
      });
      tail = result.then(
        () => {},
        () => {},
      );
      return result;
    },
    destroy: () => {
      destroyed = true;
      current?.destroy();
      current = undefined;
    },
  };
}

const operations = new Set([
  "go",
  "back",
  "forward",
  "reload",
  "strip",
  "hover",
  "leave",
  "point",
  "drag",
  "range",
  "find",
  "escape",
  "key",
  "edit",
  "paste",
  "wheel",
  "sync",
]);
// The host validates primitive types, bounds, revisions and target identity.
// Never expose session lifecycle or accept a caller-supplied binding.
export function viewerCommand(raw: unknown, controlled: boolean): Command | null {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const q = raw as Record<string, unknown>;
  const op = q.op;
  if (typeof op !== "string") return null;
  if (op === "attach") return { op, jxl: q.jxl === true };
  if (!controlled && !(op === "sync" && (q.scroll === false || q.scroll === undefined)))
    return null;
  if (op === "profile")
    return q.scope === "thread" || q.scope === "shared" ? { op, scope: q.scope } : null;
  if (!operations.has(op)) return null;
  if (op === "go")
    return typeof q.url === "string" ? { op, url: q.url, thread: true, jxl: q.jxl === true } : null;
  const command: Command = { op };
  for (const field of [
    "rev",
    "id",
    "x",
    "v",
    "y",
    "frame",
    "strips",
    "scroll",
    "force",
    "strip",
    "copyFrame",
    "follow",
    "word",
    "endX",
    "endY",
    "top",
    "key",
    "shift",
    "value",
    "start",
    "end",
    "text",
  ])
    if (Object.hasOwn(q, field)) command[field] = q[field];
  return command;
}
