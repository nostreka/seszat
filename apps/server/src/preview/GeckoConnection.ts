// oxlint-disable effecttsgo/node-builtin-import -- The Gecko host speaks framed JSON on a private Unix socket.
import { createConnection } from "node:net";

export interface Target {
  id: number;
  x: number;
  v: number;
  name: string;
  link?: boolean;
  field?: boolean;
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
  refused?: string;
  closed?: boolean;
  back?: boolean;
  forward?: boolean;
  loginScope?: string;
  newTabScope?: string;
  focus?: { id: number; value: string; start: number; end: number };
  tabstop?: { id: number };
}
export type Command = Record<string, unknown> & { op: string };
export type Reply = { meta: Partial<Scene>; packet: Buffer; pixels: Buffer };

// There are no wire request IDs. Never retry a write or let a late response
// become the response to a different command.
export function connectGecko(path: string, environment: string, thread: string, tab: string) {
  const socket = createConnection({ path });
  const input = socket.iterator();
  let buffered = Buffer.alloc(0) as Buffer;
  socket.on("error", () => socket.destroy());
  socket.on("timeout", () => socket.destroy());
  socket.write(JSON.stringify({ op: "bind", environment, thread, tab }) + "\n");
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
      socket.destroy();
      throw new Error("Gecko host unavailable.");
    } finally {
      socket.setTimeout(0);
    }
  }
  let tail = Promise.resolve();
  return {
    send(command: Command, check: () => void) {
      const line = JSON.stringify(command) + "\n";
      if (Buffer.byteLength(line) > 128 * 1024) throw new Error("Gecko command too large.");
      const result = tail.then(() => {
        check();
        return exchange(line);
      });
      tail = result.then(
        () => {},
        () => {},
      );
      return result;
    },
    destroy: () => socket.destroy(),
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
