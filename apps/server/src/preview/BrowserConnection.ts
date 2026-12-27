// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers -- Private Node host bridge.
import { createConnection } from "node:net";
import type { Command, Scene } from "@seszat/sdk/gecko";

type Request = {
  thread: string;
  run: string | null;
  op: "hello" | "run" | "catalog" | "open" | "command" | "close" | "closeUnused" | "outcome";
  previousRun?: string;
  browser?: string;
  worker?: string;
  tab?: string;
  generation?: number;
  command?: Command;
  url?: string;
  dev?: { socket: string; port: number; path: string };
  ref?: string;
};
type Reply = {
  meta: Partial<Scene> & {
    id: string;
    protocol?: number;
    devServers?: boolean;
    kept?: unknown;
    origin?: string;
    tabs?: unknown;
    record?: unknown;
    online?: unknown;
    tab?: string;
    disposition?: string;
    downloads?: unknown;
  };
  pixels: Buffer;
};
export class BrowserRefused extends Error {
  readonly code: string;
  constructor(code: string) {
    super(`Browser refused the request (${code}).`);
    this.code = code;
  }
}
/** The tab went away during a command, often because the page closed its own window. */
export class TabClosed extends Error {
  constructor() {
    super(
      "This tab closed during the action, as a finished sign-in window does. The action may have worked. Read preview_status before repeating it.",
    );
  }
}

export class LostReply extends Error {
  readonly id: string;
  constructor(id: string) {
    super("Browser disconnected. Outcome unknown. Check the page before trying again.");
    this.id = id;
  }
}

// One channel per server. Never reconnect inside a request or replay a write.
export function connectBrowser(
  path: string,
  environment: string,
  first: Pick<Request, "thread" | "run">,
  onLost: () => void,
) {
  const socket = createConnection({ path });
  const pending = new Map<
    string,
    {
      resolve: (reply: Reply) => void;
      reject: (error: Error) => void;
      binary: boolean;
      timer: NodeJS.Timeout;
    }
  >();
  let closed = false;
  function close() {
    if (closed) return;
    closed = true;
    socket.destroy();
    for (const [id, item] of pending) {
      clearTimeout(item.timer);
      item.reject(new LostReply(id));
    }
    pending.clear();
    onLost();
  }
  socket.on("error", close).on("close", close).on("end", close);
  // Fill the header and then the bounded payload, even when both straddle chunks.
  let frame = Buffer.alloc(4);
  let header = true;
  let used = 0;
  socket.on("data", (chunk: Buffer) => {
    for (let offset = 0; offset < chunk.length && !closed;) {
      const count = chunk.copy(frame, used, offset);
      used += count;
      offset += count;
      if (used !== frame.length) continue;
      used = 0;
      const length = frame.readUInt32BE();
      if (header) {
        if (length < 4 || length > 32 * 1024 * 1024) return close();
        header = false;
        frame = Buffer.alloc(length);
        continue;
      }
      if (4 + length > frame.length) return close();
      try {
        const meta = JSON.parse(frame.toString("utf8", 4, 4 + length)) as Reply["meta"];
        const item = pending.get(meta.id);
        if (!item || (!item.binary && length + 4 !== frame.length)) return close();
        pending.delete(meta.id);
        clearTimeout(item.timer);
        item.resolve({ meta, pixels: frame.subarray(4 + length) });
      } catch {
        return close();
      }
      frame = Buffer.alloc(4);
      header = true;
    }
  });
  async function send(request: Request, timeout = 30000): Promise<Reply> {
    if (closed) throw new Error("Browser is offline.");
    if (pending.size >= 64) throw new Error("Browser is busy.");
    if (timeout <= 0) throw new DOMException("Browser request timed out.", "TimeoutError");
    const id = crypto.randomUUID();
    const line = JSON.stringify({ ...request, environment, id }) + "\n";
    if (Buffer.byteLength(line) > 128 * 1024) throw new Error("Browser command too large.");
    const reply = await new Promise<Reply>((resolve, reject) => {
      pending.set(id, {
        resolve,
        reject,
        binary: request.command?.op === "snapshot" || request.command?.op === "download",
        // A short metadata deadline must not disconnect unrelated in-flight writes.
        timer: setTimeout(close, request.op === "hello" ? 5000 : 30000),
      });
      socket.write(line);
    });
    if (reply.meta.refused !== undefined && reply.meta.refused !== null) {
      if (
        request.op === "command" &&
        reply.meta.refused === "expired" &&
        reply.meta.outcome === "unknown"
      )
        throw new TabClosed();
      // Let the gesture handler explain a partial action, including a pending dialog.
      if (
        request.op === "command" &&
        reply.meta.outcome === "unknown" &&
        (request.command?.op === "mouseDrag" || request.command?.op === "point")
      )
        return reply;
      const code = String(reply.meta.refused);
      if (request.command?.op === "mouseDrag" && code === "request")
        throw new Error(
          "This AI broker cannot forward mouse drags. Update Nostreka AI on the Browser host.",
        );
      if (code === "htmlDrag")
        throw new Error(
          "Firefox cancelled native HTML drag and drop. Only mouse drags are supported.",
        );
      throw new BrowserRefused(/^[\w.-]{1,80}$/.test(code) ? code : "invalid response");
    }
    return reply;
  }
  let devServers = false;
  const ready = send({ ...first, op: "hello" }, 5000)
    .then(({ meta }) => {
      if (meta.protocol !== 1) throw new Error("Incompatible Browser host.");
      devServers = meta.devServers === true;
    })
    .catch((error) => {
      close();
      if (error instanceof LostReply)
        throw new Error("Browser host is offline. Check Browser setup and connection.");
      throw error;
    });
  return {
    ready,
    send,
    close,
    get devServers() {
      return !closed && devServers;
    },
  };
}
