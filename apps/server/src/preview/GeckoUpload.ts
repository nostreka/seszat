// oxlint-disable effecttsgo/node-builtin-import -- The agent names files on this host.
import { open } from "node:fs/promises";
import { basename, isAbsolute } from "node:path";
import type { Command, GeckoReply } from "@seszat/sdk/gecko";

const CHUNK = 64 * 1024;
const reasons: Record<string, string> = {
  request: "This Browser cannot receive files yet. Update it.",
  unsupported: "This Browser cannot receive files yet. Update it.",
  size: "The files are larger than 2 GiB together.",
  space: "The Browser computer has too little free disk space.",
  picker: "The page no longer waits for files. Click its upload control again.",
};
const megabytes = (bytes: number) => (bytes / 1e6).toFixed(1) + " MB";

/** The page gets every file at once, after the last byte has arrived. */
export async function answerPicker(
  picker: { id: number; multiple: boolean },
  paths: string[],
  deadline: number,
  send: (command: Command) => Promise<Pick<GeckoReply, "meta">>,
) {
  if (!paths.length) {
    await send({ op: "upload", step: "cancel", picker: picker.id });
    return;
  }
  const relative = paths.find((path) => !isAbsolute(path));
  if (relative !== undefined) throw new Error(`Upload paths must be absolute: ${relative}`);
  if (paths.length > 1 && !picker.multiple) throw new Error("This file picker accepts one file.");
  const handles: Awaited<ReturnType<typeof open>>[] = [];
  try {
    const files = [];
    for (const path of paths) {
      const handle = await open(path);
      handles.push(handle);
      const info = await handle.stat();
      if (!info.isFile()) throw new Error(`Not a file: ${path}`);
      files.push({
        name: basename(path),
        size: info.size,
        modified: Math.max(0, Math.trunc(info.mtimeMs)),
      });
    }
    // The worker answers with the position it already has for these files.
    let { meta } = await send({ op: "upload", step: "start", picker: picker.id, files }).catch(
      (error: Error) => {
        const reason = /\(([\w.-]+)\)/.exec(error.message)?.[1] ?? "";
        throw Object.hasOwn(reasons, reason) ? new Error(reasons[reason]) : error;
      },
    );
    const upload = meta.upload;
    const total = files.reduce((sum, file) => sum + file.size, 0);
    const buffer = Buffer.allocUnsafe(CHUNK);
    while (meta.file! < files.length) {
      if (performance.now() > deadline - 1500)
        throw new Error(
          `The page has nothing yet: ${megabytes(meta.received!)} of ${megabytes(total)} arrived in time. ` +
            "Repeat the upload with the same paths and no locator to continue. A larger timeoutMs helps.",
        );
      const { file, offset } = meta;
      const { bytesRead } = await handles[file!]!.read(buffer, 0, CHUNK, offset!);
      if (!bytesRead) throw new Error(`The file became shorter: ${paths[file!]}`);
      const data = buffer.toString("base64", 0, bytesRead);
      ({ meta } = await send({ op: "upload", step: "data", upload, file, offset, data }));
    }
    await send({ op: "upload", step: "attach", upload });
  } finally {
    await Promise.all(handles.map((handle) => handle.close()));
  }
}
