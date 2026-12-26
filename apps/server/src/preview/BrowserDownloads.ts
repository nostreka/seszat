// oxlint-disable effecttsgo/node-builtin-import -- Private files on the agent host.
import { mkdir, mkdtemp, open, readdir, rename, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Effect, Schema } from "effect";

const isDownloads = Schema.is(
  Schema.Array(
    Schema.Struct({
      id: Schema.String.check(Schema.isUUID()),
      fileName: Schema.String,
      sizeBytes: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 1024 ** 3 })),
      url: Schema.String,
      completedAt: Schema.String,
    }),
  ).check(Schema.isMaxLength(20)),
);

const remove = (path: string) => rm(path, { recursive: true, force: true });

// Keep files outside userdata/browser. The existence of that directory enables Browser.
export const browserDownloads = Effect.acquireRelease(
  Effect.promise(() => mkdtemp(join(tmpdir(), "seszat-downloads-"))),
  (root) => Effect.promise(() => remove(root)),
).pipe(
  Effect.map((root) => ({
    discard: (tab: string) => remove(join(root, tab)),
    async sync(
      tab: string,
      entries: unknown,
      deadline: number,
      read: (id: string, offset: number) => Promise<Buffer>,
    ) {
      if (!isDownloads(entries)) throw new Error("Invalid Browser downloads.");
      const dir = join(root, tab);
      if (entries.length === 0) {
        await remove(dir);
        return [];
      }
      await mkdir(dir, { recursive: true, mode: 0o700 });
      const wanted = new Set(entries.flatMap(({ id }) => [id, id + ".part"]));
      const names = new Set(await readdir(dir));
      for (const name of names) {
        if (!wanted.has(name)) await remove(join(dir, name));
      }
      const saved = [];
      for (const { id, fileName, sizeBytes, url, completedAt } of entries) {
        const path = join(dir, id);
        if (!names.has(id)) {
          // A subsequent status can continue a large ZIP. Never publish a partial file.
          const part = path + ".part";
          const file = await open(part, "a", 0o600);
          try {
            let offset = (await file.stat()).size;
            while (offset < sizeBytes && performance.now() < deadline - 500) {
              const chunk = await read(id, offset);
              if (!chunk.length || offset + chunk.length > sizeBytes)
                throw new Error("Invalid Browser download chunk.");
              await file.writeFile(chunk);
              offset += chunk.length;
            }
            if (offset !== sizeBytes) continue;
          } finally {
            await file.close();
          }
          await rename(part, path);
        } else if ((await stat(path)).size !== sizeBytes) {
          throw new Error("Browser download size changed.");
        }
        saved.push({ fileName, path, sizeBytes, url, completedAt });
      }
      return saved;
    },
  })),
);
