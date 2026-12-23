import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import * as HandoffScratch from "./HandoffScratch.ts";

/** One raw ustar entry, so a hostile archive does not depend on what the tar library agrees to write. */
const entry = (name: string, type: string, options: { mode?: string; link?: string } = {}) => {
  const block = Buffer.alloc(512);
  block.write(name, 0);
  block.write(`${options.mode ?? "0000644"}\0`, 100);
  block.write("0000000\0", 108);
  block.write("0000000\0", 116);
  block.write("00000000000\0", 124);
  block.write("00000000000\0", 136);
  block.write("        ", 148);
  block.write(type, 156);
  block.write(options.link ?? "", 157);
  block.write("ustar\x0000", 257);
  const sum = block.reduce((total, byte) => total + byte, 0);
  block.write(`${sum.toString(8).padStart(6, "0")}\0 `, 148);
  return block;
};

it.effect("moves a No project folder intact and refuses archives that reach outside it", () =>
  // Catches: a tar upgrade that changes what pack writes or lets a peer's archive create links or escape the folder.
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "handoff-scratch-test-" });
      const source = path.join(root, "source");
      const long = `${"deep/".repeat(30)}zażółć.txt`;
      yield* fs.makeDirectory(path.join(source, path.dirname(long)), { recursive: true });
      yield* fs.makeDirectory(path.join(source, "empty"));
      yield* fs.writeFileString(path.join(source, long), "long");
      yield* fs.writeFileString(path.join(source, "@literal"), "at");
      yield* fs.writeFileString(path.join(source, "run.sh"), "#!/bin/sh\n");
      yield* fs.chmod(path.join(source, "run.sh"), 0o755);

      const packed = yield* HandoffScratch.pack(root, source, root);
      const target = path.join(root, "target");
      yield* fs.makeDirectory(target);
      yield* HandoffScratch.unpack(packed.bundlePath, target);
      const names = (dir: string) =>
        fs.readDirectory(dir, { recursive: true }).pipe(Effect.map((all) => all.toSorted()));
      expect(yield* names(target)).toEqual(yield* names(source));
      expect(yield* fs.readFileString(path.join(target, long))).toBe("long");
      expect((yield* fs.stat(path.join(target, "run.sh"))).mode & 0o100).toBe(0o100);

      const hostile = {
        symlink: [entry("./out", "2", { link: "../source" })],
        hardlink: [entry("./out", "1", { link: "../source/run.sh" })],
        parent: [entry("./../escaped", "0")],
        absolute: [entry(path.join(root, "escaped"), "0")],
        setuid: [entry("./tool", "0", { mode: "0004755" })],
        git: [entry("./.git/", "5", { mode: "0000755" })],
        duplicate: [entry("./same", "0"), entry("./same", "0")],
      };
      for (const [name, entries] of Object.entries(hostile)) {
        const file = path.join(root, `${name}.tar`);
        const cwd = path.join(root, name);
        yield* fs.makeDirectory(cwd);
        yield* fs.writeFile(
          file,
          Buffer.concat([entry("./", "5", { mode: "0000755" }), ...entries, Buffer.alloc(1024)]),
        );
        const error = yield* Effect.flip(HandoffScratch.unpack(file, cwd));
        expect(error.message, name).toContain("could not be unpacked safely");
        if (name !== "duplicate") expect(yield* names(cwd), name).toEqual([]);
      }
      expect(yield* fs.exists(path.join(root, "escaped"))).toBe(false);
    }),
  ).pipe(Effect.provide(NodeServices.layer)),
);
