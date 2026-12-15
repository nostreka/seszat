import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import { Rolldown } from "vite-plus/pack";

const root = NodeURL.fileURLToPath(new URL("../", import.meta.url));
const read = (file) => JSON.parse(NodeFS.readFileSync(file, "utf8"));
const server = read(NodePath.join(root, "apps/server/package.json"));
const external = read(NodePath.join(root, "scripts/external.json"));
const suppliedNotices = read(NodePath.join(root, "scripts/notices.json"));
const product = {
  server: "Self-hosted AI agent server and command-line interface",
  contracts: "Typed Seszat protocol contracts",
  sdk: "Seszat client for direct connections, conversations, and agent orchestration",
};

function distribution(pkg, fields) {
  const output = NodePath.join(root, "dist", pkg);
  NodeFS.mkdirSync(output, { recursive: true });
  for (const file of ["LICENSE", "README.md"])
    NodeFS.copyFileSync(NodePath.join(root, file), NodePath.join(output, file));
  NodeFS.writeFileSync(
    NodePath.join(output, "package.json"),
    JSON.stringify(
      {
        name: `@seszat/${pkg}`,
        version: server.version,
        description: product[pkg],
        type: "module",
        license: "MIT",
        ...fields,
      },
      null,
      2,
    ) + "\n",
  );
  return NodePath.join(output, "dist");
}

function buildLibrary(pkg) {
  const folder = NodePath.join(root, "packages", pkg);
  const manifest = read(NodePath.join(folder, "package.json"));
  const exports = Object.fromEntries(
    Object.entries(manifest.exports).map(([name, value]) => {
      const path = value.types.replace("./src/", "./dist/").replace(/\.ts$/, "");
      return [name, { types: value.types, import: path + ".js", default: path + ".js" }];
    }),
  );
  const output = distribution(pkg, {
    exports,
    dependencies: {
      ...(pkg === "sdk" ? { "@seszat/contracts": server.version } : {}),
      effect: manifest.dependencies.effect,
    },
  });
  const config = NodePath.join(root, "dist", `tsconfig.${pkg}.json`);
  NodeFS.writeFileSync(
    config,
    JSON.stringify({
      extends: "../tsconfig.json",
      compilerOptions: {
        noEmit: false,
        rootDir: `../packages/${pkg}/src`,
        outDir: `./${pkg}/dist`,
      },
      include: [],
      files: Object.values(manifest.exports).map((entry) => `../packages/${pkg}/${entry.types}`),
    }),
  );
  NodeChildProcess.execFileSync("effect-tsgo", ["tsrs", "-p", config, "--pretty", "false"], {
    cwd: root,
    stdio: "inherit",
  });
  // The protocol is inferred from Effect schemas. Their combined RPC type exceeds
  // TypeScript's declaration emitter budget, so ship the definitions as authored.
  {
    const types = NodePath.join(NodePath.dirname(output), "src");
    NodeFS.mkdirSync(types, { recursive: true });
    for (const file of NodeFS.readdirSync(output).filter((file) => file.endsWith(".js"))) {
      const source = file.replace(/\.js$/, ".ts");
      NodeFS.writeFileSync(
        NodePath.join(types, source),
        NodeFS.readFileSync(NodePath.join(folder, "src", source), "utf8").replace(
          /(from \x22\.\.?\/[^\x22]+)\.ts\x22/g,
          '$1.js"',
        ),
      );
    }
  }
  NodeFS.rmSync(config);
}

function thirdPartyNotices(chunks) {
  const notices = new Map();
  for (const chunk of chunks) {
    if (chunk.type !== "chunk") continue;
    for (const id of Object.keys(chunk.modules)) {
      const path = id.replaceAll("\\", "/");
      if (path.includes("\0") || !path.includes("/node_modules/")) continue;
      const folder = path.match(/^(.+\/node_modules\/(?:@[^/]+\/)?[^/]+)/)?.[1];
      if (!folder || notices.has(folder)) continue;
      const { name, version, license } = read(NodePath.join(folder, "package.json"));
      const files = NodeFS.readdirSync(folder).filter((file) =>
        /^(?:licen[cs]e|notice|copying)(?:\.(?:md|txt))?$/i.test(file),
      );
      const text = files
        .sort()
        .map((file) => NodeFS.readFileSync(NodePath.join(folder, file), "utf8").trim())
        .join("\n\n");
      const notice = text || suppliedNotices[`${name}@${version}`];
      if (!notice) throw new Error(`Missing license notice for ${name}@${version}`);
      notices.set(folder, `${name} ${version} (${license})\n${notice}`);
    }
  }
  return [...new Set(notices.values())].sort().join("\n\n---\n\n") + "\n";
}

async function buildServer() {
  const output = distribution("server", {
    bin: { seszat: "./dist/bin.mjs" },
    engines: read(NodePath.join(root, "package.json")).engines,
    dependencies: Object.fromEntries(external.map((name) => [name, server.dependencies[name]])),
    optionalDependencies: server.optionalDependencies,
  });
  for (const name of external)
    if (!server.dependencies[name]) throw new Error(`Missing external dependency ${name}`);
  const bundle = await Rolldown.rolldown({
    cwd: NodePath.join(root, "apps/server"),
    input: {
      host: "src/host.ts",
      bin: "src/bin.ts",
      "claude-history-worker": "src/claude-history-worker.ts",
    },
    platform: "node",
    external: (id) => external.some((name) => id === name || id.startsWith(name + "/")),
    resolve: { alias: { "jsonc-parser": "jsonc-parser/lib/esm/main.js" } },
    onLog(level, log, forward) {
      if (log.code === "UNRESOLVED_IMPORT") throw new Error(log.message);
      forward(level, log);
    },
  });
  try {
    const result = await bundle.write({
      dir: output,
      format: "esm",
      minify: true,
      entryFileNames: "[name].mjs",
      chunkFileNames: "[name]-[hash].mjs",
      banner: (chunk) => (chunk.name === "bin" ? "#!/usr/bin/env node" : ""),
    });
    NodeFS.chmodSync(NodePath.join(output, "bin.mjs"), 0o755);
    NodeFS.writeFileSync(
      NodePath.join(NodePath.dirname(output), "THIRD_PARTY_NOTICES"),
      thirdPartyNotices(result.output),
    );
  } finally {
    await bundle.close();
  }
}

NodeFS.rmSync(NodePath.resolve(root, "dist"), { recursive: true, force: true });
buildLibrary("contracts");
buildLibrary("sdk");
await buildServer();
