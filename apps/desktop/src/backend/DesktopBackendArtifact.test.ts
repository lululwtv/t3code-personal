// @effect-diagnostics nodeBuiltinImport:off
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeChildProcess from "node:child_process";
import * as NodeModule from "node:module";
import { describe, expect, it } from "vite-plus/test";
import {
  DesktopBackendArtifact,
  produceArtifact,
  verifyArtifact,
} from "./DesktopBackendArtifact.ts";

function fixture() {
  const temp = NodeFS.realpathSync(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "desktop-artifact-")),
  );
  const tree = NodePath.join(temp, "tree");
  NodeFS.mkdirSync(NodePath.join(tree, "apps/server/dist"), { recursive: true });
  NodeFS.writeFileSync(
    NodePath.join(tree, "apps/server/dist/bin.mjs"),
    `import fs from 'node:fs'; fs.writeFileSync(4, JSON.stringify({pid:process.pid, args:process.argv.slice(2), bootstrap:fs.readFileSync(3,'utf8')}));`,
  );
  const compatibility = {
    desktopVersion: "1.2.3",
    arch: "arm64",
    electronVersion: "44.10.1",
    persistenceSha256: "a".repeat(64),
  };
  const root = NodePath.join(temp, "cache");
  const keys = NodeCrypto.generateKeyPairSync("ed25519");
  const privateKeyPath = NodePath.join(temp, "synthetic-private.pem");
  NodeFS.writeFileSync(privateKeyPath, keys.privateKey.export({ type: "pkcs8", format: "pem" }));
  const digest = produceArtifact({
    tree,
    output: NodePath.join(root, "artifacts"),
    version: "test-29",
    compatibility,
    privateKeyPath,
  });
  const directory = NodePath.join(root, "artifacts", digest);
  const pinPath = NodePath.join(temp, "desktop-backend-public-key.pem");
  const publicKey = keys.publicKey.export({ type: "spki", format: "pem" }).toString();
  NodeFS.writeFileSync(pinPath, publicKey);
  const selection = () =>
    NodeFS.writeFileSync(
      NodePath.join(root, "selection.json"),
      JSON.stringify({ digest, id: NodeCrypto.randomUUID() }),
    );
  selection();
  const warnings: unknown[] = [];
  const make = () =>
    new DesktopBackendArtifact({
      root,
      publicKeyPath: pinPath,
      compatibility,
      warn: (error) => warnings.push(error),
    });
  return {
    temp,
    tree,
    root,
    directory,
    pinPath,
    publicKey,
    privateKeyPath,
    selection,
    compatibility,
    digest,
    warnings,
    make,
    [Symbol.dispose]() {
      NodeFS.rmSync(temp, { recursive: true, force: true });
    },
  };
}

describe("desktop backend artifacts", () => {
  it("runs the producer and atomic staging entry against disposable directories", () => {
    using f = fixture();
    const script = NodePath.resolve(import.meta.dirname, "../../scripts/backend-artifact.ts");
    const output = NodePath.join(f.temp, "produced");
    const produce = NodeChildProcess.spawnSync(
      process.execPath,
      [
        script,
        "produce",
        f.tree,
        output,
        "cli-fixture",
        "1.2.3",
        "arm64",
        "44.10.1",
        f.tree,
        f.privateKeyPath,
      ],
      { encoding: "utf8" },
    );
    expect(produce.stderr).toBe("");
    expect(produce.status).toBe(0);
    const { manifestSha256, compatibility } = JSON.parse(produce.stdout);
    const target = NodePath.join(f.temp, "staged");
    const stage = NodeChildProcess.spawnSync(
      process.execPath,
      [script, "stage", NodePath.join(output, manifestSha256), f.pinPath, target],
      { encoding: "utf8" },
    );
    expect(stage.stderr).toBe("");
    expect(stage.status).toBe(0);
    const selectionPath = NodePath.join(target, "desktop-backend/selection.json");
    const selected = NodeFS.readFileSync(selectionPath, "utf8");
    NodeFS.writeFileSync(NodePath.join(output, manifestSha256, "manifest.sig"), Buffer.alloc(64));
    const invalidStage = NodeChildProcess.spawnSync(
      process.execPath,
      [script, "stage", NodePath.join(output, manifestSha256), f.pinPath, target],
      { encoding: "utf8" },
    );
    expect(invalidStage.status).not.toBe(0);
    expect(NodeFS.readFileSync(selectionPath, "utf8")).toBe(selected);
    expect(
      verifyArtifact(
        NodePath.join(target, "desktop-backend/artifacts", manifestSha256),
        manifestSha256,
        compatibility,
        f.publicKey,
      ).version,
    ).toBe("cli-fixture");
  });
  it("verifies the producer's whole tree and preserves child identity and inherited fds", () => {
    using f = fixture();
    const selected = f.make().resolve()!;
    expect(selected.version).toBe("test-29");
    const bootstrap = NodePath.join(f.temp, "bootstrap");
    NodeFS.writeFileSync(bootstrap, "disposable-bootstrap");
    const fd = NodeFS.openSync(bootstrap, "r");
    try {
      const electron: string = NodeModule.createRequire(import.meta.url)("electron");
      const child = NodeChildProcess.spawnSync(
        electron,
        [selected.entryPath, "--bootstrap-fd", "3"],
        {
          env: { ...process.env, ELECTRON_RUN_AS_NODE: "1" },
          stdio: ["ignore", "pipe", "pipe", fd, "pipe"],
        },
      );
      expect(child.status).toBe(0);
      expect(JSON.parse(child.output[4]!.toString())).toEqual({
        pid: child.pid,
        args: ["--bootstrap-fd", "3"],
        bootstrap: "disposable-bootstrap",
      });
    } finally {
      NodeFS.closeSync(fd);
    }
  });

  it("rolls back startup failures durably and does not retry that release next boot", () => {
    using f = fixture();
    const session = f.make();
    expect(session.resolve()).toBeDefined();
    session.onStartupFailure();
    expect(session.resolve()).toBeUndefined();
    expect(f.make().resolve()).toBeUndefined();
  });

  it("rejects an interrupted trial but keeps a ready release across app restarts", () => {
    using f = fixture();
    expect(f.make().resolve()).toBeDefined();
    expect(f.make().resolve()).toBeUndefined();
    NodeFS.rmSync(NodePath.join(f.root, "state.json"));
    const session = f.make();
    session.resolve();
    session.onReady();
    session.onStartupFailure();
    expect(session.resolve()).toBeDefined();
    expect(f.make().resolve()).toBeDefined();
  });

  it("does not activate a newly staged pin until a new app session", () => {
    using f = fixture();
    NodeFS.rmSync(NodePath.join(f.root, "selection.json"));
    const session = f.make();
    expect(session.resolve()).toBeUndefined();
    f.selection();
    expect(session.resolve()).toBeUndefined();
    expect(f.make().resolve()).toBeDefined();
  });

  it("keeps the last ready artifact through failed and interrupted replacement trials", () => {
    using f = fixture();
    const session = f.make();
    session.resolve();
    session.onReady();
    NodeFS.writeFileSync(NodePath.join(f.tree, "apps/server/dist/bin.mjs"), "// replacement");
    const digest = produceArtifact({
      tree: f.tree,
      output: NodePath.join(f.root, "artifacts"),
      version: "replacement",
      compatibility: f.compatibility,
      privateKeyPath: f.privateKeyPath,
    });
    const select = () =>
      NodeFS.writeFileSync(
        NodePath.join(f.root, "selection.json"),
        JSON.stringify({ digest, id: NodeCrypto.randomUUID() }),
      );
    select();
    expect(session.resolve()?.version).toBe("test-29");
    const trial = f.make();
    expect(trial.resolve()?.version).toBe("replacement");
    expect(f.make().resolve()?.version).toBe("test-29");
    trial.onStartupFailure();
    expect(trial.resolve()?.version).toBe("test-29");
    select();
    const retry = f.make();
    expect(retry.resolve()?.version).toBe("replacement");
    retry.onReady();
    expect(f.make().resolve()?.version).toBe("replacement");
  });

  it("does not poison missing or invalid staging and rejects forged signatures", () => {
    using f = fixture();
    const signature = NodePath.join(f.directory, "manifest.sig");
    const bytes = NodeFS.readFileSync(signature);
    NodeFS.writeFileSync(signature, Buffer.alloc(64));
    expect(f.make().resolve()).toBeUndefined();
    expect(NodeFS.existsSync(NodePath.join(f.root, "state.json"))).toBe(false);
    NodeFS.writeFileSync(signature, bytes);
    const hidden = f.directory + "-hidden";
    NodeFS.renameSync(f.directory, hidden);
    expect(f.make().resolve()).toBeUndefined();
    NodeFS.renameSync(hidden, f.directory);
    expect(f.make().resolve()).toBeDefined();
  });

  it("confines ESM and CommonJS imports to payload and trusted bundled modules", () => {
    using f = fixture();
    const resources = NodePath.join(f.temp, "resources");
    NodeFS.mkdirSync(resources);
    const loader = NodePath.join(resources, "desktop-backend-loader.cjs");
    NodeFS.copyFileSync(
      NodePath.resolve(import.meta.dirname, "../../resources/desktop-backend-loader.cjs"),
      loader,
    );
    const entry = NodePath.join(f.directory, "payload/apps/server/dist/bin.mjs");
    const run = () =>
      NodeChildProcess.spawnSync(process.execPath, ["--require", loader, entry], {
        encoding: "utf8",
      });
    const bundled = NodePath.join(resources, "app.asar/node_modules/synthetic-dependency");
    NodeFS.mkdirSync(bundled, { recursive: true });
    NodeFS.writeFileSync(
      NodePath.join(bundled, "package.json"),
      JSON.stringify({ exports: { import: "./esm.mjs", require: "./index.cjs" } }),
    );
    NodeFS.writeFileSync(NodePath.join(bundled, "esm.mjs"), "export default 'trusted ESM'");
    NodeFS.writeFileSync(NodePath.join(bundled, "index.cjs"), "module.exports = 'trusted CJS'");
    NodeFS.writeFileSync(entry, "import value from 'synthetic-dependency'; console.log(value)");
    expect(run().stdout.trim()).toBe("trusted ESM");
    NodeFS.writeFileSync(
      entry,
      "import {createRequire} from 'node:module'; console.log(createRequire(import.meta.url)('synthetic-dependency'))",
    );
    expect(run().stdout.trim()).toBe("trusted CJS");
    NodeFS.writeFileSync(
      entry,
      `import { once } from "node:events";
       import { Worker } from "node:worker_threads";
       const worker = new Worker("require('node:worker_threads').parentPort.postMessage('ready')", { eval: true });
       console.log((await once(worker, "message"))[0]);`,
    );
    expect(run().stdout.trim()).toBe("ready");
    const escape = NodePath.join(f.temp, "escape.mjs");
    NodeFS.writeFileSync(escape, "console.log('escaped')");
    for (const code of [
      `import ${JSON.stringify(escape)}`,
      `import {createRequire} from 'node:module'; createRequire(import.meta.url)(${JSON.stringify(escape)})`,
    ]) {
      NodeFS.writeFileSync(entry, code);
      const result = run();
      expect(result.status).not.toBe(0);
      expect(result.stderr).toContain("outside verified artifact");
      expect(result.stdout).toBe("");
    }
  });

  it.each(["desktopVersion", "arch", "electronVersion", "persistenceSha256"] as const)(
    "rejects incompatible %s",
    (key) => {
      using f = fixture();
      expect(() =>
        verifyArtifact(
          f.directory,
          f.digest,
          { ...f.compatibility, [key]: "different" },
          f.publicKey,
        ),
      ).toThrow("Incompatible");
    },
  );

  it.each(["modified", "extra", "missing", "symlink", "manifest"])(
    "rejects %s code on every spawn",
    (kind) => {
      using f = fixture();
      const session = f.make();
      expect(session.resolve()).toBeDefined();
      session.onReady();
      const entry = NodePath.join(f.directory, "payload/apps/server/dist/bin.mjs");
      if (kind === "modified") NodeFS.writeFileSync(entry, "tampered");
      if (kind === "extra")
        NodeFS.writeFileSync(NodePath.join(f.directory, "payload/extra.node"), "tampered");
      if (kind === "missing") NodeFS.rmSync(entry);
      if (kind === "symlink") {
        NodeFS.rmSync(entry);
        NodeFS.symlinkSync(NodePath.join(f.tree, "apps/server/dist/bin.mjs"), entry);
      }
      if (kind === "manifest")
        NodeFS.appendFileSync(NodePath.join(f.directory, "manifest.json"), " ");
      expect(session.resolve()).toBeUndefined();
      expect(f.warnings.length).toBeGreaterThan(0);
    },
  );

  it("rejects malformed pins and symlinked artifact ancestors", () => {
    using f = fixture();
    NodeFS.writeFileSync(f.pinPath, JSON.stringify({ manifestSha256: "../tree" }));
    expect(f.make().resolve()).toBeUndefined();
    const alias = NodePath.join(f.temp, "alias");
    NodeFS.symlinkSync(f.directory, alias);
    expect(() => verifyArtifact(alias, f.digest, f.compatibility, f.publicKey)).toThrow(
      "real directory",
    );
  });
});
