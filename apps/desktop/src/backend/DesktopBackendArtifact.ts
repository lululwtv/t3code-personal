// @effect-diagnostics nodeBuiltinImport:off
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

const ENTRY = "apps/server/dist/bin.mjs";
const HASH = /^[a-f0-9]{64}$/;
const sha256 = (bytes: string | Uint8Array) =>
  NodeCrypto.createHash("sha256").update(bytes).digest("hex");

export interface ArtifactCompatibility {
  readonly desktopVersion: string;
  readonly arch: string;
  readonly electronVersion: string;
  readonly persistenceSha256: string;
}

interface ArtifactManifest extends ArtifactCompatibility {
  readonly format: 1;
  readonly version: string;
  readonly files: Record<string, string>;
}

export function directoryChain(directory: string): void {
  for (let current = NodePath.resolve(directory); ; current = NodePath.dirname(current)) {
    if (!NodeFS.lstatSync(current).isDirectory())
      throw new Error(`Not a real directory: ${current}`);
    if (NodePath.dirname(current) === current) return;
  }
}

function artifactFiles(root: string): Record<string, string> {
  directoryChain(root);
  const files: Record<string, string> = Object.create(null);
  function walk(directory: string, prefix: string) {
    for (const name of NodeFS.readdirSync(directory).sort()) {
      const absolute = NodePath.join(directory, name);
      const relative = prefix + name;
      const stat = NodeFS.lstatSync(absolute);
      if (stat.isDirectory()) walk(absolute, `${relative}/`);
      else if (stat.isFile()) files[relative] = sha256(NodeFS.readFileSync(absolute));
      else throw new Error(`Unsupported artifact entry: ${relative}`);
    }
  }
  walk(root, "");
  return files;
}

export const persistenceDigest = (root: string) => sha256(JSON.stringify(artifactFiles(root)));

export function verifyArtifact(
  directory: string,
  digest: string,
  compatibility: ArtifactCompatibility,
  publicKey: string | NodeCrypto.KeyObject,
): { readonly entryPath: string; readonly version: string } {
  if (!HASH.test(digest)) throw new Error("Invalid artifact pin");
  directoryChain(directory);
  const manifestPath = NodePath.join(directory, "manifest.json");
  if (!NodeFS.lstatSync(manifestPath).isFile()) throw new Error("Manifest is not a regular file");
  const bytes = NodeFS.readFileSync(manifestPath);
  if (sha256(bytes) !== digest) throw new Error("Artifact manifest does not match trusted pin");
  const key = typeof publicKey === "string" ? NodeCrypto.createPublicKey(publicKey) : publicKey;
  if (key.asymmetricKeyType !== "ed25519") throw new Error("Expected Ed25519 public key");
  const signaturePath = NodePath.join(directory, "manifest.sig");
  if (
    !NodeFS.lstatSync(signaturePath).isFile() ||
    !NodeCrypto.verify(null, bytes, key, NodeFS.readFileSync(signaturePath))
  )
    throw new Error("Artifact signature verification failed");
  const manifest = JSON.parse(bytes.toString()) as ArtifactManifest;
  if (
    manifest.format !== 1 ||
    typeof manifest.version !== "string" ||
    manifest.version.length === 0 ||
    (["desktopVersion", "arch", "electronVersion", "persistenceSha256"] as const).some(
      (key) => manifest[key] !== compatibility[key],
    )
  )
    throw new Error("Incompatible desktop backend artifact");
  const files = artifactFiles(NodePath.join(directory, "payload"));
  if (
    !files[ENTRY] ||
    !manifest.files ||
    Object.keys(files).length !== Object.keys(manifest.files).length ||
    Object.entries(files).some(([name, hash]) => manifest.files[name] !== hash)
  )
    throw new Error("Artifact payload verification failed");
  return { entryPath: NodePath.join(directory, "payload", ENTRY), version: manifest.version };
}

export function produceArtifact(input: {
  readonly tree: string;
  readonly output: string;
  readonly version: string;
  readonly compatibility: ArtifactCompatibility;
  readonly privateKeyPath: string;
}): string {
  const privateKey = NodeCrypto.createPrivateKey(NodeFS.readFileSync(input.privateKeyPath));
  if (privateKey.asymmetricKeyType !== "ed25519") throw new Error("Expected Ed25519 private key");
  const files = artifactFiles(input.tree);
  const manifest: ArtifactManifest = {
    format: 1,
    version: input.version,
    ...input.compatibility,
    files,
  };
  const bytes = JSON.stringify(manifest);
  const digest = sha256(bytes);
  const directory = NodePath.join(input.output, digest);
  NodeFS.mkdirSync(directory, { recursive: true });
  directoryChain(directory);
  if (NodeFS.existsSync(NodePath.join(directory, "payload")))
    throw new Error("Artifact already exists");
  NodeFS.cpSync(input.tree, NodePath.join(directory, "payload"), { recursive: true });
  NodeFS.writeFileSync(NodePath.join(directory, "manifest.json"), bytes, { flag: "wx" });
  NodeFS.writeFileSync(
    NodePath.join(directory, "manifest.sig"),
    NodeCrypto.sign(null, Buffer.from(bytes), privateKey),
    { flag: "wx" },
  );
  verifyArtifact(directory, digest, input.compatibility, NodeCrypto.createPublicKey(privateKey));
  return digest;
}

export function writeState(file: string, value: unknown): void {
  directoryChain(NodePath.dirname(file));
  const staging = `${file}.${NodeCrypto.randomUUID()}`;
  const fd = NodeFS.openSync(staging, "wx", 0o600);
  try {
    NodeFS.writeFileSync(fd, JSON.stringify(value));
    NodeFS.fsyncSync(fd);
  } finally {
    NodeFS.closeSync(fd);
  }
  NodeFS.renameSync(staging, file);
  const parent = NodeFS.openSync(NodePath.dirname(file), "r");
  try {
    NodeFS.fsyncSync(parent);
  } finally {
    NodeFS.closeSync(parent);
  }
}

// Selection is frozen for this app session; staging only takes effect on the next whole-app launch.
export class DesktopBackendArtifact {
  private selected: { digest: string; ready: boolean } | undefined;
  private initialized = false;
  private selectionId: string | undefined;
  private ready: string[] = [];
  private readonly stateFile: string;

  private readonly input: {
    readonly root: string;
    readonly publicKeyPath: string;
    readonly compatibility: ArtifactCompatibility;
    readonly warn: (error: unknown) => void;
  };

  constructor(input: {
    readonly root: string;
    readonly publicKeyPath: string;
    readonly compatibility: ArtifactCompatibility;
    readonly warn: (error: unknown) => void;
  }) {
    this.input = input;
    this.stateFile = NodePath.join(input.root, "state.json");
  }

  private verify(digest: string) {
    directoryChain(NodePath.dirname(this.input.publicKeyPath));
    if (!NodeFS.lstatSync(this.input.publicKeyPath).isFile())
      throw new Error("Invalid public key file");
    return verifyArtifact(
      NodePath.join(this.input.root, "artifacts", digest),
      digest,
      this.input.compatibility,
      NodeFS.readFileSync(this.input.publicKeyPath, "utf8"),
    );
  }

  private fallback() {
    this.selected = undefined;
    for (const digest of this.ready) {
      try {
        const artifact = this.verify(digest);
        this.selected = { digest, ready: true };
        return artifact;
      } catch (error) {
        this.input.warn(error);
      }
    }
    return undefined;
  }

  resolve(): { readonly entryPath: string; readonly version: string } | undefined {
    try {
      if (!this.initialized) {
        this.initialized = true;
        if (!NodeFS.existsSync(this.input.root)) return undefined;
        directoryChain(this.input.root);
        let state;
        if (NodeFS.existsSync(this.stateFile)) {
          if (!NodeFS.lstatSync(this.stateFile).isFile()) throw new Error("Invalid artifact state");
          state = JSON.parse(NodeFS.readFileSync(this.stateFile, "utf8"));
          if (
            !Array.isArray(state.ready) ||
            state.ready.some((d: unknown) => typeof d !== "string" || !HASH.test(d))
          )
            throw new Error("Invalid ready artifacts");
          this.ready = state.ready;
        }
        const selectionPath = NodePath.join(this.input.root, "selection.json");
        if (!NodeFS.existsSync(selectionPath)) return this.fallback();
        if (!NodeFS.lstatSync(selectionPath).isFile())
          throw new Error("Invalid artifact selection");
        const selection = JSON.parse(NodeFS.readFileSync(selectionPath, "utf8"));
        if (
          typeof selection.id !== "string" ||
          typeof selection.digest !== "string" ||
          !HASH.test(selection.digest)
        )
          throw new Error("Invalid artifact selection");
        this.selectionId = selection.id;
        if (state?.selectionId === selection.id && state.status !== "ready") return this.fallback();
        const artifact = this.verify(selection.digest);
        const ready = this.ready[0] === selection.digest;
        if (!ready)
          writeState(this.stateFile, {
            selectionId: this.selectionId,
            status: "trial",
            ready: this.ready,
          });
        this.selected = { digest: selection.digest, ready };
        return artifact;
      }
      if (!this.selected) return undefined;
      return this.verify(this.selected.digest);
    } catch (error) {
      this.input.warn(error);
      return this.fallback();
    }
  }

  onReady(): void {
    if (!this.selected || this.selected.ready) return;
    try {
      const ready = [
        this.selected.digest,
        ...this.ready.filter((d) => d !== this.selected!.digest),
      ];
      writeState(this.stateFile, { selectionId: this.selectionId, status: "ready", ready });
      this.ready = ready;
      this.selected.ready = true;
    } catch (error) {
      this.input.warn(error);
    }
  }

  onStartupFailure(): void {
    if (!this.selected || this.selected.ready) return;
    this.selected = undefined;
    try {
      writeState(this.stateFile, {
        selectionId: this.selectionId,
        status: "failed",
        ready: this.ready,
      });
    } catch (error) {
      this.input.warn(error);
    }
    this.fallback();
  }
}
