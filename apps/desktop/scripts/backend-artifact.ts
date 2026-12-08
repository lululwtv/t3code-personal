import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import {
  persistenceDigest,
  directoryChain,
  produceArtifact,
  verifyArtifact,
  writeState,
} from "../src/backend/DesktopBackendArtifact.ts";

const [command, ...args] = process.argv.slice(2);
if (command === "public-key" && args.length === 2) {
  const [privateKeyPath, output] = args as [string, string];
  const key = NodeCrypto.createPublicKey(
    NodeCrypto.createPrivateKey(NodeFS.readFileSync(privateKeyPath)),
  );
  if (key.asymmetricKeyType !== "ed25519") throw new Error("Expected Ed25519 key");
  NodeFS.writeFileSync(output, key.export({ type: "spki", format: "pem" }), { flag: "wx" });
} else if (command === "produce" && args.length === 8) {
  const [
    tree,
    output,
    version,
    desktopVersion,
    arch,
    electronVersion,
    persistenceRoot,
    privateKeyPath,
  ] = args as [string, string, string, string, string, string, string, string];
  const compatibility = {
    desktopVersion,
    arch,
    electronVersion,
    persistenceSha256: persistenceDigest(persistenceRoot),
  };
  const manifestSha256 = produceArtifact({ tree, output, version, compatibility, privateKeyPath });
  console.log(JSON.stringify({ manifestSha256, compatibility }));
} else if (command === "stage" && args.length === 3) {
  const [artifact, publicKeyPath, baseDir] = args as [string, string, string];
  const bytes = NodeFS.readFileSync(NodePath.join(artifact, "manifest.json"));
  const digest = NodeCrypto.createHash("sha256").update(bytes).digest("hex");
  const compatibility = JSON.parse(bytes.toString());
  const publicKey = NodeFS.readFileSync(publicKeyPath, "utf8");
  verifyArtifact(artifact, digest, compatibility, publicKey);
  const root = NodePath.join(baseDir, "desktop-backend");
  NodeFS.mkdirSync(NodePath.join(root, "artifacts"), { recursive: true });
  directoryChain(NodePath.join(root, "artifacts"));
  const staging = NodeFS.mkdtempSync(NodePath.join(root, "artifacts", ".stage-"));
  try {
    NodeFS.cpSync(artifact, staging, { recursive: true });
    verifyArtifact(staging, digest, compatibility, publicKey);
    const destination = NodePath.join(root, "artifacts", digest);
    if (NodeFS.existsSync(destination))
      verifyArtifact(destination, digest, compatibility, publicKey);
    else NodeFS.renameSync(staging, destination);
    writeState(NodePath.join(root, "selection.json"), { digest, id: NodeCrypto.randomUUID() });
  } finally {
    NodeFS.rmSync(staging, { recursive: true, force: true });
  }
  console.log(
    "Staged. Restart the whole app to activate; the packaged public key must verify this release.",
  );
} else {
  throw new Error(
    "Usage: backend-artifact.ts public-key PRIVATE_KEY OUT | produce TREE OUT VERSION DESKTOP_VERSION ARCH ELECTRON_VERSION PERSISTENCE_SOURCE PRIVATE_KEY | stage ARTIFACT PACKAGED_PUBLIC_KEY BASE_DIR",
  );
}
