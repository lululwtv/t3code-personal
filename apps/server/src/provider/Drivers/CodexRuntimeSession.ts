// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeCrypto from "node:crypto";
import * as NodeZlib from "node:zlib";
import * as NodeStreamPromises from "node:stream/promises";
import * as Effect from "effect/Effect";
import { findNodeAtLocation, parseTree } from "jsonc-parser";
import {
  CodexRuntimeHomeError,
  type CodexRuntimeHome,
  hasFsCode,
  privateDirectory,
} from "./CodexHomeLayout.ts";

const uuid = "[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}";
const threadIdPattern = new RegExp(`^${uuid}$`, "i");
const rollout = new RegExp(`^rollout-[\\dT:-]+-(${uuid})(?:_(${uuid}))?\\.jsonl(?:\\.zst)?$`, "i");

async function entries(dir: string) {
  try {
    if (!(await NodeFSP.lstat(dir)).isDirectory()) return [];
    return await NodeFSP.readdir(dir, { withFileTypes: true });
  } catch (error) {
    if (hasFsCode(error, "ENOENT")) return [];
    throw error;
  }
}

type Candidate = { parts: string[]; name: string; thread: string; revision: string };
async function find(home: string, id: string, base: boolean) {
  const candidates: Candidate[] = [];
  async function visit(parts: string[]) {
    const depth = parts.length;
    const archive = parts[0] === "archived_sessions";
    for (const entry of await entries(NodePath.join(home, ...parts))) {
      if (!archive && depth < 4) {
        if (entry.isDirectory() && (depth === 1 ? /^\d{4}$/ : /^\d{2}$/).test(entry.name))
          await visit([...parts, entry.name]);
        continue;
      }
      const match = rollout.exec(entry.name);
      if (!match) continue;
      const thread = match[1]!;
      const revision = match[2] ?? thread;
      if ((base ? revision : thread) !== id) continue;
      if (!entry.isFile())
        throw new CodexRuntimeHomeError({ message: "Invalid Codex rollout file." });
      candidates.push({ parts, name: entry.name, thread, revision });
    }
  }
  await visit(["sessions"]);
  if (base || candidates.length === 0) await visit(["archived_sessions"]);
  return candidates.toSorted((a, b) => b.name.localeCompare(a.name))[0];
}

// A fork's offset counts bytes in its base, including the session_meta line. Replace
// only the UUID token so even multibyte text, escaped strings and whitespace keep their offsets.
async function replaceHeaderId(
  file: NodeFSP.FileHandle,
  header: string,
  fields: string[],
  id: string,
) {
  const tree = parseTree(header);
  const node = tree && findNodeAtLocation(tree, ["payload", ...fields]);
  if (!node || !threadIdPattern.test(node.value) || node.length !== id.length + 2) {
    throw new CodexRuntimeHomeError({ message: "Invalid UUID in Codex session header." });
  }
  await file.write(id, Buffer.byteLength(header.slice(0, node.offset + 1)), "utf8");
}

async function importRollout(
  source: string,
  target: string,
  candidate: Candidate,
  visited: Set<string>,
  prefixBytes?: number,
): Promise<string> {
  if (visited.has(candidate.name) || visited.size >= 64)
    throw new CodexRuntimeHomeError({ message: "Invalid Codex rollout ancestry." });
  visited.add(candidate.name);
  let directory = target;
  for (const part of prefixBytes === undefined ? candidate.parts : ["archived_sessions"])
    directory = await privateDirectory(directory, part);
  const staged = NodePath.join(directory, `.import-${NodeCrypto.randomUUID()}`);
  const sourcePath = NodePath.join(source, ...candidate.parts, candidate.name);
  const expected = NodePath.join(
    await NodeFSP.realpath(source),
    ...candidate.parts,
    candidate.name,
  );
  if ((await NodeFSP.realpath(sourcePath)) !== expected)
    throw new CodexRuntimeHomeError({ message: "Codex rollout traverses a symlink." });
  const input = await NodeFSP.open(
    sourcePath,
    NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NOFOLLOW ?? 0),
  );
  try {
    const before = await input.stat();
    if (!before.isFile())
      throw new CodexRuntimeHomeError({ message: "Expected a regular Codex rollout." });
    const prefixHash = NodeCrypto.createHash("sha256");
    const output = await NodeFSP.open(staged, "wx", 0o600);
    try {
      const read = input.createReadStream({ autoClose: false });
      const write = output.createWriteStream();
      const decoded = candidate.name.endsWith(".zst")
        ? read.compose(NodeZlib.createZstdDecompress())
        : read;
      if (prefixBytes === undefined) await NodeStreamPromises.pipeline(decoded, write);
      else {
        async function* prefix() {
          let remaining = prefixBytes!;
          for await (const data of decoded) {
            const chunk = Buffer.from(data);
            const part = chunk.subarray(0, remaining);
            prefixHash.update(part);
            yield part;
            remaining -= Math.min(chunk.length, remaining);
            if (!remaining) return;
          }
          if (remaining)
            throw new CodexRuntimeHomeError({ message: "Codex history base is incomplete." });
        }
        await NodeStreamPromises.pipeline(prefix(), write);
      }
    } finally {
      await output.close();
    }
    // Ending a prefix stream can close the input descriptor. Check the source pathname
    // and its original identity, including concurrent replacement, after the stream ends.
    const after = await NodeFSP.lstat(sourcePath);
    if (
      before.dev !== after.dev ||
      before.ino !== after.ino ||
      before.size !== after.size ||
      before.mtimeMs !== after.mtimeMs
    )
      throw new CodexRuntimeHomeError({
        message: "Codex session changed during import. Retry when its writer is idle.",
      });
    const stagedFile = await NodeFSP.open(staged, "r+");
    let revision = candidate.revision;
    let name = candidate.name.replace(/\.zst$/, "");
    try {
      const { buffer, bytesRead } = await stagedFile.read(Buffer.alloc(1024 * 1024));
      const end = buffer.subarray(0, bytesRead).indexOf(10);
      if (end < 0) throw new CodexRuntimeHomeError({ message: "Missing Codex session header." });
      const line = buffer.toString("utf8", 0, end);
      const header = JSON.parse(line);
      if (header?.type !== "session_meta" || header.payload?.id !== candidate.thread)
        throw new CodexRuntimeHomeError({
          message: "Codex session metadata does not match its rollout.",
        });
      const base = header.payload.history_base;
      if (base != null) {
        if (
          !threadIdPattern.test(base.thread_id) ||
          !Number.isSafeInteger(base.end_byte_offset) ||
          base.end_byte_offset < 0
        )
          throw new CodexRuntimeHomeError({ message: "Invalid Codex history base." });
        const parent = await find(source, base.thread_id, true);
        if (!parent) throw new CodexRuntimeHomeError({ message: "Codex history base is missing." });
        if (base.end_byte_offset > 0) {
          const parentId = await importRollout(
            source,
            target,
            parent,
            visited,
            prefixBytes === undefined && parent.thread === candidate.thread
              ? undefined
              : base.end_byte_offset,
          );
          if (parentId !== base.thread_id) {
            await replaceHeaderId(stagedFile, line, ["history_base", "thread_id"], parentId);
            prefixHash.update(parentId);
          }
        }
      }
      if (prefixBytes !== undefined) {
        // A partial ancestor is never the complete parent. Give its immutable prefix its own
        // archived identity, so a subsequent direct parent resume can import the entire rollout.
        const hex = prefixHash.digest("hex");
        revision = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-8${hex.slice(13, 16)}-a${hex.slice(17, 20)}-${hex.slice(20, 32)}`;
        await replaceHeaderId(stagedFile, line, ["id"], revision);
        if (header.payload.rollout_id != null)
          await replaceHeaderId(stagedFile, line, ["rollout_id"], revision);
        name = name.slice(0, name.indexOf(candidate.thread)) + revision + ".jsonl";
      }
    } finally {
      await stagedFile.close();
    }
    const destination = NodePath.join(directory, name);
    // Atomic, no-clobber publication lets concurrent resumes share the first complete copy.
    await NodeFSP.link(staged, destination).catch(async (error) => {
      if (!hasFsCode(error, "EEXIST")) throw error;
      const existing = await NodeFSP.lstat(destination);
      if (!existing.isFile() || (prefixBytes !== undefined && existing.size < prefixBytes))
        throw error;
    });
    return revision;
  } finally {
    await input.close();
    await NodeFSP.rm(staged, { force: true });
  }
}

export const ensureCodexRuntimeSession = (layout: CodexRuntimeHome, id: string) =>
  Effect.tryPromise({
    catch: (cause) =>
      new CodexRuntimeHomeError({ message: "Could not import the selected Codex rollout.", cause }),
    try: async () => {
      if (!threadIdPattern.test(id)) return;
      const home = layout.effectiveHomePath;
      const pending = NodePath.join(await privateDirectory(home, ".t3-imports"), id);
      const interrupted = await NodeFSP.lstat(pending).catch((error) => {
        if (!hasFsCode(error, "ENOENT")) throw error;
      });
      if (interrupted && !interrupted.isFile())
        throw new CodexRuntimeHomeError({ message: "Invalid pending Codex import." });
      if (!interrupted && (await find(home, id, false))) return;
      // Instances in this origin group advertise the same continuation identity.
      const group = NodePath.dirname(NodePath.dirname(home));
      const sources: string[] = [];
      for (const instance of await entries(group)) {
        if (!instance.isDirectory()) continue;
        const dir = NodePath.join(group, instance.name);
        for (const account of await entries(dir)) {
          if (account.isDirectory() && /^[a-f0-9]{64}$/.test(account.name))
            sources.push(NodePath.join(dir, account.name));
        }
      }
      if (layout.legacyHome) sources.push(layout.legacyHome);
      sources.push(layout.sharedHomePath);
      for (const source of new Set(sources)) {
        if (source === home) continue;
        const candidate = await find(source, id, false);
        if (candidate) {
          await NodeFSP.writeFile(pending, "", { flag: "wx", mode: 0o600 }).catch((error) => {
            if (!hasFsCode(error, "EEXIST")) throw error;
          });
          await importRollout(source, home, candidate, new Set());
          await NodeFSP.rm(pending, { force: true });
          return;
        }
      }
      if (interrupted)
        throw new CodexRuntimeHomeError({
          message: "Interrupted Codex import source is unavailable.",
        });
    },
  });
