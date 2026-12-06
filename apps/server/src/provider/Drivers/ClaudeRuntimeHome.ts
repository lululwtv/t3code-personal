// Atomic hard-link publication and lstat distinguish private files from symlinked native inputs.
// @effect-diagnostics nodeBuiltinImport:off
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import { lock } from "proper-lockfile";
import { fromLenientJson } from "@t3tools/shared/schemaJson";
import * as HostProcess from "@t3tools/shared/HostProcess";
import type { ClaudeSettings } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { claudeAccountConfigPath } from "../claudeResetCredits.ts";
import { makeClaudeContinuationGroupKey, resolveClaudeHomePath } from "./ClaudeHome.ts";

class ClaudeRuntimeHomeError extends Schema.TaggedError<ClaudeRuntimeHomeError>()(
  "ClaudeRuntimeHomeError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}

function hasCode(error: unknown, code: string): boolean {
  return error instanceof Error && "code" in error && error.code === code;
}

async function stat(file: string) {
  return NodeFSP.lstat(file).catch((error: unknown) => {
    if (!hasCode(error, "ENOENT")) throw error;
    return undefined;
  });
}

const digest = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");

function instanceDirectory(instanceId: string) {
  // Case-distinct instance IDs must also stay distinct on case-insensitive volumes.
  const label = instanceId.replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, 64);
  return `${label}-${digest(instanceId).slice(0, 16)}`;
}

export function resolveClaudeRuntimeHome(
  stateDir: string,
  instanceId: string,
  continuationGroupKey: string,
) {
  return NodePath.resolve(
    stateDir,
    "providers",
    "claude",
    instanceDirectory(instanceId),
    digest(continuationGroupKey),
  );
}

export function claudeRuntimeEnvironment(
  homePath: string,
  base: NodeJS.ProcessEnv,
): NodeJS.ProcessEnv {
  return {
    ...base,
    CLAUDE_CONFIG_DIR: homePath,
    CLAUDE_CODE_TMPDIR: base.CLAUDE_CODE_TMPDIR?.trim() || NodePath.join(homePath, "tmp"),
  };
}

async function directory(dir: string) {
  await NodeFSP.mkdir(dir, { mode: 0o700, recursive: true });
  if (!(await NodeFSP.lstat(dir)).isDirectory())
    throw new Error("Expected a private Claude directory.");
}

async function once(action: () => Promise<unknown>) {
  try {
    await action();
  } catch (error) {
    if (!hasCode(error, "EEXIST")) throw error;
  }
}

async function publishFile(target: string, write: (temp: string) => Promise<void>) {
  const dir = await NodeFSP.mkdtemp(NodePath.join(NodePath.dirname(target), ".t3-"));
  try {
    const temp = NodePath.join(dir, "file");
    await write(temp);
    await NodeFSP.chmod(temp, 0o600);
    await once(() => NodeFSP.link(temp, target));
  } finally {
    await NodeFSP.rm(dir, { recursive: true, force: true });
  }
}

function pick(value: unknown, keys: readonly string[]): Record<string, unknown> {
  if (!value || typeof value !== "object") return {};
  return Object.fromEntries(Object.entries(value).filter(([key]) => keys.includes(key)));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

// Persist only the structure and hashes of previously imported values. MCP definitions can contain credentials.
function fingerprint(value: unknown): unknown {
  if (value === undefined) return undefined;
  if (Array.isArray(value)) return value.map(itemHash);
  if (isRecord(value)) {
    return Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((key) => [key, fingerprint(value[key])]),
    );
  }
  return digest(JSON.stringify(value));
}

function itemHash(value: unknown): string {
  return digest(JSON.stringify(fingerprint(value)));
}

function mergeNativeChanges(previous: unknown, incoming: unknown, current: unknown): unknown {
  if (NodeUtil.isDeepStrictEqual(previous, fingerprint(incoming))) return current;
  if (NodeUtil.isDeepStrictEqual(previous, fingerprint(current))) return incoming;
  if (
    isRecord(current) &&
    (isRecord(previous) || previous === undefined) &&
    (isRecord(incoming) || incoming === undefined)
  ) {
    const merged = new Map(Object.entries(current));
    for (const key of new Set([...Object.keys(previous ?? {}), ...Object.keys(incoming ?? {})])) {
      const value = mergeNativeChanges(
        previous && Object.hasOwn(previous, key) ? previous[key] : undefined,
        incoming && Object.hasOwn(incoming, key) ? incoming[key] : undefined,
        merged.get(key),
      );
      if (value === undefined) merged.delete(key);
      else merged.set(key, value);
    }
    return merged.size || incoming !== undefined ? Object.fromEntries(merged) : undefined;
  }
  if (
    Array.isArray(current) &&
    (Array.isArray(previous) || previous === undefined) &&
    (Array.isArray(incoming) || incoming === undefined)
  ) {
    const old = new Set(previous);
    const next = new Set(incoming?.map(itemHash));
    const kept = current.filter((item) => !old.has(itemHash(item)) || next.has(itemHash(item)));
    const existing = new Set(kept.map(itemHash));
    for (const item of incoming ?? []) {
      const key = itemHash(item);
      if (!old.has(key) && !existing.has(key)) kept.push(item);
    }
    return kept.length || incoming !== undefined ? kept : undefined;
  }
  // A T3 edit (including deletion) to the same scalar takes precedence.
  return current;
}

const decodeSettings = Schema.decodeUnknownSync(fromLenientJson(Schema.Unknown));

async function readJson(file: string): Promise<unknown> {
  try {
    const raw = await NodeFSP.readFile(file, "utf8");
    try {
      return NodePath.basename(file) === "settings.json" ? decodeSettings(raw) : JSON.parse(raw);
    } catch {
      throw new Error(`Invalid JSON in Claude configuration file ${NodePath.basename(file)}.`);
    }
  } catch (error) {
    if (!hasCode(error, "ENOENT")) throw error;
    return undefined;
  }
}

async function writeJson(file: string, value: unknown) {
  if (value === undefined) {
    await NodeFSP.rm(file, { force: true });
    return;
  }
  const temp = NodePath.join(NodePath.dirname(file), ".t3-" + NodeCrypto.randomUUID());
  try {
    await NodeFSP.writeFile(temp, JSON.stringify(value), { flag: "wx", mode: 0o600 });
    await NodeFSP.rename(temp, file);
  } finally {
    await NodeFSP.rm(temp, { force: true });
  }
}

async function refreshJson(
  source: string,
  target: string,
  marker: string,
  project: (value: unknown) => unknown = (value) => value,
) {
  const incoming = project(await readJson(source));
  const stamp = fingerprint(incoming);
  const mutableSettings = NodePath.basename(target) === "settings.json";
  if (
    NodeUtil.isDeepStrictEqual(stamp, await readJson(marker)) &&
    !(mutableSettings && (await stat(target))?.isSymbolicLink())
  )
    return;
  const release = await lock(target, {
    realpath: false,
    retries: { retries: 10, minTimeout: 20, maxTimeout: 200 },
  });
  try {
    const linked = (await stat(target))?.isSymbolicLink();
    if (
      linked &&
      (!mutableSettings ||
        NodePath.resolve(NodePath.dirname(target), await NodeFSP.readlink(target)) !== source)
    ) {
      throw new Error("Expected a private Claude config file.");
    }
    const previous = await readJson(marker);
    const fresh = project(await readJson(source));
    const freshStamp = fingerprint(fresh);
    // Claude refuses permission saves through an earlier overlay’s settings symlink.
    if (linked) {
      await writeJson(target, fresh);
      await writeJson(marker, freshStamp);
      return;
    }
    if (NodeUtil.isDeepStrictEqual(freshStamp, previous)) return;
    const current = await readJson(target);
    const merged = mergeNativeChanges(previous, fresh, current);
    // An installed-plugin registry that still has local registrations needs its format version.
    if (
      fresh === undefined &&
      NodePath.basename(target) === "installed_plugins.json" &&
      isRecord(current) &&
      isRecord(merged) &&
      isRecord(merged.plugins) &&
      current.version !== undefined
    ) {
      merged.version = current.version;
    }
    if (!NodeUtil.isDeepStrictEqual(current, merged)) await writeJson(target, merged);
    await writeJson(marker, freshStamp);
  } finally {
    await release();
  }
}

function nativeAccountSettings(data: unknown) {
  if (!isRecord(data)) return undefined;
  const selectedKeys = [
    "mcpServers",
    "allowedTools",
    "enabledMcpjsonServers",
    "disabledMcpjsonServers",
    "enableAllProjectMcpServers",
    "disabledMcpServers",
    "enabledMcpServers",
  ];
  const config = pick(data, selectedKeys);
  if (isRecord(data.projects)) {
    const projects = Object.entries(data.projects).flatMap(([cwd, settings]) => {
      const selected = pick(settings, [...selectedKeys, "hasTrustDialogAccepted"]);
      return Object.keys(selected).length ? [[cwd, selected]] : [];
    });
    if (projects.length) config.projects = Object.fromEntries(projects);
  }
  return config;
}

async function prepareConfig(
  stateDir: string,
  home: string,
  origin: string,
  platform: NodeJS.Platform,
) {
  let current = NodePath.resolve(stateDir);
  for (const segment of NodePath.relative(current, home).split(NodePath.sep)) {
    current = NodePath.join(current, segment);
    await directory(current);
  }
  for (const name of [
    "projects",
    "tmp",
    "history.jsonl",
    "tasks",
    "file-history",
    "session-env",
    "todos",
    ".claude.json",
    ".credentials.json",
  ]) {
    if ((await stat(NodePath.join(home, name)))?.isSymbolicLink())
      throw new Error("Claude runtime state must be private.");
  }
  // Link named configuration inputs only. History, task lists, login and mutable indexes belong to T3.
  for (const name of [
    "keybindings.json",
    "CLAUDE.md",
    "rules",
    "skills",
    "agents",
    "commands",
    "hooks",
    "output-styles",
    "remote-settings.json",
  ]) {
    const source = NodePath.join(origin, name);
    const target = NodePath.join(home, name);
    if (await stat(target)) continue;
    const info = await NodeFSP.stat(source).catch((error: unknown) => {
      if (!hasCode(error, "ENOENT")) throw error;
      return undefined;
    });
    if (info) {
      try {
        await once(() => NodeFSP.symlink(source, target, info.isDirectory() ? "junction" : "file"));
      } catch (error) {
        // Windows can create directory junctions without the file-symlink privilege.
        if (platform !== "win32" || !info.isFile() || !hasCode(error, "EPERM")) throw error;
        await publishFile(target, (temp) => NodeFSP.copyFile(source, temp));
      }
    }
  }
  const plugins = NodePath.join(home, "plugins");
  await directory(plugins);
  for (const name of ["marketplaces", "cache", "synced"]) {
    const source = NodePath.join(origin, "plugins", name);
    const target = NodePath.join(plugins, name);
    if (!(await stat(target)) && (await stat(source))?.isDirectory()) {
      await once(() => NodeFSP.symlink(source, target, "junction"));
    }
  }
}

async function refreshConfig(home: string, origin: string, accountFile: string) {
  const plugins = NodePath.join(home, "plugins");
  const markers = NodePath.join(home, ".t3-native-config");
  await directory(markers);
  for (const name of ["installed_plugins.json", "known_marketplaces.json", "blocklist.json"]) {
    await refreshJson(
      NodePath.join(origin, "plugins", name),
      NodePath.join(plugins, name),
      NodePath.join(markers, name),
    );
  }
  const nativeSettings = NodePath.join(origin, "settings.json");
  const scopedSettings = NodePath.join(home, "settings.json");
  await refreshJson(nativeSettings, scopedSettings, NodePath.join(markers, "settings.json"));
  await refreshJson(
    accountFile,
    NodePath.join(home, ".claude.json"),
    NodePath.join(markers, "account.json"),
    nativeAccountSettings,
  );
}

// A native profile can contain years of unrelated session metadata. Check its file identity before parsing it on a turn.
function makeConfigRefresh(home: string, origin: string, accountFile: string) {
  const inputs = [
    accountFile,
    NodePath.join(origin, "settings.json"),
    ...["installed_plugins.json", "known_marketplaces.json", "blocklist.json"].map((name) =>
      NodePath.join(origin, "plugins", name),
    ),
  ];
  const markers = NodePath.join(home, ".t3-native-config");
  let stamp: string | undefined;
  let last: readonly string[] | undefined;
  return async () => {
    const current = await Promise.all(
      inputs.map(async (file) => {
        try {
          const info = await NodeFSP.stat(file, { bigint: true });
          return [info.dev, info.ino, info.size, info.ctimeNs, info.mtimeNs].join(":");
        } catch (error) {
          if (!hasCode(error, "ENOENT")) throw error;
          return "";
        }
      }),
    );
    if (stamp !== undefined && NodeUtil.isDeepStrictEqual(last, current)) return stamp;
    await refreshConfig(home, origin, accountFile);
    // Native revisions affect process reuse. Runtime-only changes such as saving an approval do not.
    stamp = digest(
      JSON.stringify(
        await Promise.all(
          [
            "account.json",
            "settings.json",
            "installed_plugins.json",
            "known_marketplaces.json",
            "blocklist.json",
          ].map((name) => readJson(NodePath.join(markers, name))),
        ),
      ),
    );
    last = current;
    return stamp;
  };
}

export const prepareClaudeRuntimeHome = Effect.fn("prepareClaudeRuntimeHome")(function* (input: {
  readonly stateDir: string;
  readonly instanceId: string;
  readonly config: Pick<ClaudeSettings, "homePath" | "enabled">;
  readonly environment: NodeJS.ProcessEnv;
}) {
  const originHome = yield* resolveClaudeHomePath(input.config, input.environment);
  const continuationGroupKey = yield* makeClaudeContinuationGroupKey(
    input.config,
    input.environment,
  );
  const homePath = resolveClaudeRuntimeHome(input.stateDir, input.instanceId, continuationGroupKey);
  const explicit = input.config.homePath.trim() || input.environment.CLAUDE_CONFIG_DIR?.trim();
  const accountFile = yield* claudeAccountConfigPath(explicit ? originHome : undefined);
  const refresh = Effect.tryPromise({
    try: makeConfigRefresh(homePath, originHome, accountFile),
    catch: (cause) =>
      new ClaudeRuntimeHomeError({ message: "Could not refresh Claude configuration.", cause }),
  });
  if (input.config.enabled) {
    const platform = yield* HostProcess.Platform;
    yield* Effect.tryPromise({
      try: () => prepareConfig(input.stateDir, homePath, originHome, platform),
      catch: (cause) =>
        new ClaudeRuntimeHomeError({
          message: "Could not initialize the Claude runtime home.",
          cause,
        }),
    });
    yield* refresh;
  }
  return { homePath, originHome, continuationGroupKey, refresh };
});

type ClaudeRuntimeHome = Effect.Success<ReturnType<typeof prepareClaudeRuntimeHome>>;

async function transcriptProject(home: string, id: string) {
  const projects = NodePath.join(home, "projects");
  if (!(await stat(projects))?.isDirectory()) return;
  for (const project of await NodeFSP.readdir(projects, { withFileTypes: true })) {
    if (
      project.isDirectory() &&
      (await stat(NodePath.join(projects, project.name, id + ".jsonl")))?.isFile()
    )
      return project.name;
  }
}

async function copyCompanions(source: string, target: string) {
  const info = await stat(source);
  if (info?.isFile()) {
    if (!(await stat(target))) await publishFile(target, (temp) => NodeFSP.copyFile(source, temp));
  } else if (info?.isDirectory()) {
    await directory(target);
    for (const name of await NodeFSP.readdir(source)) {
      await copyCompanions(NodePath.join(source, name), NodePath.join(target, name));
    }
  }
}

export const importClaudeRuntimeSession = Effect.fn("importClaudeRuntimeSession")(function* (
  layout: ClaudeRuntimeHome,
  sessionId: string,
  sourceInstanceId?: string | null,
  appThreadId?: string | null,
) {
  if (!/^[a-zA-Z0-9_-]{1,200}$/.test(sessionId))
    return yield* new ClaudeRuntimeHomeError({ message: "Invalid Claude session ID." });
  return yield* Effect.tryPromise({
    try: async () => {
      if (await transcriptProject(layout.homePath, sessionId)) return true;
      const group = NodePath.basename(layout.homePath);
      const root = NodePath.dirname(NodePath.dirname(layout.homePath));
      const sibling = sourceInstanceId
        ? NodePath.join(root, instanceDirectory(sourceInstanceId), group)
        : undefined;
      const sources =
        sibling && sibling !== layout.homePath ? [sibling, layout.originHome] : [layout.originHome];
      for (const source of sources) {
        const project = await transcriptProject(source, sessionId);
        if (!project) continue;
        const from = NodePath.join(source, "projects", project);
        const to = NodePath.join(layout.homePath, "projects", project);
        await directory(NodePath.dirname(to));
        await directory(to);
        await copyCompanions(NodePath.join(from, sessionId), NodePath.join(to, sessionId));
        for (const category of ["tasks", "file-history", "session-env"]) {
          const parent = NodePath.join(source, category);
          if (!(await stat(parent))?.isDirectory()) continue;
          const destination = NodePath.join(layout.homePath, category);
          await directory(destination);
          await copyCompanions(
            NodePath.join(parent, sessionId),
            NodePath.join(destination, sessionId),
          );
          if (category === "tasks" && appThreadId) {
            const threadList = appThreadId.replace(/[^a-zA-Z0-9_-]/g, "-");
            if (threadList !== sessionId) {
              await copyCompanions(
                NodePath.join(parent, threadList),
                NodePath.join(destination, threadList),
              );
            }
          }
        }
        const todos = NodePath.join(source, "todos");
        if ((await stat(todos))?.isDirectory()) {
          for (const entry of await NodeFSP.readdir(todos, { withFileTypes: true })) {
            if (
              entry.isFile() &&
              entry.name.startsWith(sessionId + "-agent-") &&
              entry.name.endsWith(".json")
            ) {
              const destination = NodePath.join(layout.homePath, "todos");
              await directory(destination);
              await copyCompanions(
                NodePath.join(todos, entry.name),
                NodePath.join(destination, entry.name),
              );
            }
          }
        }
        // Publish the transcript last, so an interrupted import can finish copying companions on retry.
        const name = sessionId + ".jsonl";
        await publishFile(NodePath.join(to, name), (temp) =>
          NodeFSP.copyFile(NodePath.join(from, name), temp),
        );
        return true;
      }
      return false;
    },
    catch: (cause) =>
      new ClaudeRuntimeHomeError({
        message: "Could not adopt the selected Claude session.",
        cause,
      }),
  });
});
