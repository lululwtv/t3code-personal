import { ProviderDriverKind, type CodexSettings } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { parse as parseToml } from "smol-toml";
import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import { resolveCodexLaunchArgs } from "../codexLaunchArgs.ts";
// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeCrypto from "node:crypto";
import * as Path from "effect/Path";

import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";

export class CodexRuntimeHomeError extends Schema.TaggedError<CodexRuntimeHomeError>()(
  "CodexRuntimeHomeError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}

export interface CodexHomeLayout {
  readonly mode: "direct" | "authOverlay";
  readonly sharedHomePath: string;
  readonly effectiveHomePath: string | undefined;
  readonly continuationKey: string;
}

function resolveHomePath(path: Path.Path, home: string, value: string | undefined): string {
  const expanded =
    value && value.trim().length > 0 ? expandHomePath(value, home) : path.join(home, ".codex");
  return path.resolve(expanded);
}

export const resolveCodexHomeLayout = Effect.fn("resolveCodexHomeLayout")(function* (
  config: CodexSettings,
): Effect.fn.Return<CodexHomeLayout, never, Path.Path> {
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const sharedHomePath = resolveHomePath(path, home, config.homePath);
  const shadowHomePath = config.shadowHomePath.trim();
  if (shadowHomePath.length === 0) {
    return {
      mode: "direct",
      sharedHomePath,
      effectiveHomePath: config.homePath.trim().length > 0 ? sharedHomePath : undefined,
      continuationKey: `codex:home:${sharedHomePath}`,
    };
  }

  const effectiveHomePath = path.resolve(expandHomePath(shadowHomePath, home));
  return {
    mode: "authOverlay",
    sharedHomePath,
    effectiveHomePath,
    continuationKey: `codex:home:${sharedHomePath}`,
  };
});

export function codexContinuationIdentity(layout: CodexHomeLayout) {
  return {
    driverKind: ProviderDriverKind.make("codex"),
    continuationKey: layout.continuationKey,
  };
}

export interface CodexRuntimeHome extends CodexHomeLayout {
  readonly stateDir: string;
  readonly effectiveHomePath: string;
  readonly accountHome: string;
  readonly legacyHome: string | undefined;
  readonly managed: boolean;
  readonly authLaunchArgs: string;
}

export const resolveCodexRuntimeHome = Effect.fn("resolveCodexRuntimeHome")(function* (
  stateDir: string,
  instanceId: string,
  settings: CodexSettings,
  environment: NodeJS.ProcessEnv,
) {
  const managed = settings.setupMode === "managed";
  const config =
    !managed && !settings.homePath.trim() && environment.CODEX_HOME?.trim()
      ? { ...settings, homePath: environment.CODEX_HOME }
      : settings;
  const origin = yield* resolveCodexHomeLayout(config);
  const hash = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");
  const safeId = /^[a-zA-Z0-9_-]{1,100}$/.test(instanceId) ? instanceId : `id.${hash(instanceId)}`;
  const legacyHome =
    origin.mode === "authOverlay"
      ? origin.effectiveHomePath
      : managed && instanceId !== "codex" && safeId === instanceId
        ? NodePath.join(stateDir, "providers", "codex", instanceId, "shadow")
        : undefined;
  const accountHome = legacyHome ?? origin.sharedHomePath;
  const effectiveHomePath = NodePath.join(
    stateDir,
    "providers",
    "codex",
    "runtime-v1",
    hash(origin.sharedHomePath),
    safeId,
    hash(accountHome),
  );
  return {
    ...origin,
    stateDir,
    effectiveHomePath,
    accountHome,
    legacyHome,
    managed,
    authLaunchArgs: resolveCodexLaunchArgs(config.launchArgs, environment),
  } satisfies CodexRuntimeHome;
});

export function codexRuntimeEnvironment(layout: CodexRuntimeHome, environment: NodeJS.ProcessEnv) {
  const runtime: NodeJS.ProcessEnv = {
    ...environment,
    CODEX_HOME: layout.effectiveHomePath,
    CODEX_SQLITE_HOME: layout.effectiveHomePath,
  };
  // The caller has already resolved the ambient launch override into its settings.
  delete runtime.T3CODE_CODEX_LAUNCH_ARGS;
  return runtime;
}

const quoteSetting = (setting: string) => `-c "${setting.replace(/["\\$`]/g, "\\$&")}"`;

export function codexStorageLaunchArgs(directory: string, launchArgs: string) {
  return [
    launchArgs,
    quoteSetting(`sqlite_home=${JSON.stringify(directory)}`),
    quoteSetting(`log_dir=${JSON.stringify(NodePath.join(directory, "log"))}`),
  ]
    .filter(Boolean)
    .join(" ");
}

export function codexRuntimeLaunchArgs(layout: CodexRuntimeHome, launchArgs: string) {
  const bundled = NodePath.join(
    layout.effectiveHomePath,
    ".tmp",
    "bundled-marketplaces",
    "openai-bundled",
  );
  const override = quoteSetting(`marketplaces.openai-bundled.source=${JSON.stringify(bundled)}`);
  return codexStorageLaunchArgs(
    layout.effectiveHomePath,
    [override, launchArgs].filter(Boolean).join(" "),
  );
}

export function hasFsCode(error: unknown, code: string) {
  return error instanceof Error && "code" in error && error.code === code;
}

async function existingPath(path: string): Promise<string> {
  try {
    return await NodeFSP.realpath(path);
  } catch (error) {
    if (!hasFsCode(error, "ENOENT")) throw error;
    const entry = await NodeFSP.lstat(path).catch((cause) => {
      if (!hasFsCode(cause, "ENOENT")) throw cause;
    });
    if (entry && !entry.isSymbolicLink()) return NodeFSP.realpath(path);
    if (entry) throw new CodexRuntimeHomeError({ message: `Dangling link at ${path}` });
    return NodePath.join(await existingPath(NodePath.dirname(path)), NodePath.basename(path));
  }
}

export async function privateDirectory(parent: string, name: string) {
  const dir = NodePath.join(parent, name);
  await NodeFSP.mkdir(dir, { mode: 0o700 }).catch((error) => {
    if (!hasFsCode(error, "EEXIST")) throw error;
  });
  if (!(await NodeFSP.lstat(dir)).isDirectory())
    throw new CodexRuntimeHomeError({ message: `Expected a private directory at ${dir}` });
  return dir;
}

const references = [
  "AGENTS.md",
  "AGENTS.override.md",
  "skills",
  "plugins",
  "agents",
  "rules",
  "prompts",
  "hooks.json",
  "hooks",
  "config.d",
  "config.defaults.toml",
  ".credentials.json",
] as const;

async function reference(target: string, link: string, type: "file" | "dir") {
  try {
    await NodeFSP.symlink(target, link, type);
  } catch (error) {
    if (!hasFsCode(error, "EEXIST") || (await NodeFSP.readlink(link)) !== target) throw error;
  }
}

async function authHome(layout: CodexRuntimeHome, sourceConfig: Buffer | undefined) {
  // Codex keys OS credentials by the canonical home path. Settings sign-in must use the
  // runtime's identity for keyring-only accounts. Existing file credentials keep their origin.
  const setting = "cli_auth_credentials_store";
  let mode: unknown;
  if (sourceConfig) {
    try {
      mode = parseToml(sourceConfig.toString("utf8"))[setting];
    } catch {
      /* Codex reports invalid config through its normal setup check. */
    }
  }
  const args = tokenizeCliArgs(layout.authLaunchArgs);
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]!;
    const override =
      arg === "-c" || arg === "--config" ? args[++i] : arg.replace(/^(?:--config=|-c=?)/, "");
    if (!override || override === arg || !override.startsWith(setting + "=")) continue;
    mode = override.slice(setting.length + 1).replace(/^["']|["']$/g, "");
  }
  if (mode === "keyring") return layout.effectiveHomePath;
  // Auto can fall back to a real private file when the OS keyring is unavailable.
  // A later login in another home must neither replace that credential nor split its lock.
  for (const name of ["auth.json", "auth.lock"]) {
    const local = await NodeFSP.lstat(NodePath.join(layout.effectiveHomePath, name)).catch(
      (error) => {
        if (!hasFsCode(error, "ENOENT")) throw error;
      },
    );
    if (local?.isFile()) return layout.effectiveHomePath;
  }
  if (mode === "auto") {
    const existing = await NodeFSP.stat(NodePath.join(layout.accountHome, "auth.json")).catch(
      (error) => {
        if (!hasFsCode(error, "ENOENT")) throw error;
      },
    );
    if (!existing?.isFile()) return layout.effectiveHomePath;
  }
  return layout.accountHome;
}

async function readConfig(layout: CodexRuntimeHome) {
  return NodeFSP.readFile(NodePath.join(layout.sharedHomePath, "config.toml")).catch((error) => {
    if (!hasFsCode(error, "ENOENT")) throw error;
    return undefined;
  });
}

export const resolveCodexAuthHome = (layout: CodexRuntimeHome) =>
  Effect.tryPromise({
    try: async () => authHome(layout, await readConfig(layout)),
    catch: (cause) =>
      new CodexRuntimeHomeError({ message: "Could not select the Codex credential home.", cause }),
  });

export const prepareCodexRuntimeHome = (layout: CodexRuntimeHome) =>
  Effect.tryPromise({
    catch: (cause) =>
      new CodexRuntimeHomeError({
        message: "Could not prepare the private Codex runtime home.",
        cause,
      }),
    try: async () => {
      const { stateDir, effectiveHomePath: home, sharedHomePath: origin } = layout;
      const destination = await existingPath(home);
      for (const source of new Set([origin, layout.accountHome])) {
        const real = await existingPath(source);
        if (
          destination === real ||
          destination.startsWith(real + NodePath.sep) ||
          real.startsWith(destination + NodePath.sep)
        )
          throw new CodexRuntimeHomeError({ message: "Codex runtime and account homes overlap." });
      }
      await NodeFSP.mkdir(stateDir, { recursive: true, mode: 0o700 });
      let directory = stateDir;
      for (const part of NodePath.relative(stateDir, home).split(NodePath.sep)) {
        directory = await privateDirectory(directory, part);
      }
      const allowedLinks = new Set<string>(references);
      const sourceConfig = await readConfig(layout);
      const useOriginAuth =
        !layout.managed && (await authHome(layout, sourceConfig)) === layout.accountHome;
      if (useOriginAuth) {
        for (const name of ["auth.json", "auth.lock"]) {
          if (
            layout.legacyHome &&
            (
              await NodeFSP.lstat(NodePath.join(layout.accountHome, name)).catch((error) => {
                if (!hasFsCode(error, "ENOENT")) throw error;
              })
            )?.isSymbolicLink()
          )
            throw new CodexRuntimeHomeError({
              message: `Unexpected symlink in Codex auth overlay: ${name}`,
            });
          allowedLinks.add(name);
          await reference(
            NodePath.join(layout.accountHome, name),
            NodePath.join(home, name),
            "file",
          );
        }
      }
      if (!useOriginAuth) {
        for (const name of ["auth.json", "auth.lock"]) {
          const entry = NodePath.join(home, name);
          const target = await NodeFSP.readlink(entry).catch((error) => {
            if (
              !hasFsCode(error, "ENOENT") &&
              !hasFsCode(error, "EINVAL") &&
              !hasFsCode(error, "UNKNOWN")
            )
              throw error;
          });
          if (target === NodePath.join(layout.accountHome, name))
            await NodeFSP.unlink(entry).catch((error) => {
              if (!hasFsCode(error, "ENOENT")) throw error;
            });
        }
      }
      for (const entry of await NodeFSP.readdir(home, { withFileTypes: true })) {
        if (entry.isSymbolicLink() && !allowedLinks.has(entry.name))
          throw new CodexRuntimeHomeError({
            message: `Unexpected Codex runtime symlink: ${entry.name}`,
          });
      }
      for (const name of references) {
        const source = NodePath.join(origin, name);
        const info = await NodeFSP.stat(source).catch((error) => {
          if (!hasFsCode(error, "ENOENT")) throw error;
        });
        if (info)
          await reference(source, NodePath.join(home, name), info.isDirectory() ? "dir" : "file");
      }
      const bundled = NodePath.join(origin, ".tmp", "bundled-marketplaces", "openai-bundled");
      if (
        (
          await NodeFSP.stat(bundled).catch((error) => {
            if (!hasFsCode(error, "ENOENT")) throw error;
          })
        )?.isDirectory()
      ) {
        const marketplaces = await privateDirectory(
          await privateDirectory(home, ".tmp"),
          "bundled-marketplaces",
        );
        await reference(bundled, NodePath.join(marketplaces, "openai-bundled"), "dir");
      }
      // Codex rewrites config.toml (e.g. trust prompts). Give it a private copy, refreshed when
      // the source changes, without discarding edits made by the running instance in between.
      const digest = sourceConfig
        ? NodeCrypto.createHash("sha256").update(sourceConfig).digest("hex")
        : "missing";
      const marker = `# T3 Codex source config: ${digest}\n`;
      const configPath = NodePath.join(home, "config.toml");
      const previous = await NodeFSP.readFile(configPath, "utf8").catch((error) => {
        if (!hasFsCode(error, "ENOENT")) throw error;
      });
      if (
        previous?.startsWith(marker) ||
        (!sourceConfig && !previous?.startsWith("# T3 Codex source config: "))
      )
        return;
      const temp = NodePath.join(home, `.tmp-${NodeCrypto.randomUUID()}`);
      try {
        await NodeFSP.writeFile(
          temp,
          Buffer.concat([Buffer.from(marker), sourceConfig ?? Buffer.alloc(0)]),
          { mode: 0o600, flag: "wx" },
        );
        await NodeFSP.rename(temp, configPath);
      } finally {
        await NodeFSP.rm(temp, { force: true });
      }
    },
  });
export { ensureCodexRuntimeSession } from "./CodexRuntimeSession.ts";
