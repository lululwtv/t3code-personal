// @effect-diagnostics nodeBuiltinImport:off
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts";
import * as NodeCrypto from "node:crypto";
import * as NodePath from "node:path";

// Spawned processes lack shell expansion and would treat literal ~/ paths as relative.
export function expandHomePath(value: string, home: string): string {
  if (!value) return value;
  if (value === "~") return home;
  if (value.startsWith("~/") || value.startsWith("~\\")) {
    return NodePath.join(home, value.slice(2));
  }
  return value;
}

const HOME_PATH_VARIABLES = new Set(["CODEX_HOME", "CLAUDE_CONFIG_DIR", "GROK_HOME"]);

export function expandHomeVariable(name: string, value: string, home: string): string {
  return HOME_PATH_VARIABLES.has(name) ? expandHomePath(value, home) : value;
}

// Both branded identifiers are validated slugs, including when loaded from persisted settings.
export function providerSessionDirectory(
  stateDir: string,
  driver: ProviderDriverKind,
  instanceId: ProviderInstanceId,
): string {
  // Case-only instance IDs must stay distinct even on a case-insensitive filesystem.
  const key = NodeCrypto.createHash("sha256").update(instanceId).digest("hex");
  return NodePath.resolve(stateDir, "providers", driver, key, "sessions");
}

export function workspaceSessionDirectory(instanceDirectory: string, workspace: string): string {
  return NodePath.join(
    instanceDirectory,
    NodeCrypto.createHash("sha256").update(workspace).digest("hex"),
  );
}
