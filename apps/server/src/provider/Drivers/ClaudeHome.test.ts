import { importClaudeRuntimeSession, prepareClaudeRuntimeHome } from "./ClaudeRuntimeHome.ts";
import { ClaudeSettings, ProviderInstanceId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { claudeUsageReader } from "./claudeUsage.ts";
import * as NodeOS from "node:os";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  makeClaudeCapabilitiesCacheKey,
  makeClaudeContinuationGroupKey,
  makeClaudeEnvironment,
  mergeClaudeProcessEnvironment,
  resolveClaudeHomePath,
} from "./ClaudeHome.ts";

const decodeSettings = Schema.decodeEffect(ClaudeSettings);

it.layer(NodeServices.layer)("ClaudeHome", (it) => {
  describe("Claude home resolution", () => {
    it.effect("resolves configured Claude HOME and stamps continuation/cache keys with it", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const homePath = "~/.claude-work";
        const resolved = path.resolve(NodeOS.homedir(), ".claude-work");

        expect(yield* resolveClaudeHomePath({ homePath })).toBe(resolved);
        expect((yield* makeClaudeEnvironment({ homePath })).CLAUDE_CONFIG_DIR).toBe(resolved);
        expect(yield* makeClaudeContinuationGroupKey({ homePath })).toBe(`claude:home:${resolved}`);
        expect(yield* makeClaudeCapabilitiesCacheKey({ binaryPath: "claude", homePath })).toBe(
          `claude\0${resolved}\0`,
        );
      }),
    );

    it.effect("uses inherited CLAUDE_CONFIG_DIR when homePath is empty", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const inherited = path.resolve("/tmp/claude-inherited");
        const environment = { CLAUDE_CONFIG_DIR: inherited };

        expect(yield* resolveClaudeHomePath({ homePath: "" }, environment)).toBe(inherited);
        expect(yield* makeClaudeContinuationGroupKey({ homePath: "" }, environment)).toBe(
          `claude:home:${inherited}`,
        );

        const explicit = path.resolve(NodeOS.homedir(), ".claude-work");
        expect(yield* resolveClaudeHomePath({ homePath: "~/.claude-work" }, environment)).toBe(
          explicit,
        );
      }),
    );
  });

  it.effect(
    "drops the launching Claude session and Electron's run-as-Node flag, and labels processes t3-code unless overridden, without reading settings while turned off",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const homePath = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-home-" });
        const host = {
          CLAUDE_CODE_ENTRYPOINT: "claude-desktop",
          CLAUDECODE: "1",
          CLAUDE_CODE_SESSION_ID: "host-session",
          CLAUDE_CODE_MESSAGING_SOCKET: "/tmp/host-claude.sock",
          CLAUDE_EFFORT: "high",
          ELECTRON_RUN_AS_NODE: "1",
          KEEP: "1",
        };
        const instance = [
          { name: "CLAUDE_CODE_ENTRYPOINT", value: "instance", sensitive: false },
          { name: "CLAUDE_EFFORT", value: "low", sensitive: false },
        ];

        expect(
          yield* mergeClaudeProcessEnvironment({ homePath, enabled: true }, undefined, host),
        ).toEqual({
          CLAUDE_CODE_ENTRYPOINT: "t3-code",
          KEEP: "1",
        });
        expect(
          yield* mergeClaudeProcessEnvironment({ homePath, enabled: true }, instance, host),
        ).toEqual({
          CLAUDE_CODE_ENTRYPOINT: "instance",
          CLAUDE_EFFORT: "low",
          KEEP: "1",
        });

        yield* fileSystem.writeFileString(
          path.join(homePath, "settings.json"),
          JSON.stringify({ env: { CLAUDE_CODE_ENTRYPOINT: "custom" } }),
        );
        expect(
          (yield* mergeClaudeProcessEnvironment({ homePath, enabled: true }, instance, host))
            .CLAUDE_CODE_ENTRYPOINT,
        ).toBe("custom");
        expect(
          (yield* mergeClaudeProcessEnvironment({ homePath, enabled: false }, instance, host))
            .CLAUDE_CODE_ENTRYPOINT,
        ).toBe("instance");
      }),
  );
});

it.layer(NodeServices.layer)("Claude runtime home", (it) => {
  it.effect(
    "refreshes changed native MCPs, permissions and plugins while preserving local sign-in and configuration",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped();
        const origin = path.join(root, "origin");
        yield* fs.makeDirectory(path.join(origin, "plugins"), { recursive: true });
        const profile = path.join(origin, ".claude.json");
        const registry = path.join(origin, "plugins", "installed_plugins.json");
        const native = {
          removed: { command: "remove" },
          changed: { command: "first" },
          locallyDisabled: { command: "disabled" },
        };
        yield* fs.writeFileString(
          profile,
          JSON.stringify({
            mcpServers: native,
            projects: { "/work": { allowedTools: ["Read", "Old"] } },
          }),
        );
        yield* fs.writeFileString(
          registry,
          JSON.stringify({ version: 2, plugins: { old: [{ scope: "user" }] } }),
        );
        const input = {
          stateDir: path.join(root, "state"),
          instanceId: "fixture",
          config: { enabled: true, homePath: origin },
          environment: {},
        };
        const layout = yield* prepareClaudeRuntimeHome(input);
        const target = path.join(layout.homePath, ".claude.json");
        const installed = path.join(layout.homePath, "plugins", "installed_plugins.json");
        const local = { command: "t3-only" };
        const auth = { emailAddress: "local-fixture" };
        yield* fs.writeFileString(
          target,
          JSON.stringify({
            mcpServers: { removed: native.removed, changed: native.changed, local },
            oauthAccount: auth,
            lastSessionId: "local-session",
            projects: {
              "/work": {
                allowedTools: ["Read", "Old", "T3Tool"],
                lastSessionId: "workspace-session",
              },
            },
          }),
        );
        yield* fs.writeFileString(
          installed,
          JSON.stringify({
            version: 2,
            plugins: { old: [{ scope: "user" }], local: [{ scope: "project" }] },
          }),
        );
        const added = { command: "new" };
        const changed = { command: "second" };
        yield* fs.writeFileString(
          profile,
          JSON.stringify({
            mcpServers: { added, changed, locallyDisabled: native.locallyDisabled },
            projects: { "/work": { allowedTools: ["Read", "New"] } },
            oauthAccount: { emailAddress: "native-fixture" },
            lastSessionId: "native-session",
          }),
        );
        yield* fs.writeFileString(
          registry,
          JSON.stringify({ version: 2, plugins: { added: [{ scope: "user" }] } }),
        );
        yield* Effect.all([prepareClaudeRuntimeHome(input), prepareClaudeRuntimeHome(input)], {
          concurrency: "unbounded",
        });
        expect(JSON.parse(yield* fs.readFileString(target))).toEqual({
          mcpServers: { added, changed, local },
          oauthAccount: auth,
          lastSessionId: "local-session",
          projects: {
            "/work": {
              allowedTools: ["Read", "T3Tool", "New"],
              lastSessionId: "workspace-session",
            },
          },
        });
        expect(JSON.parse(yield* fs.readFileString(installed))).toEqual({
          version: 2,
          plugins: { local: [{ scope: "project" }], added: [{ scope: "user" }] },
        });
        // User-scope permission edits are written by Claude itself; the source must stay untouched.
        const nativeSettings = path.join(origin, "settings.json");
        const localSettings = path.join(layout.homePath, "settings.json");
        yield* fs.writeFileString(
          nativeSettings,
          '{/* policy */"permissions":{"deny":["Bash"],},}',
        );
        const beforeLocalSave = yield* layout.refresh;
        yield* fs.writeFileString(
          localSettings,
          JSON.stringify({ permissions: { deny: ["Bash", "T3Local"] } }),
        );
        expect(yield* fs.readFileString(nativeSettings)).not.toContain("T3Local");
        expect(yield* layout.refresh).toBe(beforeLocalSave);
        const snapshot = JSON.parse(yield* fs.readFileString(profile));
        yield* fs.writeFileString(
          profile,
          JSON.stringify({ ...snapshot, lastSessionId: "another-native-chat" }),
        );
        expect(yield* layout.refresh).toBe(beforeLocalSave);
        yield* fs.writeFileString(
          nativeSettings,
          JSON.stringify({ permissions: { deny: ["Read"] } }),
        );
        yield* layout.refresh;
        expect(JSON.parse(yield* fs.readFileString(localSettings))).toEqual({
          permissions: { deny: ["T3Local", "Read"] },
        });
        yield* fs.remove(profile);
        yield* fs.remove(registry);
        yield* prepareClaudeRuntimeHome(input);
        expect(JSON.parse(yield* fs.readFileString(target))).toEqual({
          mcpServers: { local },
          oauthAccount: auth,
          lastSessionId: "local-session",
          projects: { "/work": { allowedTools: ["T3Tool"], lastSessionId: "workspace-session" } },
        });
        expect(JSON.parse(yield* fs.readFileString(installed))).toEqual({
          version: 2,
          plugins: { local: [{ scope: "project" }] },
        });
      }),
  );
  it.effect(
    "isolates each instance and account, seeds only configuration, and adopts only the selected history",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-claude-runtime-" });
        const origin = path.join(root, "native");
        const project = path.join(origin, "projects", "project");
        yield* fs.makeDirectory(path.join(project, "selected", "subagents"), { recursive: true });
        yield* fs.writeFileString(
          path.join(project, "selected", "subagents", "agent.jsonl"),
          "agent",
        );
        yield* fs.writeFileString(path.join(project, "selected.jsonl"), "native");
        yield* fs.writeFileString(path.join(project, "other.jsonl"), "other");
        yield* fs.writeFileString(path.join(origin, "history.jsonl"), "history");
        yield* fs.writeFileString(
          path.join(origin, "settings.json"),
          '{"permissions":{"deny":["Bash"]}}',
        );
        const mcpServers = { fixture: { command: "fixture" } };
        yield* fs.writeFileString(
          path.join(origin, ".claude.json"),
          JSON.stringify({
            mcpServers,
            projects: { "/work": { mcpServers, lastSessionId: "native" } },
            lastSessionId: "native",
            oauthAccount: { emailAddress: "fixture" },
          }),
        );
        const input = {
          stateDir: path.join(root, "state"),
          instanceId: "workClaude",
          config: { enabled: true, homePath: "" },
          environment: { CLAUDE_CONFIG_DIR: origin },
        };
        const first = yield* prepareClaudeRuntimeHome(input);
        const usageDirectories = claudeUsageReader.directories(
          {
            instanceId: ProviderInstanceId.make(input.instanceId),
            configured: true,
            config: yield* decodeSettings({}),
            stateDir: input.stateDir,
            environment: input.environment,
          },
          { awaitRefresh: true },
        );
        expect(yield* usageDirectories).toEqual([{ dir: path.join(origin, "projects") }]);

        const second = yield* prepareClaudeRuntimeHome({ ...input, instanceId: "another" });
        const otherAccount = yield* prepareClaudeRuntimeHome({
          ...input,
          config: { enabled: true, homePath: path.join(root, "other") },
        });
        expect(first.continuationGroupKey).toBe(second.continuationGroupKey);
        expect(first.homePath).not.toBe(second.homePath);
        expect(first.homePath).not.toBe(otherAccount.homePath);
        expect(
          (yield* makeClaudeEnvironment({ homePath: first.homePath }, input.environment))
            .CLAUDE_CONFIG_DIR,
        ).toBe(first.homePath);
        expect(yield* fs.readFileString(path.join(first.homePath, "settings.json"))).toContain(
          "Bash",
        );
        expect(
          JSON.parse(yield* fs.readFileString(path.join(first.homePath, ".claude.json"))),
        ).toEqual({ mcpServers, projects: { "/work": { mcpServers } } });
        expect(yield* fs.exists(path.join(first.homePath, "history.jsonl"))).toBe(false);
        const local = path.join(first.homePath, "projects", "project");
        expect(yield* fs.exists(local)).toBe(false);
        expect(yield* Effect.flip(importClaudeRuntimeSession(first, "../other"))).toBeInstanceOf(
          Error,
        );
        yield* fs.makeDirectory(path.join(origin, "tasks", "selected-thread"), { recursive: true });
        yield* fs.writeFileString(path.join(origin, "tasks", "selected-thread", "1.json"), "{}");
        yield* importClaudeRuntimeSession(first, "selected", undefined, "selected-thread");
        expect(yield* usageDirectories).toEqual([
          { dir: path.join(origin, "projects") },
          { dir: path.join(first.homePath, "projects") },
        ]);
        expect(
          yield* fs.exists(path.join(first.homePath, "tasks", "selected-thread", "1.json")),
        ).toBe(true);
        expect(
          yield* fs.readFileString(path.join(local, "selected", "subagents", "agent.jsonl")),
        ).toBe("agent");
        expect(yield* fs.exists(path.join(local, "other.jsonl"))).toBe(false);
        yield* fs.writeFileString(path.join(local, "selected.jsonl"), "continued");
        yield* importClaudeRuntimeSession(first, "selected");
        yield* importClaudeRuntimeSession(second, "selected", input.instanceId);
        expect(yield* importClaudeRuntimeSession(otherAccount, "selected", input.instanceId)).toBe(
          false,
        );
        const restoredHome = yield* prepareClaudeRuntimeHome(input);
        expect(yield* importClaudeRuntimeSession(restoredHome, "selected")).toBe(true);
        expect(
          yield* fs.readFileString(
            path.join(second.homePath, "projects", "project", "selected.jsonl"),
          ),
        ).toBe("continued");
        expect(yield* fs.readFileString(path.join(project, "selected.jsonl"))).toBe("native");
      }),
  );
});
