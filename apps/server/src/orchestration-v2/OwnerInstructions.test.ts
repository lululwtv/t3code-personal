import { NodeServices } from "@effect/platform-node";
import { ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { expect, it } from "@effect/vitest";
import { describe } from "vite-plus/test";
import { makeClaudeQueryOptions } from "./Adapters/ClaudeAdapterV2.ts";
import { buildCodexTurnStartParams } from "./Adapters/CodexAdapterV2.ts";
import {
  accessHarnessPrompt,
  ownerInstructionsApply,
  readOwnerInstructions,
} from "./OwnerInstructions.ts";

type Thread = Parameters<typeof ownerInstructionsApply>[0];

describe("owner instructions", () => {
  it.effect("requires local ancestry of both the receiving and sending threads", () =>
    Effect.gen(function* () {
      const thread = (id: string, parentThreadId: ThreadId | null = null): Thread =>
        ({
          id: ThreadId.make(id),
          lineage: { parentThreadId },
        }) as Thread;
      const root = thread("root");
      const sender = thread("sender", root.id);
      const child = thread("child", root.id);
      const allowed = (
        receiver: Thread,
        message: Parameters<typeof ownerInstructionsApply>[1],
        driver: string,
        ancestors: Thread[],
      ) =>
        ownerInstructionsApply(receiver, message, driver, (id) => {
          const found = ancestors.find((candidate) => candidate.id === id);
          return found === undefined ? Effect.fail("missing") : Effect.succeed(found);
        });
      expect(yield* allowed(root, {}, "codex", [])).toBe(true);
      expect(
        yield* allowed(child, { senderThreadId: sender.id }, "claudeAgent", [sender, root]),
      ).toBe(true);
      expect(yield* allowed(root, {}, "opencode", [])).toBe(false);
      expect(yield* allowed(root, { linkedSender: {} }, "codex", [])).toBe(false);
      expect(yield* allowed(child, {}, "codex", [])).toBe(false);
      expect(yield* allowed(root, { senderThreadId: sender.id }, "codex", [])).toBe(false);
      expect(yield* allowed(root, { senderThreadId: sender.id }, "codex", [sender])).toBe(false);
      expect(yield* allowed(child, {}, "codex", [thread("root", child.id)])).toBe(false);
      for (const key of ["guestShare", "linkOrigin", "delegatedFrom"] as const) {
        const restricted = { ...root, [key]: {} } as Thread;
        expect(yield* allowed(restricted, {}, "codex", [])).toBe(false);
        expect(yield* allowed(child, {}, "codex", [restricted])).toBe(false);
        expect(
          yield* allowed(thread("local"), { senderThreadId: sender.id }, "codex", [
            sender,
            restricted,
          ]),
        ).toBe(false);
      }
    }),
  );

  it.effect(
    "rereads the per-base file and uses only an absolute fallback when the file is absent",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-owner-instructions-" });
        const local = path.join(stateDir, "local-instructions.md");
        const fallbackDirectory = path.join(stateDir, "fixture-fallback");
        yield* fs.makeDirectory(fallbackDirectory);
        const fallback = path.join(fallbackDirectory, "fixture-fallback.md");
        const read = (file?: string) => readOwnerInstructions(fs, path, stateDir, file);
        expect(yield* read()).toBeUndefined();
        yield* fs.writeFileString(fallback, "fallback");
        expect(yield* read(path.basename(fallback))).toBeUndefined();
        expect(yield* read(fallback)).toEqual({ ownerInstructions: "fallback" });
        yield* fs.writeFileString(
          path.join(fallbackDirectory, "claude-tool-denials.json"),
          '{"customHomeDisallowedTools":["FallbackFixtureTool"]}',
        );
        expect(yield* readOwnerInstructions(fs, path, stateDir, fallback, true)).toEqual({
          ownerInstructions: "fallback",
          claudeCustomHomeDisallowedTools: ["FallbackFixtureTool"],
        });
        yield* fs.writeFileString(local, "initial\n");
        expect(yield* read(fallback)).toEqual({ ownerInstructions: "initial\n" });
        yield* fs.writeFileString(local, "updated");
        expect(yield* read(fallback)).toEqual({ ownerInstructions: "updated" });
        const atLimit = "é".repeat(32 * 1024);
        yield* fs.writeFileString(local, atLimit);
        expect(yield* read(fallback)).toEqual({ ownerInstructions: atLimit });
        yield* fs.writeFileString(local, `${atLimit}x`);
        expect(yield* Effect.result(read(fallback))).toMatchObject({
          _tag: "Failure",
          failure: { message: "Owner instructions exceed the 64 KiB limit." },
        });
        yield* fs.writeFileString(local, "updated");
        const readClaude = () => readOwnerInstructions(fs, path, stateDir, fallback, true);
        const denials = path.join(stateDir, "claude-tool-denials.json");
        expect(yield* readClaude()).toEqual({
          ownerInstructions: "updated",
          claudeCustomHomeDisallowedTools: ["FallbackFixtureTool"],
        });
        yield* fs.writeFileString(denials, '{"customHomeDisallowedTools":["FixtureTool"]}');
        expect(yield* readClaude()).toEqual({
          ownerInstructions: "updated",
          claudeCustomHomeDisallowedTools: ["FixtureTool", "FallbackFixtureTool"],
        });
        yield* fs.writeFileString(denials, '{"customHomeDisallowedTools":"invalid"}');
        expect((yield* Effect.result(readClaude()))._tag).toBe("Failure");
        expect(yield* read(fallback)).toEqual({ ownerInstructions: "updated" });
        yield* fs.writeFileString(local, " \n");
        expect(yield* read(fallback)).toBeUndefined();
        yield* fs.remove(local);
        yield* fs.makeDirectory(local);
        expect(yield* read(fallback)).toBeUndefined();
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("saves, reads and resets the owner prompt without removing tool denials", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const stateDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-harness-prompt-" });
      const defaults = path.join(stateDir, "bundle");
      yield* fs.makeDirectory(defaults);
      const fallback = path.join(defaults, "owner.md");
      yield* fs.writeFileString(fallback, "fixture default");
      yield* fs.writeFileString(
        path.join(defaults, "claude-tool-denials.json"),
        '{"customHomeDisallowedTools":["RestrictedFixtureTool"]}',
      );
      const read = () => accessHarnessPrompt(stateDir, fallback, { action: "read" });
      expect(yield* read()).toEqual({ defaultText: "fixture default", customText: null });
      yield* accessHarnessPrompt(stateDir, fallback, { action: "save", text: "fixture custom" });
      if ((yield* HostProcess.Platform) !== "win32") {
        const info = yield* fs.stat(path.join(stateDir, "local-instructions.md"));
        expect(info.mode & 0o777).toBe(0o600);
      }
      expect(yield* read()).toEqual({
        defaultText: "fixture default",
        customText: "fixture custom",
      });
      expect(yield* readOwnerInstructions(fs, path, stateDir, fallback, false)).toEqual({
        ownerInstructions: "fixture custom",
      });
      const assertProviderPrompts = (expected: string) =>
        Effect.gen(function* () {
          const owner = yield* readOwnerInstructions(fs, path, stateDir, fallback, true);
          const codex = yield* buildCodexTurnStartParams({
            nativeThreadId: "fixture-codex",
            codexInput: [{ type: "text", text: "Continue" }],
            runtimePolicy: { runtimeMode: "auto", interactionMode: "default", cwd: null },
            modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
            hasT3Mcp: true,
            ...owner,
          });
          expect(codex.additionalContext?.t3_code_runtime).toBeDefined();
          expect(codex.additionalContext?.t3_code_owner_instructions_000001?.value).toBe(expected);
          const claude = makeClaudeQueryOptions({
            modelSelection: {
              instanceId: ProviderInstanceId.make("claudeAgent"),
              model: "claude-opus-5-5",
            },
            nativeThreadId: "fixture-claude",
            resume: true,
            cwd: null,
            mcpServers: { "t3-code": { type: "http", url: "http://127.0.0.1/mcp" } },
            environment: {},
            ...owner,
          });
          expect(claude.systemPrompt).toMatchObject({ preset: "claude_code" });
          const systemPrompt = claude.systemPrompt as { append: string };
          expect(systemPrompt.append).toContain("T3 Code orchestration");
          expect(systemPrompt.append).toContain(expected);
        });
      yield* assertProviderPrompts("fixture custom");
      yield* accessHarnessPrompt(stateDir, fallback, { action: "save", text: "" });
      expect(yield* readOwnerInstructions(fs, path, stateDir, fallback, true)).toEqual({
        ownerInstructions: "",
        claudeCustomHomeDisallowedTools: ["RestrictedFixtureTool"],
      });
      expect(
        (yield* Effect.result(
          accessHarnessPrompt(stateDir, fallback, {
            action: "save",
            text: "é".repeat(32 * 1024 + 1),
          }),
        ))._tag,
      ).toBe("Failure");
      yield* accessHarnessPrompt(stateDir, fallback, { action: "reset" });
      expect(yield* read()).toEqual({ defaultText: "fixture default", customText: null });
      expect(yield* readOwnerInstructions(fs, path, stateDir, fallback, true)).toEqual({
        ownerInstructions: "fixture default",
        claudeCustomHomeDisallowedTools: ["RestrictedFixtureTool"],
      });
      yield* assertProviderPrompts("fixture default");
      yield* fs.writeFileString(fallback, "x".repeat(64 * 1024 + 1));
      expect((yield* Effect.result(read()))._tag).toBe("Failure");
      yield* accessHarnessPrompt(stateDir, fallback, { action: "save", text: "recovered" });
      expect(yield* readOwnerInstructions(fs, path, stateDir, fallback, false)).toEqual({
        ownerInstructions: "recovered",
      });
      yield* accessHarnessPrompt(stateDir, fallback, { action: "reset" });
      expect(yield* fs.exists(path.join(stateDir, "local-instructions.md"))).toBe(false);
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});
