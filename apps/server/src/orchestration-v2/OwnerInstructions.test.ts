import { NodeServices } from "@effect/platform-node";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { expect, it } from "@effect/vitest";
import { describe } from "vite-plus/test";
import { ownerInstructionsApply, readOwnerInstructions } from "./OwnerInstructions.ts";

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
        expect(yield* readClaude()).toEqual({ ownerInstructions: "updated" });
        yield* fs.writeFileString(denials, '{"customHomeDisallowedTools":["FixtureTool"]}');
        expect(yield* readClaude()).toEqual({
          ownerInstructions: "updated",
          claudeCustomHomeDisallowedTools: ["FixtureTool"],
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
});
