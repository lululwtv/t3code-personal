import {
  HarnessPromptError,
  MAX_HARNESS_PROMPT_BYTES,
  TrimmedNonEmptyString,
  type OrchestrationV2AppThread,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

type OwnerThread = Pick<
  OrchestrationV2AppThread,
  "id" | "lineage" | "guestShare" | "linkOrigin" | "delegatedFrom"
>;

const isLocalAncestry = Effect.fn("isLocalAncestry")(
  function* <E>(thread: OwnerThread, getThread: (id: ThreadId) => Effect.Effect<OwnerThread, E>) {
    const visited = new Set<ThreadId>();
    let current = thread;
    while (!visited.has(current.id)) {
      if (current.guestShare || current.linkOrigin || current.delegatedFrom) return false;
      visited.add(current.id);
      const parentId = current.lineage.parentThreadId;
      if (parentId === null) return true;
      current = yield* getThread(parentId);
      if (current.id !== parentId) return false;
    }
    return false;
  },
  Effect.orElseSucceed(() => false),
);

export const ownerInstructionsApply = Effect.fn("ownerInstructionsApply")(
  function* <E>(
    thread: OwnerThread,
    message: { readonly senderThreadId?: ThreadId | undefined; readonly linkedSender?: unknown },
    driver: string,
    getThread: (id: ThreadId) => Effect.Effect<OwnerThread, E>,
  ) {
    if (driver !== "codex" && driver !== "claudeAgent") return false;
    if (message.linkedSender !== undefined || !(yield* isLocalAncestry(thread, getThread))) {
      return false;
    }
    if (message.senderThreadId === undefined) return true;
    const sender = yield* getThread(message.senderThreadId);
    return sender.id === message.senderThreadId && (yield* isLocalAncestry(sender, getThread));
  },
  Effect.orElseSucceed(() => false),
);

const claudeToolDenials = Schema.fromJsonString(
  Schema.Struct({
    customHomeDisallowedTools: Schema.Array(TrimmedNonEmptyString),
  }),
);

class OwnerInstructionsConfigError extends Schema.TaggedError<OwnerInstructionsConfigError>()(
  "OwnerInstructionsConfigError",
  { message: Schema.String },
) {}

const MAX_OWNER_CONFIG_BYTES = MAX_HARNESS_PROMPT_BYTES;
const OWNER_INSTRUCTIONS_NAME = "local-instructions.md";

function readPromptFile(fileSystem: FileSystem.FileSystem, file: string) {
  return fileSystem.stat(file).pipe(
    Effect.flatMap(
      Effect.fnUntraced(function* (info) {
        if (info.type !== "File") return undefined;
        if (info.size > BigInt(MAX_OWNER_CONFIG_BYTES)) return { file, text: undefined };
        return { file, text: yield* fileSystem.readFileString(file) };
      }),
    ),
  );
}

export const accessHarnessPrompt = Effect.fn("accessHarnessPrompt")(function* (
  stateDir: string,
  fallback: string | undefined,
  input: { action: "read" | "reset" } | { action: "save"; text: string },
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const local = path.join(stateDir, OWNER_INSTRUCTIONS_NAME);
  const read = (file: string) =>
    readPromptFile(fs, file).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.undefined,
      ),
      Effect.mapError(
        () => new HarnessPromptError({ message: "Could not read harness instructions." }),
      ),
      Effect.flatMap((result) =>
        result &&
        (result.text === undefined || Buffer.byteLength(result.text) > MAX_OWNER_CONFIG_BYTES)
          ? Effect.fail(
              new HarnessPromptError({ message: "Harness instructions exceed the 64 KiB limit." }),
            )
          : Effect.succeed(result?.text ?? null),
      ),
    );
  const readDefault =
    fallback && path.isAbsolute(fallback) && fallback !== local
      ? read(fallback).pipe(Effect.map((text) => text ?? ""))
      : Effect.succeed("");
  const defaultText = yield* input.action === "read"
    ? readDefault
    : readDefault.pipe(Effect.orElseSucceed(() => ""));
  if (input.action === "save") {
    if (Buffer.byteLength(input.text) > MAX_OWNER_CONFIG_BYTES) {
      return yield* new HarnessPromptError({
        message: "Harness instructions exceed the 64 KiB limit.",
      });
    }
    yield* Effect.gen(function* () {
      const staged = yield* fs.makeTempFileScoped({
        directory: stateDir,
        prefix: ".harness-prompt-",
      });
      yield* fs.chmod(staged, 0o600);
      yield* fs.writeFileString(staged, input.text);
      yield* fs.rename(staged, local);
    }).pipe(
      Effect.scoped,
      Effect.mapError(
        () => new HarnessPromptError({ message: "Could not save harness instructions." }),
      ),
    );
    return { defaultText, customText: input.text };
  }
  if (input.action === "reset") {
    yield* fs
      .remove(local, { force: true })
      .pipe(
        Effect.mapError(
          () => new HarnessPromptError({ message: "Could not reset harness instructions." }),
        ),
      );
    return { defaultText, customText: null };
  }
  return { defaultText, customText: yield* read(local) };
});

export const readOwnerInstructions = Effect.fn("readOwnerInstructions")(function* (
  fileSystem: FileSystem.FileSystem,
  path: Path.Path,
  stateDir: string,
  fallback: string | undefined,
  includeClaudeToolDenials = false,
) {
  const localFile = path.join(stateDir, OWNER_INSTRUCTIONS_NAME);
  const readFile = (file: string) => readPromptFile(fileSystem, file);
  const selected = yield* readFile(localFile).pipe(
    Effect.catch((error) =>
      error.reason._tag === "NotFound" && fallback !== undefined && path.isAbsolute(fallback)
        ? readFile(fallback)
        : Effect.undefined,
    ),
    Effect.orElseSucceed(() => undefined),
  );
  if (
    selected &&
    (selected.text === undefined || Buffer.byteLength(selected.text) > MAX_OWNER_CONFIG_BYTES)
  ) {
    return yield* new OwnerInstructionsConfigError({
      message: "Owner instructions exceed the 64 KiB limit.",
    });
  }
  const ownerInstructions = selected?.text?.trim() ? selected.text : undefined;
  if (!includeClaudeToolDenials)
    return ownerInstructions === undefined ? undefined : { ownerInstructions };

  const denialsDirectories = new Set([stateDir]);
  if (fallback !== undefined && path.isAbsolute(fallback))
    denialsDirectories.add(path.dirname(fallback));
  const denials = yield* Effect.forEach(denialsDirectories, (directory) => {
    const denialsFile = path.join(directory, "claude-tool-denials.json");
    return fileSystem.stat(denialsFile).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.undefined,
      ),
      Effect.flatMap(
        Effect.fnUntraced(function* (info) {
          if (info === undefined) return undefined;
          if (info.type !== "File" || info.size > BigInt(MAX_OWNER_CONFIG_BYTES)) {
            return yield* new OwnerInstructionsConfigError({
              message: "Claude tool denials must be a regular file up to 64 KiB.",
            });
          }
          const text = yield* fileSystem.readFileString(denialsFile);
          if (Buffer.byteLength(text) > MAX_OWNER_CONFIG_BYTES) {
            return yield* new OwnerInstructionsConfigError({
              message: "Claude tool denials exceed the 64 KiB limit.",
            });
          }
          return yield* Schema.decodeEffect(claudeToolDenials)(text);
        }),
      ),
      Effect.mapError((error) =>
        error._tag === "OwnerInstructionsConfigError"
          ? error
          : new OwnerInstructionsConfigError({
              message: "Could not read valid Claude tool denials from claude-tool-denials.json.",
            }),
      ),
    );
  });
  const tools = [...new Set(denials.flatMap((entry) => entry?.customHomeDisallowedTools ?? []))];
  if (ownerInstructions === undefined && tools.length === 0) return undefined;
  return {
    ownerInstructions: ownerInstructions ?? "",
    ...(tools.length === 0 ? {} : { claudeCustomHomeDisallowedTools: tools }),
  };
});
