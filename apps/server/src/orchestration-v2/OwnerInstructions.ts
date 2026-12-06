import {
  TrimmedNonEmptyString,
  type OrchestrationV2AppThread,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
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

const MAX_OWNER_CONFIG_BYTES = 64 * 1024;

export const readOwnerInstructions = Effect.fn("readOwnerInstructions")(function* (
  fileSystem: FileSystem.FileSystem,
  path: Path.Path,
  stateDir: string,
  fallback: string | undefined,
  includeClaudeToolDenials = false,
) {
  const localFile = path.join(stateDir, "local-instructions.md");
  const readFile = (file: string) =>
    fileSystem.stat(file).pipe(
      Effect.flatMap(
        Effect.fnUntraced(function* (info) {
          if (info.type !== "File") return undefined;
          if (info.size > BigInt(MAX_OWNER_CONFIG_BYTES)) return { file, text: undefined };
          return { file, text: yield* fileSystem.readFileString(file) };
        }),
      ),
    );
  const selected = yield* readFile(localFile).pipe(
    Effect.catch((error) =>
      error.reason._tag === "NotFound" && fallback !== undefined && path.isAbsolute(fallback)
        ? readFile(fallback)
        : Effect.undefined,
    ),
    Effect.orElseSucceed(() => undefined),
  );
  if (selected === undefined) return undefined;
  if (selected.text === undefined || Buffer.byteLength(selected.text) > MAX_OWNER_CONFIG_BYTES) {
    return yield* new OwnerInstructionsConfigError({
      message: "Owner instructions exceed the 64 KiB limit.",
    });
  }
  if (!selected.text.trim()) return undefined;
  if (!includeClaudeToolDenials) return { ownerInstructions: selected.text };

  const denialsFile = path.join(path.dirname(selected.file), "claude-tool-denials.json");
  const denials = yield* fileSystem.stat(denialsFile).pipe(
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
  return {
    ownerInstructions: selected.text,
    ...(denials === undefined
      ? {}
      : { claudeCustomHomeDisallowedTools: denials.customHomeDisallowedTools }),
  };
});
