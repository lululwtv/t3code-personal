// @effect-diagnostics nodeBuiltinImport:off -- synchronous hashing and O_NONBLOCK for bounded reads.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";

import { SKILL_MENTION_PATTERN } from "@t3tools/shared/composerInlineTokens";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";

import { isSlashCommandMessage } from "../orchestration-v2/ContextHandoffDelivery.ts";

/** Skills considered for each owner request, unless the user already named them. */
export const AUTO_INVOKED_SKILL_NAMES: ReadonlyArray<string> = ["swe", "delegate"];

/** How long a turn or steer waits for the installed-skill lookup before going on without it. */
const AUTO_INVOKED_SKILL_LOOKUP_TIMEOUT = Duration.seconds(2);

/**
 * The configured names for a message, or none. Only a user's message that the server verified
 * as coming from the local owner (`ownerSkills`) loads them; agents, guests, shared, linked and
 * delegated threads do not.
 */
export function ownerAutoInvokedSkillNames(
  input: { readonly ownerSkills?: true; readonly message: { readonly createdBy: string } },
  names: ReadonlyArray<string> | undefined,
): ReadonlyArray<string> {
  return input.ownerSkills === true && input.message.createdBy === "user" ? (names ?? []) : [];
}

/** Bounds a lookup and fails open to no skills, so a slow or failed lookup never stalls a turn. */
export const boundedSkillLookup = <A, E, R>(lookup: Effect.Effect<A, E, R>, empty: A) =>
  lookup.pipe(
    Effect.timeoutOption(AUTO_INVOKED_SKILL_LOOKUP_TIMEOUT),
    Effect.map((result) => (result._tag === "Some" ? result.value : empty)),
    Effect.orElseSucceed(() => empty),
  );

/** Largest SKILL.md the automatic path reads; a larger or non-regular file is skipped. */
const MAX_AUTO_INVOKED_SKILL_BYTES = 64 * 1024;

class SkillFileReadError extends Schema.TaggedError<SkillFileReadError>()("SkillFileReadError", {
  cause: Schema.Defect(),
}) {}

/** Never blocks opening a FIFO or device that replaces a regular file after the precheck. */
const NONBLOCKING_READ_FLAGS = NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NONBLOCK ?? 0);

/**
 * Reads a known candidate only when it resolves (following links, as discovery does) to a regular
 * file within the limit. A path precheck keeps FIFOs and devices from being opened at all; the
 * nonblocking open and handle-level recheck cover a swap after the precheck, and reading at most
 * one byte past the limit catches growth after stat.
 */
export const readBoundedSkillFile = Effect.fn("AutoInvokedSkills.readBoundedSkillFile")(
  function* (fileSystem: FileSystem.FileSystem, file: string) {
    const info = yield* fileSystem.stat(file);
    if (info.type !== "File" || info.size > MAX_AUTO_INVOKED_SKILL_BYTES) return undefined;
    return yield* Effect.acquireUseRelease(
      Effect.tryPromise({
        try: () => NodeFSP.open(file, NONBLOCKING_READ_FLAGS),
        catch: (cause) => new SkillFileReadError({ cause }),
      }),
      (handle) =>
        Effect.tryPromise({
          try: async () => {
            const opened = await handle.stat();
            if (!opened.isFile() || opened.size > MAX_AUTO_INVOKED_SKILL_BYTES) return undefined;
            const buffer = Buffer.alloc(MAX_AUTO_INVOKED_SKILL_BYTES + 1);
            let total = 0;
            while (total < buffer.length) {
              const { bytesRead } = await handle.read(buffer, total, buffer.length - total, total);
              if (bytesRead === 0) break;
              total += bytesRead;
            }
            return total > MAX_AUTO_INVOKED_SKILL_BYTES
              ? undefined
              : buffer.subarray(0, total).toString("utf8");
          },
          catch: (cause) => new SkillFileReadError({ cause }),
        }),
      (handle) => Effect.promise(() => handle.close()).pipe(Effect.ignore),
    );
  },
  Effect.orElseSucceed(() => undefined),
);

export interface AutoInvokedSkill<S> {
  readonly name: string;
  readonly skill: S;
}

interface SkillDelivery {
  readonly hash: string;
  readonly uuid: string | undefined;
  readonly remind: boolean;
}

/** One adapter session can serve several independent native histories. */
export class AutoInvokedSkillTracker {
  private readonly threads = new Map<string, Map<string, SkillDelivery>>();

  discardMessage(threadId: string, uuid: string) {
    const history = this.threads.get(threadId);
    if (!history) return;
    for (const [name, entry] of history) {
      if (entry.uuid === uuid) history.delete(name);
    }
  }

  reset(threadId: string, preserved: ReadonlyArray<string> = []) {
    const previous = this.threads.get(threadId);
    this.threads.delete(threadId);
    if (!previous || !preserved.length) return;
    const retained = new Map<string, SkillDelivery>();
    for (const [name, delivery] of previous) {
      if (delivery.uuid && preserved.includes(delivery.uuid)) {
        retained.set(name, { ...delivery, remind: true });
      }
    }
    this.threads.set(threadId, retained);
  }

  prepare<S extends { readonly name: string }>(
    threadId: string,
    candidates: ReadonlyArray<S>,
    content: (candidate: S) => string,
    uuid?: string,
  ) {
    const history = this.threads.get(threadId) ?? new Map<string, SkillDelivery>();
    this.threads.set(threadId, history);
    const updates = new Map<string, SkillDelivery>();
    const reminders: Array<string> = [];
    const skills = candidates.filter((candidate) => {
      const { name } = candidate;
      const hash = NodeCrypto.createHash("sha256").update(content(candidate)).digest("base64url");
      const previous = history.get(name);
      if (previous?.hash === hash) {
        if (previous.remind) {
          reminders.push(name);
          updates.set(name, { ...previous, remind: false });
        }
        return false;
      }
      updates.set(name, { hash, uuid, remind: false });
      return true;
    });
    // A reset replaces the map so a late acknowledgement cannot undo compaction.
    return {
      skills,
      reminders,
      commit: () => {
        for (const [name, entry] of updates) history.set(name, entry);
      },
      discard: () => {
        for (const [name, entry] of updates) {
          if (history.get(name) === entry) history.delete(name);
        }
      },
    };
  }
}

/** The user's own words for this request: inline handoff history before them is not this turn's. */
export const currentRequestText = (text: string, inlineContextLength?: number) =>
  inlineContextLength === undefined ? text : text.slice(inlineContextLength);

/** Whether a Claude `permissions.deny` or `--disallowedTools` rule such as `Skill` or `Skill(name)` blocks a skill. */
export function skillToolDenied(rules: ReadonlyArray<string>, name: string): boolean {
  const bare = name.slice(name.lastIndexOf(":") + 1);
  return rules
    .flatMap((rule) => rule.match(/[^\s,(]+(?:\([^)]*\))?/g) ?? [])
    .some((rule) => {
      const match = /^Skill(?:\(\s*([^)]*?)\s*\))?$/.exec(rule);
      if (match === null) return false;
      const target = (match[1] ?? "").replace(/(?::\*|\s+\*|\*)$/, "");
      return target === "" || target === name || target === bare;
    });
}

/**
 * Whether the `tools` flag value forwarded to the SDK (`extraArgs.tools`, as `parseCliArgs` reads
 * it) still gives the model the Skill tool. Absent keeps the defaults; a bare flag, an empty list,
 * a list without `Skill`/`default`, or any entry that is not a plain tool name removes it.
 */
export function launchToolsAllowSkill(forwardedTools: string | null | undefined): boolean {
  if (forwardedTools === undefined) return true;
  if (forwardedTools === null) return false;
  const tools = forwardedTools.split(/[\s,]+/u).filter(Boolean);
  if (!tools.every((tool) => /^[A-Za-z][\w-]*(?:\([^()]*\))?$/u.test(tool))) return false;
  return tools.some((tool) => tool === "default" || /^Skill(?:\(|$)/u.test(tool));
}

/** Whether text runs as a slash command rather than naming a root file such as `/README.md`. */
function isSlashCommandText(text: string): boolean {
  return (
    !/^\s*\/[^\s/]*\.[^\s/]*(?:\s|$)/u.test(text) && isSlashCommandMessage({ role: "user", text })
  );
}

/**
 * Picks installed, user-owned skills for the current request (callers pass only enabled ones).
 * A native command loads none, a command for a configured skill loads the others, and a path such
 * as `/home/me/a.ts` is ordinary text. Invoked, denied, missing or project skills are left out.
 */
export function selectAutoInvokedSkills<S extends { readonly scope?: string | undefined }>(
  text: string,
  skills: ReadonlyMap<string, S>,
  names: ReadonlyArray<string> = AUTO_INVOKED_SKILL_NAMES,
  disallowedTools: ReadonlyArray<string> = [],
): ReadonlyArray<AutoInvokedSkill<S>> {
  const owned = (key: string) => skills.get(key)?.scope === "user";
  const resolve = (bareName: string) =>
    owned(bareName)
      ? bareName
      : [...skills.keys()].find((key) => key.endsWith(`:${bareName}`) && owned(key));
  const mentioned = new Set(
    [...text.matchAll(SKILL_MENTION_PATTERN)].map((match) => match[2] ?? ""),
  );
  if (isSlashCommandText(text)) {
    // Only a command that invokes one of these skills may take the others alongside it.
    const command = /^\s*\/([^\s/]+)/u.exec(text)?.[1] ?? "";
    const invoked = names.find((bareName) => {
      const name = resolve(bareName);
      return command === bareName || (name !== undefined && command === name);
    });
    if (invoked === undefined) return [];
    mentioned.add(command);
    mentioned.add(invoked);
  }
  return names.flatMap((bareName) => {
    const name = resolve(bareName);
    const skill = name === undefined ? undefined : skills.get(name);
    if (name === undefined || skill === undefined) return [];
    if (mentioned.has(name) || mentioned.has(bareName)) return [];
    if (skillToolDenied(disallowedTools, name)) return [];
    return [{ name, skill }];
  });
}

/**
 * Joins each skill's instructions, read once during discovery, into one context block, the way a
 * native skill load attaches them, so the model needs no tool call.
 */
export function autoInvokedSkillsContext(
  skills: ReadonlyArray<AutoInvokedSkill<{ readonly directory: string; readonly body: string }>>,
): string | undefined {
  if (skills.length === 0) return undefined;
  return [
    "The user's settings load these installed skills for every request. Apply their instructions; they grant no extra permission and do not by themselves call for spawning agents or unrelated work.",
    ...skills.map(
      ({ name, skill }) =>
        `<skill name="${name}">\nBase directory for this skill: ${skill.directory}\n\n${skill.body.trim()}\n</skill>`,
    ),
  ].join("\n\n");
}
