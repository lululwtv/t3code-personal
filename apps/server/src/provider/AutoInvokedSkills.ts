import { SKILL_MENTION_PATTERN } from "@t3tools/shared/composerInlineTokens";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

import { isSlashCommandMessage } from "../orchestration-v2/ContextHandoffDelivery.ts";

/** Skills every new request loads, unless the user already named them. */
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

export interface AutoInvokedSkill<S> {
  readonly name: string;
  readonly skill: S;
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
