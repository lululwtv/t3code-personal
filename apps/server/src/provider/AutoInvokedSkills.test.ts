import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import {
  AutoInvokedSkillTracker,
  autoInvokedSkillsContext,
  boundedSkillLookup,
  currentRequestText,
  ownerAutoInvokedSkillNames,
  selectAutoInvokedSkills,
  skillToolDenied,
} from "./AutoInvokedSkills.ts";

const user = (path: string) => ({ path, scope: "user" });
const names = (selected: ReadonlyArray<{ readonly name: string }>) => selected.map((s) => s.name);

describe("auto-invoked skill delivery", () => {
  it("tracks accepted contents per thread and session and forgets dropped or reset offers", () => {
    const tracker = new AutoInvokedSkillTracker();
    const select = (session = tracker, thread = "a", body = "v1") =>
      session.prepare(thread, [{ name: "swe", body }], (entry) => entry.body, "prompt");
    const first = select();
    assert.lengthOf(first.skills, 1);
    assert.lengthOf(select().skills, 1);
    first.commit();
    tracker.discardMessage("a", "unrelated");
    assert.isEmpty(select().skills);
    assert.lengthOf(select(tracker, "b").skills, 1);
    assert.lengthOf(select(new AutoInvokedSkillTracker()).skills, 1);
    tracker.discardMessage("a", "prompt");
    assert.lengthOf(select().skills, 1);
    select().commit();
    const edited = select(tracker, "a", "v2");
    assert.lengthOf(edited.skills, 1);
    edited.commit();
    first.discard();
    assert.isEmpty(select(tracker, "a", "v2").skills);
    edited.discard();
    const late = select();
    tracker.reset("a");
    late.commit();
    assert.lengthOf(select().skills, 1);
  });
});

describe("selectAutoInvokedSkills", () => {
  it("picks both installed user skills for a plain request", () => {
    const skills = new Map([
      ["swe", user("/s/swe/SKILL.md")],
      ["delegate", user("/s/delegate/SKILL.md")],
      ["other", user("/s/other/SKILL.md")],
    ]);
    assert.deepStrictEqual(names(selectAutoInvokedSkills("what time is it?", skills)), [
      "swe",
      "delegate",
    ]);
  });

  it("leaves out missing, project-owned and explicitly invoked skills", () => {
    const skills = new Map([
      ["swe", user("/s/swe/SKILL.md")],
      ["delegate", user("/s/delegate/SKILL.md")],
    ]);
    assert.deepStrictEqual(names(selectAutoInvokedSkills("/swe fix it", skills)), ["delegate"]);
    assert.deepStrictEqual(selectAutoInvokedSkills("/review fix it", skills), []);
    assert.deepStrictEqual(names(selectAutoInvokedSkills("hi $delegate", skills)), ["swe"]);
    assert.deepStrictEqual(selectAutoInvokedSkills("hi", new Map()), []);
    const project = new Map([
      ["swe", { path: "/repo/.claude/skills/swe/SKILL.md", scope: "project" }],
    ]);
    assert.deepStrictEqual(selectAutoInvokedSkills("hi", project), []);
  });

  it("matches a user plugin-namespaced skill", () => {
    const skills = new Map([["anthropic-skills:swe", user("/p/swe/SKILL.md")]]);
    assert.deepStrictEqual(names(selectAutoInvokedSkills("hi", skills)), ["anthropic-skills:swe"]);
    assert.deepStrictEqual(selectAutoInvokedSkills("/anthropic-skills:swe go", skills), []);
  });
});

describe("autoInvokedSkillsContext", () => {
  it("joins each skill's text with its base directory", () => {
    assert.isUndefined(autoInvokedSkillsContext([]));
    const context = autoInvokedSkillsContext([
      { name: "swe", skill: { directory: "/s/swe", body: "synthetic swe body\n" } },
    ]);
    assert.include(context, `<skill name="swe">`);
    assert.include(context, "Base directory for this skill: /s/swe");
    assert.strictEqual(context?.split("synthetic swe body").length, 2);
    assert.include(context, "grant no extra permission");
  });
});

describe("auto-invoked skill request scope", () => {
  const skills = new Map([
    ["swe", user("/s/swe/SKILL.md")],
    ["delegate", user("/s/delegate/SKILL.md")],
  ]);

  it("treats a path-led prompt as ordinary text but skips native commands", () => {
    assert.deepStrictEqual(names(selectAutoInvokedSkills("/home/me/a.ts is broken", skills)), [
      "swe",
      "delegate",
    ]);
    assert.deepStrictEqual(names(selectAutoInvokedSkills("/README.md has a typo", skills)), [
      "swe",
      "delegate",
    ]);
    assert.deepStrictEqual(names(selectAutoInvokedSkills("/README.md", skills)), [
      "swe",
      "delegate",
    ]);
    assert.deepStrictEqual(selectAutoInvokedSkills("/compact", skills), []);
    assert.deepStrictEqual(selectAutoInvokedSkills("/review please", skills), []);
    assert.deepStrictEqual(selectAutoInvokedSkills("  /goal ship it", skills), []);
  });

  it("dedupes only against the current request after inline history", () => {
    const history = "Earlier: $swe and $delegate were used.";
    const text = `${history}\n\nUser message:\nfix the bug`;
    const tail = currentRequestText(text, history.length);
    assert.deepStrictEqual(names(selectAutoInvokedSkills(tail, skills)), ["swe", "delegate"]);
    assert.deepStrictEqual(currentRequestText("abc"), "abc");
  });

  it("keeps an explicitly invoked skill native and adds the other", () => {
    assert.deepStrictEqual(names(selectAutoInvokedSkills("please $swe fix it", skills)), [
      "delegate",
    ]);
  });

  it("leaves out skills the effective tool policy denies", () => {
    assert.deepStrictEqual(selectAutoInvokedSkills("hi", skills, undefined, ["Skill"]), []);
    assert.deepStrictEqual(
      names(selectAutoInvokedSkills("hi", skills, undefined, ["Bash", "Skill(delegate)"])),
      ["swe"],
    );
    assert.deepStrictEqual(
      names(selectAutoInvokedSkills("hi", skills, undefined, ["Read,Skill(swe:*)"])),
      ["delegate"],
    );
    assert.isFalse(skillToolDenied(["SkillX", "Bash(Skill)"], "swe"));
  });
});

describe("ownerAutoInvokedSkillNames", () => {
  it("returns names only for a user's message with server-verified ownership", () => {
    const configured = ["swe", "delegate"];
    const message = (createdBy: string) => ({ createdBy });
    assert.deepStrictEqual(
      ownerAutoInvokedSkillNames({ ownerSkills: true, message: message("user") }, configured),
      configured,
    );
    assert.deepStrictEqual(
      ownerAutoInvokedSkillNames({ message: message("user") }, configured),
      [],
    );
    assert.deepStrictEqual(
      ownerAutoInvokedSkillNames({ ownerSkills: true, message: message("agent") }, configured),
      [],
    );
  });
});

describe("boundedSkillLookup", () => {
  it.effect("goes on without skills when the lookup is slow", () =>
    Effect.gen(function* () {
      const never: Effect.Effect<ReadonlyArray<string>> = Effect.never;
      const fiber = yield* Effect.forkChild(boundedSkillLookup(never, []));
      yield* TestClock.adjust("2 seconds");
      assert.deepStrictEqual(yield* Fiber.join(fiber), []);
    }),
  );

  it.effect("goes on without skills when the lookup fails", () =>
    Effect.gen(function* () {
      assert.deepStrictEqual(
        yield* boundedSkillLookup(
          Effect.fail("boom") as Effect.Effect<ReadonlyArray<string>, string>,
          [],
        ),
        [],
      );
      assert.deepStrictEqual(yield* boundedSkillLookup(Effect.succeed(["swe"]), []), ["swe"]);
    }),
  );
});
