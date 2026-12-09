import { MessageId, RunId } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import { makeGoalLoop, parseGoalLoopCommand, recoverGoalLoop } from "./GoalLoop.ts";

const goal = makeGoalLoop(
  MessageId.make("fixture-goal"),
  "Repair the staging fixture",
  "Fixture probe passes",
);
const run = (ordinal: number) => RunId.make(`fixture-run-${ordinal}`);

it("treats goal controls as exact commands and keeps a separate completion condition", () => {
  expect(parseGoalLoopCommand("/goal fix staging")).toBeNull();
  expect(parseGoalLoopCommand("quoted: /goal-loop cancel")).toBeNull();
  expect(parseGoalLoopCommand("/goal-loop")).toEqual({ action: "status" });
  expect(parseGoalLoopCommand("/goal-loop resume")).toEqual({ action: "resume" });
  expect(parseGoalLoopCommand("/goal-loop Status?")).toEqual({ action: "status" });
  expect(parseGoalLoopCommand("/GOAL-LOOP Cancel.")).toEqual({ action: "cancel" });
  expect(
    parseGoalLoopCommand("/goal-loop Repair staging\nDone when: Fixture probe passes"),
  ).toEqual({
    action: "start",
    objective: "Repair staging",
    condition: "Fixture probe passes",
  });
});

it("handles each run once and retains the blocker when identical outcomes repeat", () => {
  const first = recoverGoalLoop(goal, run(1), "Config lookup failed");
  expect(recoverGoalLoop(first, run(1), "Config lookup failed")).toBe(first);
  const second = recoverGoalLoop(first, run(2), "CONFIG  lookup failed");
  const held = recoverGoalLoop(second, run(3), "Config lookup failed");
  expect(held.status).toBe("needs_user");
  expect(held.detail).toContain("Config lookup failed");
  expect(recoverGoalLoop(held, run(4), "a different result")).toBe(held);
});

it("bounds attempts even when each unsuccessful run gives a different explanation", () => {
  let state = goal;
  for (let n = 1; n <= 8; n++) {
    state = recoverGoalLoop(state, run(n), `attempt ${n}`);
    expect(state.status).toBe("active");
  }
  expect(recoverGoalLoop(state, run(9), "still working").status).toBe("needs_user");
});

it("continues past the retry limit on verified progress and bounds repeated receipts", () => {
  let state = goal;
  for (let n = 1; n <= 20; n++) {
    state = recoverGoalLoop(state, run(n), `step ${n}`, `proof-${n}`);
    expect(state.status).toBe("active");
    expect(state.attempts).toBe(0);
  }
  for (let n = 21; n <= 23; n++) {
    state = recoverGoalLoop(state, run(n), "next step", `proof-${n % 2 ? 1 : 2}`);
  }
  expect(state.status).toBe("needs_user");
});

it("does not reset stalled work when fresh receipts accompany the same next step", () => {
  const first = recoverGoalLoop(goal, run(1), "same step", "receipt 1");
  const second = recoverGoalLoop(first, run(2), "same step", "receipt 2");
  expect(second.attempts).toBe(1);
  expect(recoverGoalLoop(second, run(3), "same step", "receipt 3").status).toBe("needs_user");
});
