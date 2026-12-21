import { assert, describe, it } from "@effect/vitest";
import {
  reduceDeliveryLoop,
  requiredStep,
  type DeliveryEvent,
  type DeliveryLoop,
} from "./DeliveryLoop.ts";

const start = { type: "start" } as const;
const ready = { type: "code_ready", sha: "a" } as const;
const approved = { type: "review", sha: "a", verdict: "approved", findings: [] } as const;
const changes = { ...approved, verdict: "changes_requested", findings: ["fix this"] } as const;
const published = { type: "published", sha: "a" } as const;
const passed = { type: "ci", sha: "a", status: "passed", url: "https://example.org/run" } as const;
const failed = { ...passed, status: "failed" } as const;
const resume = { type: "resume" } as const;
const cancel = { type: "cancel" } as const;

function advance(loop: DeliveryLoop | null, event: DeliveryEvent) {
  const result = reduceDeliveryLoop(loop, event, "now");
  if (!result.ok) throw new Error(result.reason);
  assert.isFalse(result.duplicate);
  assert.equal(result.requiredStep, requiredStep(result.loop));
  return result.loop;
}

const coding = advance(null, start);
const reviewing = advance(coding, ready);
const fixing = advance(reviewing, changes);
const publishing = advance(reviewing, approved);
const ci = advance(publishing, published);
const done = advance(ci, passed);
const escalated = advance({ ...reviewing, maxRounds: 0 }, changes);
const cancelled = advance(coding, cancel);

describe("delivery loop", () => {
  it("starts in coding with a default budget of three", () => {
    assert.include(coding, { stage: "coding", round: 0, maxRounds: 3, fixRounds: 0 });
  });
  it("opens the first review for the submitted head", () => {
    assert.include(reviewing, { stage: "reviewing", round: 1, headSha: "a" });
  });
  it("keeps only bounded actionable findings on a changes request", () => {
    const loop = advance(reviewing, {
      ...changes,
      findings: [" ", ...Array<string>(21).fill("x".repeat(281))],
    });
    assert.include(loop, { stage: "fixing", fixRounds: 1, verdict: "changes_requested" });
    assert.deepEqual(loop.findings, Array(20).fill("x".repeat(280)));
  });
  it("allows publication after approval", () => {
    assert.include(publishing, { stage: "publishing", reviewedSha: "a", verdict: "approved" });
  });
  it("waits for CI on the published head", () => {
    assert.include(ci, { stage: "ci", publishedSha: "a" });
  });
  it("finishes on passing CI", () => {
    assert.equal(done.stage, "done");
    assert.deepEqual(done.ci, { status: "passed", url: passed.url });
  });
  it("charges failed CI to the same fix budget", () => {
    const loop = advance({ ...ci, fixRounds: 2 }, failed);
    assert.include(loop, { stage: "fixing", fixRounds: 3 });
    assert.equal(loop.ci?.status, "failed");
  });
  it.each([fixing, publishing, advance(ci, failed)])(
    "requires review for the replacement head ($stage, $verdict)",
    (loop) => {
      const next = advance(loop, { ...ready, sha: "b" });
      assert.include(next, {
        stage: "reviewing",
        round: 2,
        headSha: "b",
        reviewedSha: null,
        verdict: null,
        publishedSha: null,
        ci: null,
        fixRounds: loop.fixRounds,
      });
      assert.deepEqual(next.findings, []);
    },
  );
  it("holds the fix immediately when the budget is zero", () => {
    assert.include(escalated, { stage: "escalated", heldStage: "fixing", fixRounds: 1 });
  });
  it("escalates a CI failure only past the last allowed round", () => {
    const loop = advance({ ...ci, fixRounds: 3 }, failed);
    assert.include(loop, { stage: "escalated", heldStage: "fixing", fixRounds: 4 });
  });
  it("resumes the held step with a fresh budget and keeps the evidence", () => {
    const next = advance(escalated, resume);
    assert.include(next, { stage: "fixing", heldStage: null, fixRounds: 0, round: 1 });
    assert.deepEqual(next.findings, changes.findings);
  });
  it.each([coding, reviewing, fixing, publishing, ci, escalated])("cancels from $stage", (loop) => {
    assert.include(advance(loop, cancel), { stage: "cancelled", heldStage: null });
  });
  it.each([
    [null, start],
    [coding, ready],
    [reviewing, changes],
    [reviewing, approved],
    [publishing, published],
    [ci, passed],
    [ci, failed],
    [coding, cancel],
    [escalated, resume],
    [{ ...reviewing, maxRounds: 0 }, changes],
    [{ ...ci, maxRounds: 0 }, failed],
  ] as const)("deduplicates %o → %o", (loop, event) => {
    const next = advance(loop, event);
    assert.deepEqual(reduceDeliveryLoop(next, event, "later"), {
      ok: true,
      duplicate: true,
      loop: next,
      requiredStep: requiredStep(next),
    });
  });
  it.each([
    [null, ready, "not_started"],
    [null, { ...start, maxRounds: -1 }, "invalid_max_rounds"],
    [null, { ...start, maxRounds: 0.5 }, "invalid_max_rounds"],
    [coding, { ...start, maxRounds: 4 }, "invalid_max_rounds"],
    [coding, { ...ready, sha: " " }, "missing_sha"],
    [reviewing, { ...ready, sha: "b" }, "wrong_stage"],
    [reviewing, { ...approved, sha: "old" }, "stale_sha"],
    [reviewing, { ...changes, findings: [] }, "missing_findings"],
    [reviewing, { ...changes, findings: [" "] }, "missing_findings"],
    [reviewing, published, "unreviewed_sha"],
    [fixing, approved, "wrong_stage"],
    [fixing, ready, "unchanged_sha"],
    [fixing, published, "unreviewed_sha"],
    [publishing, changes, "wrong_stage"],
    [publishing, { ...published, sha: "other" }, "unreviewed_sha"],
    [publishing, passed, "wrong_stage"],
    [ci, { ...failed, sha: "old" }, "stale_sha"],
    [ci, ready, "wrong_stage"],
    [done, failed, "wrong_stage"],
    [done, cancel, "wrong_stage"],
    [fixing, resume, "wrong_stage"],
    [escalated, { ...ready, sha: "b" }, "wrong_stage"],
    [cancelled, ready, "wrong_stage"],
  ] as const)("rejects %o → %o as %s", (loop, event, reason) => {
    assert.deepEqual(reduceDeliveryLoop(loop, event, "later"), { ok: false, reason });
  });
});
