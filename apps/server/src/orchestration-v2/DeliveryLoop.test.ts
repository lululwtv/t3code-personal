import { assert, describe, it } from "@effect/vitest";
import * as Schema from "effect/Schema";
import {
  reduceDeliveryLoop,
  requiredStep,
  type DeliveryEvent,
  DeliveryLoop,
} from "./DeliveryLoop.ts";

const start = { type: "start", deliveryMode: "direct" } as const;
const ready = { type: "code_ready", sha: "a" } as const;
const published = { type: "published", sha: "a" } as const;
const opened = { ...published, prUrl: "https://example.org/repo/pull/1" };
const merged = { type: "merged", sha: "merge" } as const;
const passed = { type: "ci", sha: "a", status: "passed", url: "https://example.org/run" } as const;
const failed = { ...passed, status: "failed" } as const;
const resume = { type: "resume" } as const;
const cancel = { type: "cancel" } as const;

function advance(loop: DeliveryLoop | null, event: DeliveryEvent) {
  const result = reduceDeliveryLoop(loop, event, "2026-12-21T00:00:00.000Z");
  if (!result.ok) throw new Error(result.reason);
  assert.isFalse(result.duplicate);
  assert.equal(result.requiredStep, requiredStep(result.loop));
  return result.loop;
}

const coding = advance(null, start);
const publishing = advance(coding, ready);
const ci = advance(publishing, published);
const done = advance(ci, passed);
const retry = advance(ci, failed);
const escalated = advance({ ...ci, maxRounds: 0 }, failed);
const cancelled = advance(coding, cancel);
const pr = advance(advance(null, { type: "start" }), ready);
const waiting = advance(pr, opened);
const mergedCi = advance(waiting, merged);

describe("delivery loop", () => {
  it("publishes the current head and finishes on passing CI", () => {
    assert.include(requiredStep(publishing), "Push a to main");
    assert.include(coding, { stage: "coding", round: 0, maxRounds: 3, fixRounds: 0 });
    assert.include(publishing, { stage: "publishing", round: 1, headSha: "a" });
    assert.include(ci, { stage: "ci", publishedSha: "a" });
    assert.equal(done.stage, "done");
    assert.deepEqual(done.ci, { status: "passed", url: passed.url });
  });
  it("defaults to a PR, waits for approval and checks the merge commit on main", () => {
    assert.equal(pr.deliveryMode, "pr");
    assert.include(requiredStep(pr), "Open a PR for a");
    assert.include(waiting, { stage: "publishing", prUrl: opened.prUrl, publishedSha: null });
    assert.include(requiredStep(waiting), opened.prUrl);
    assert.include(mergedCi, { stage: "ci", headSha: "a", publishedSha: "merge" });
    assert.include(requiredStep(mergedCi), "merge");
    assert.equal(advance(mergedCi, { ...passed, sha: merged.sha }).stage, "done");
    const next = advance(advance(mergedCi, { ...failed, sha: merged.sha }), { ...ready, sha: "b" });
    assert.isUndefined(next.prUrl);
    assert.isNull(next.publishedSha);
    assert.include(requiredStep(next), "Open a PR for b");
  });
  it("requires a replacement head after failed CI and forgets the previous publication", () => {
    assert.include(retry, { stage: "coding", fixRounds: 1 });
    assert.equal(retry.ci?.status, "failed");
    const next = advance(retry, { ...ready, sha: "b" });
    assert.include(next, {
      stage: "publishing",
      round: 2,
      headSha: "b",
      publishedSha: null,
      ci: null,
      fixRounds: 1,
    });
    assert.deepEqual(reduceDeliveryLoop(next, published, "later"), {
      ok: false,
      reason: "stale_sha",
    });
  });
  it("escalates only past the last allowed round and resumes with a fresh budget", () => {
    assert.equal(advance({ ...ci, fixRounds: 2 }, failed).stage, "coding");
    assert.equal(advance({ ...ci, fixRounds: 3 }, failed).stage, "escalated");
    assert.include(escalated, { stage: "escalated", heldStage: "coding", fixRounds: 1 });
    const next = advance(escalated, resume);
    assert.include(next, { stage: "coding", heldStage: null, fixRounds: 0, round: 1 });
    assert.deepEqual(next.ci, escalated.ci);
  });
  it("loads legacy review, fix and escalation rows without reopening a review", () => {
    const decode = Schema.decodeUnknownSync(DeliveryLoop);
    const { deliveryMode: _mode, ...old } = pr;
    assert.deepEqual(decode(old), pr);
    const legacy = { ...publishing, findings: ["old"], verdict: null, reviewedSha: null };
    assert.deepEqual(decode({ ...legacy, stage: "reviewing" }), publishing);
    assert.equal(decode({ ...legacy, stage: "fixing" }).stage, "coding");
    const held = decode({ ...escalated, heldStage: "fixing" });
    assert.equal(advance(held, resume).stage, "coding");
  });
  it.each([coding, publishing, ci, escalated])("cancels from $stage", (loop) => {
    assert.include(advance(loop, cancel), { stage: "cancelled", heldStage: null });
  });
  it.each([
    [null, start],
    [coding, ready],
    [publishing, published],
    [pr, opened],
    [waiting, merged],
    [ci, passed],
    [ci, failed],
    [coding, cancel],
    [escalated, resume],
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
    [coding, { ...start, maxRounds: 4 }, "loop_exists"],
    [coding, { ...ready, sha: " " }, "missing_sha"],
    [retry, ready, "unchanged_sha"],
    [coding, published, "stale_sha"],
    [publishing, { ...published, sha: "other" }, "stale_sha"],
    [publishing, passed, "wrong_stage"],
    [publishing, opened, "unexpected_pr_url"],
    [publishing, merged, "unexpected_merge"],
    [pr, published, "missing_pr_url"],
    [pr, { ...opened, prUrl: " " }, "missing_pr_url"],
    [pr, { ...opened, prUrl: "invalid" }, "missing_pr_url"],
    [pr, merged, "pr_not_published"],
    [pr, { ...opened, sha: "other" }, "stale_sha"],
    [waiting, passed, "wrong_stage"],
    [waiting, { ...opened, prUrl: "https://example.org/repo/pull/2" }, "wrong_stage"],
    [mergedCi, passed, "stale_sha"],
    [ci, ready, "wrong_stage"],
    [ci, { ...failed, sha: "old" }, "stale_sha"],
    [done, failed, "wrong_stage"],
    [done, cancel, "wrong_stage"],
    [retry, resume, "wrong_stage"],
    [escalated, { ...ready, sha: "b" }, "wrong_stage"],
    [cancelled, ready, "wrong_stage"],
  ] as const)("rejects %o → %o as %s", (loop, event, reason) => {
    assert.deepEqual(reduceDeliveryLoop(loop, event, "later"), { ok: false, reason });
  });
});
