// @effect-diagnostics nodeBuiltinImport:off - the restart fixture needs a real temporary database file.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as Fiber from "effect/Fiber";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { reduceDeliveryLoop, requiredStep, type DeliveryEvent } from "./DeliveryLoop.ts";
import {
  acceptedCompletion,
  applyLoopTransition,
  blockTask,
  expireBlocked,
  continueReviewedWork,
  runEnded,
  claimDispatch,
  controlOwnerQueue,
  dependencyResolved,
  dispatchSent,
  holdTask,
  ownerWorkCheckpoint,
  ownerQueueEntries,
  recordRequest,
  releaseClaim,
  responseSettled,
  taskCompleted,
  withdrawRequest,
  workItemId,
  type CompletionRun,
  type OwnerWorkState,
  type WorkResult,
} from "./OwnerWork.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import { heldPendingAttachmentIds } from "./OwnerWorkLoop.ts";
import { sweepStalePendingAttachments, writeHeldPendingAttachments } from "../attachmentStore.ts";
import * as OwnerWorkLoop from "./OwnerWorkLoop.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { ThreadId } from "@t3tools/contracts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as OwnerWorkStore from "./OwnerWorkStore.ts";
import { ownerWorkNotice } from "./OwnerWorkNotice.ts";

const OWNER = "thread:fixture-owner";
const user = { kind: "user" } as const;
const owner = { kind: "owner" } as const;
const peer = { kind: "peer", threadId: "thread:fixture-peer" } as const;
const system = { kind: "system" } as const;
const empty: OwnerWorkState = { items: [], dispatches: [] };
const id = (source: string) => workItemId(OWNER, source);
const request = (sourceId: string, actor: typeof user | typeof peer = user) => ({
  ownerThreadId: OWNER,
  sourceId,
  actor,
  title: `Task ${sourceId}`,
  nextStep: `Do ${sourceId}`,
});
const ok = (result: WorkResult) => {
  assert.isTrue(result.ok, JSON.stringify(result));
  if (!result.ok) throw new Error("unreachable");
  return result;
};
/** The dispatcher acknowledged every reservation: their turns reached the owner. */
const delivered = (state: OwnerWorkState): OwnerWorkState => ({
  ...state,
  dispatches: state.dispatches.map((dispatch) =>
    dispatch.status === "pending" ? { ...dispatch, status: "sent" as const } : dispatch,
  ),
});
/** The owner's live run, started by `userMessageId`; `receipt` says the server matched evidence. */
const viaRun = (userMessageId: string, receipt = true, runId = "run:owner") => ({
  run: { runId, userMessageId } as CompletionRun | null,
  receipt,
});
const prompt = (sourceId: string, revision = 1) => `owner-work-message:${id(sourceId)}#${revision}`;
const status = (state: OwnerWorkState, source: string) =>
  state.items.find((item) => item.id === id(source))?.status;

const source = (sourceId: string) => ({
  commandId: `cmd-${sourceId}`,
  messageId: sourceId,
  sender: "user" as const,
  envelope: "{}",
});

describe("blocked completion", () => {
  const input = { itemId: id("a"), actor: owner };
  const opened = delivered(ok(recordRequest(empty, request("a"))).state);
  const queued = ok(recordRequest(opened, request("b"))).state;
  const dependency = { kind: "user", reason: "Confirm release" } as const;
  const blocked = ok(blockTask(queued, { ...input, dependency })).state;
  const complete = { ...input, evidence: "release verified", ...viaRun(prompt("a")) };
  it("clears a user wait without disturbing the next active item", () => {
    const done = ok(taskCompleted(blocked, complete));
    assert.isNull(done.next);
    assert.isNull(done.state.items[0]?.dependency);
    assert.deepStrictEqual(done.state.items[1], blocked.items[1]);
    assert.isTrue(ok(dependencyResolved(done.state, { actor: system, dependency })).duplicate);
    assert.deepEqual(taskCompleted(blocked, { ...complete, ...viaRun(prompt("b")) }), {
      ok: false,
      reason: "wrong_run",
    });
  });
  it("drops interrupted claims and starts waiting work once on success", () => {
    const waiting = ok(
      blockTask(queued, { ...input, dependency: { kind: "access", ref: "release" } }),
    ).state;
    const claim = { ...complete, receipt: false, readOnly: true };
    const pending = ok(taskCompleted(waiting, claim)).state;
    const settle = { actor: system, runId: "run:owner" };
    const failed = ok(responseSettled(pending, { ...settle, finalAnswer: null })).state;
    assert.equal(status(failed, "a"), "blocked");
    assert.isNull(failed.items[0]?.pendingRunId);
    const answer = { ...settle, finalAnswer: "confirmed" };
    const done = ok(responseSettled(ok(taskCompleted(failed, claim)).state, answer));
    assert.equal(done.next?.itemId, id("b"));
    assert.isTrue(ok(responseSettled(done.state, answer)).duplicate);
  });
  it("keeps long timed waits parked and honors holds at the deadline", () => {
    const dueAt = "1970-01-05T00:00:00.000Z";
    const time = { kind: "time", dueAt } as const;
    const waiting = ok(blockTask(opened, { ...input, dependency: time })).state;
    const aged = {
      ...waiting,
      items: waiting.items.map((item) => ({ ...item, blockedSince: "1970-01-01T00:00:00.000Z" })),
    };
    assert.isTrue(ok(expireBlocked(aged, Date.parse(dueAt))).duplicate);
    const control = (state: OwnerWorkState, action: "pause" | "cancel" | "resume") =>
      ok(holdTask(state, { ...input, actor: user, action }));
    const due = (state: OwnerWorkState) =>
      ok(dependencyResolved(state, { actor: system, dependency: time }));
    assert.isTrue(due(control(waiting, "cancel").state).duplicate);
    const paused = control(waiting, "pause").state;
    assert.equal(status(control(paused, "resume").state, "a"), "blocked");
    const held = due(paused);
    assert.isNull(held.next);
    assert.equal(status(held.state, "a"), "paused");
    const resumed = control(held.state, "resume");
    assert.equal(resumed.next?.itemId, input.itemId);
    assert.isTrue(due(resumed.state).duplicate);
  });
  it("respects holds, cancellation and pending approval", () => {
    for (const action of ["pause", "cancel"] as const) {
      const held = ok(holdTask(blocked, { ...input, actor: user, action })).state;
      assert.isFalse(taskCompleted(held, complete).ok);
    }
    const approval = ok(
      blockTask(opened, { ...input, dependency: { kind: "approval", requestId: "release" } }),
    ).state;
    assert.isFalse(taskCompleted(approval, complete).ok);
    const expired = {
      ...approval,
      items: approval.items.map((item) => ({ ...item, status: "stalled" as const })),
    };
    assert.deepEqual(taskCompleted(expired, complete), { ok: false, reason: "pending_approval" });
  });
});

describe("owner delivery loops", () => {
  const input = { itemId: id("a"), actor: owner };
  const opened = delivered(ok(recordRequest(empty, request("a"))).state);
  const advance = (state: OwnerWorkState, event: DeliveryEvent) => {
    const item = state.items[0]!;
    const result = reduceDeliveryLoop(item.loop ?? null, event, "2026-12-21T00:00:00Z");
    if (!result.ok) throw new Error(result.reason);
    assert.isFalse(result.duplicate);
    const next = applyLoopTransition(state, item, result.loop);
    assert.equal(next.state.items[0]?.nextStep, result.requiredStep);
    return next.state;
  };
  const sha = "1234567890abcdef";
  const coding = advance(opened, { type: "start", deliveryMode: "direct" });
  const publishing = advance(coding, { type: "code_ready", sha });
  const claim = { ...input, evidence: "verified results", ...viaRun(prompt("a")) };

  it("requires a readable terminal loop even for a verified completion or pending answer", () => {
    const ci = advance(publishing, { type: "published", sha });
    for (const state of [coding, publishing, ci]) {
      assert.deepEqual(taskCompleted(state, claim), {
        ok: false,
        reason: "loop_open",
        requiredStep: requiredStep(state.items[0]!.loop!),
      });
    }
    const unreadable = {
      ...opened,
      items: [{ ...opened.items[0]!, loopUnreadable: true as const }],
    };
    assert.include(taskCompleted(unreadable, claim), { ok: false, reason: "loop_open" });
    const pending = ok(taskCompleted(opened, { ...claim, receipt: false, readOnly: true }));
    const started = advance(pending.state, { type: "start" });
    const settled = ok(
      responseSettled(started, { actor: system, runId: "run:owner", finalAnswer: claim.evidence }),
    );
    assert.equal(status(settled.state, "a"), "active");
    const done = advance(ci, { type: "ci", sha, status: "passed" });
    for (const state of [done, advance(coding, { type: "cancel" })]) {
      assert.equal(status(ok(taskCompleted(state, claim)).state, "a"), "completed");
    }
  });

  it("closes delivered heads without a resume and wakes on missing evidence", () => {
    const end = (state: OwnerWorkState) =>
      ok(
        runEnded(state, {
          dispatchId: state.dispatches.at(-1)!.id,
          runId: "run:delivery",
          userMessageId: prompt("a"),
        }),
      );
    for (const deliveryMode of ["pr", "direct"] as const) {
      const ready = advance(advance(opened, { type: "start", deliveryMode }), {
        type: "code_ready",
        sha,
      });
      const published = advance(ready, {
        type: "published",
        sha,
        ...(deliveryMode === "pr" ? { prUrl: "https://example.org/pull/1" } : {}),
      });
      const head = deliveryMode === "pr" ? "abcdef123" : sha;
      const ci =
        deliveryMode === "pr" ? advance(published, { type: "merged", sha: head }) : published;
      const done = advance(ci, { type: "ci", sha: head, status: "passed" });
      const result = end(done);
      assert.isNull(result.next);
      assert.equal(result.state.items[0]?.status, "completed");
      assert.include(result.state.items[0]?.evidence ?? "", head);
      const item = done.items[0]!;
      assert.equal(
        end({ ...done, items: [{ ...item, loop: { ...item.loop!, publishedSha: null } }] }).next
          ?.kind,
        "prompt",
      );
    }
  });

  it("notifies on escalation and access waits, never retries, resumes or cancellation", () => {
    const notice = (before: OwnerWorkState, after: OwnerWorkState) =>
      ownerWorkNotice(before.items[0], after.items[0]!, after.dispatches)?.text;
    const task = { ...request("a"), title: "**Fix** [login](https://example.org/task) | now" };
    let state = delivered(ok(recordRequest(empty, task)).state);
    state = advance(state, { type: "start", maxRounds: 1, deliveryMode: "direct" });
    for (const head of ["deadbee", sha]) {
      state = advance(state, { type: "code_ready", sha: head });
      const ci = advance(state, { type: "published", sha: head });
      state = advance(ci, { type: "ci", sha: head, status: "failed" });
      assert.equal(
        notice(ci, state),
        head === sha
          ? "stuck on Fix login now after 2 tries, need you"
          : "Fix login now: CI failed, fixing",
      );
    }
    const resumed = ok(holdTask(state, { ...input, actor: user, action: "resume" })).state;
    assert.isUndefined(notice(state, resumed));
    const cancelled = ok(holdTask(resumed, { ...input, actor: user, action: "cancel" })).state;
    assert.isUndefined(notice(resumed, cancelled));
    const blocked = ok(
      blockTask(opened, { ...input, dependency: { kind: "access", ref: "secret" } }),
    );
    assert.equal(notice(opened, blocked.state), "Task a: blocked, need access from you");
  });

  it("resets on progress and escalates after two consecutive idle owner runs", () => {
    let state = coding;
    const end = (revision: number, kind: "prompt" | "escalate") => {
      const delivery = state.dispatches.at(-1)!;
      const result = ok(
        runEnded(state, {
          dispatchId: delivery.id,
          runId: `run-${revision}`,
          userMessageId: prompt("a", revision),
        }),
      );
      assert.equal(result.next?.kind, kind);
      assert.equal(
        ownerWorkNotice(state.items[0], result.state.items[0]!, result.state.dispatches)?.text,
        kind === "escalate" ? "stuck on Task a after 2 tries, need you" : undefined,
      );
      state = delivered(result.state);
      return OwnerWorkLoop.dispatchPrompt(result.state, result.next!);
    };
    assert.include(end(1, "prompt"), "coding, head none");
    end(2, "prompt");
    state = advance(state, { type: "code_ready", sha });
    const wake = end(3, "prompt");
    assert.include(wake, "publishing, head 12345678");
    assert.include(wake, "delivery mode direct");
    assert.include(wake, state.items[0]!.nextStep);
    end(4, "prompt");
    end(5, "escalate");
    assert.equal(status(state, "a"), "stalled");
    state = delivered(ok(holdTask(state, { ...input, actor: user, action: "resume" })).state);
    end(6, "prompt");
    end(7, "escalate");
  });

  it("parks on a delegate, wakes once with loop context, and honors user holds", () => {
    const ci = advance(publishing, { type: "published", sha });
    const fixing = advance(ci, { type: "ci", sha, status: "failed" });
    const dependency = { kind: "task", taskId: "coder" } as const;
    const blocked = ok(blockTask(fixing, { ...input, dependency }));
    assert.isUndefined(
      ownerWorkNotice(fixing.items[0], blocked.state.items[0]!, blocked.state.dispatches),
    );
    const resolved = { actor: system, dependency };
    const wake = ok(dependencyResolved(blocked.state, resolved));
    assert.isNull(wake.next);
    assert.deepEqual(wake.state.items[0]?.loop, fixing.items[0]?.loop);
    assert.isTrue(ok(dependencyResolved(wake.state, resolved)).duplicate);
    const paused = ok(holdTask(wake.state, { ...input, actor: user, action: "pause" }));
    assert.deepEqual(paused.state.items[0]?.loop, fixing.items[0]?.loop);
    const cancelled = ok(holdTask(paused.state, { ...input, actor: user, action: "cancel" }));
    const replaced = ok(recordRequest(fixing, { ...request("b"), supersedes: [id("a")] }));
    for (const result of [cancelled, replaced]) {
      assert.equal(result.state.items[0]?.loop?.stage, "cancelled");
      assert.equal(result.state.items[0]?.nextStep, "Delivery cancelled.");
    }
  });
});

describe("OwnerWork transitions", () => {
  it("parks only the interrupted delivery and advances in order until explicitly resumed", () => {
    const first = delivered(ok(recordRequest(empty, request("a"))).state);
    const queued = ok(recordRequest(first, request("b"))).state;
    const end = {
      dispatchId: `${id("a")}#1`,
      runId: "old",
      userMessageId: prompt("a"),
      interruptedByAgent: true,
    };
    assert.isTrue(ok(runEnded(queued, { ...end, userMessageId: "other" })).duplicate);
    const parked = ok(runEnded(queued, end));
    assert.equal(status(parked.state, "a"), "paused");
    assert.equal(parked.next?.itemId, id("b"));
    const later = ok(recordRequest(parked.state, request("c"))).state;
    assert.equal(status(later, "c"), "ready");
    assert.isTrue(ok(runEnded(later, end)).duplicate);
    const resumed = ok(holdTask(later, { actor: user, action: "resume", itemId: id("a") }));
    assert.equal(status(resumed.state, "a"), "ready");
  });
  it("limits review wakes to the current assignment after either kind of stop", () => {
    const open = (key: string) =>
      delivered(
        ok(
          recordRequest(empty, {
            ...request(key, peer),
            source: { ...source(key), sender: { threadId: peer.threadId } },
          }),
        ).state,
      );
    const end = (key: string) => ({
      dispatchId: id(key) + "#1",
      runId: "run-" + key,
      userMessageId: key,
    });
    const wake = ok(runEnded(open("new"), end("new")));
    const plain = OwnerWorkLoop.dispatchPrompt(wake.state, wake.next!);
    for (const stopped of [
      ok(runEnded(open("old"), { ...end("old"), interruptedByAgent: true })),
      ok(holdTask(open("old"), { itemId: id("old"), actor: user, action: "pause" })),
    ]) {
      const prior = stopped.state.items[0]!;
      const render = (items: OwnerWorkState["items"]) =>
        OwnerWorkLoop.dispatchPrompt(
          { ...wake.state, items: [...items, ...wake.state.items] },
          wake.next!,
        );
      assert.equal(
        render([{ ...prior, source: { ...source("old"), sender: { threadId: "other" } } }]),
        plain,
      );
      const text = render([prior]);
      assert.include(text, "Task old");
      assert.include(text, "unless the user asks");
      assert.isBelow(
        render(Array.from({ length: 10 }, (_, seq) => ({ ...prior, seq, title: "x".repeat(500) })))
          .length,
        plain.length + 600,
      );
    }
  });

  it("binds a wake to the assigning thread, the actual delivery and its current revision", () => {
    const assignment = {
      ...request("a", peer),
      source: { ...source("a"), sender: { threadId: peer.threadId } },
    };
    const opened = delivered(ok(recordRequest(empty, assignment)).state);
    const end = { dispatchId: `${id("a")}#1`, runId: "diagnosis", userMessageId: "a" };
    assert.isTrue(ok(runEnded(opened, { ...end, userMessageId: "other" })).duplicate);
    const claimed = ok(claimDispatch(ok(recordRequest(empty, assignment)).state, end.dispatchId));
    const fast = ok(runEnded(claimed.state, end));
    assert.strictEqual(fast.state.dispatches[0]?.status, "sent");
    const wake = ok(runEnded(opened, end));
    assert.deepStrictEqual(fast, wake);
    assert.strictEqual(wake.next?.reviewer, peer.threadId);
    const waiting = delivered(wake.state);
    assert.isTrue(ok(runEnded(waiting, end)).duplicate);
    const action = { ...source("fix"), sender: assignment.source.sender };
    assert.isTrue(ok(continueReviewedWork(waiting, "wrong", action)).duplicate);
    assert.isTrue(
      ok(continueReviewedWork(waiting, end.runId, { ...action, sender: { threadId: "unrelated" } }))
        .duplicate,
    );
    const resumed = delivered(ok(continueReviewedWork(waiting, end.runId, action)).state);
    assert.isTrue(ok(continueReviewedWork(resumed, end.runId, action)).duplicate);
    assert.isTrue(ok(runEnded(resumed, { ...end, runId: "stale" })).duplicate);
    assert.strictEqual(resumed.items[0]?.revision, 2);
    assert.strictEqual(resumed.dispatches.at(-1)?.followUp?.messageId, "fix");
    for (const control of ["pause", "cancel"] as const) {
      const hold = (state: OwnerWorkState) =>
        ok(holdTask(state, { itemId: id("a"), actor: user, action: control })).state;
      assert.isTrue(ok(runEnded(hold(opened), end)).duplicate);
      assert.isTrue(ok(continueReviewedWork(hold(waiting), end.runId, action)).duplicate);
      assert.isFalse(claimDispatch(hold(wake.state), wake.next!.id).ok);
    }
  });

  it("escalates a stalled assignment to its assigning thread and resets retries on resume", () => {
    const sender = { threadId: peer.threadId };
    let state = delivered(
      ok(recordRequest(empty, { ...request("a", peer), source: { ...source("a"), sender } })).state,
    );
    const endRun = (runId: string) => {
      const delivery = state.dispatches.at(-1)!;
      const userMessageId =
        delivery.followUp?.messageId ??
        (delivery.kind === "source" ? "a" : `owner-work-message:${delivery.id}`);
      return ok(runEnded(state, { dispatchId: delivery.id, runId, userMessageId }));
    };
    for (const runId of ["r1", "r2"]) {
      const review = endRun(runId);
      assert.strictEqual(review.next?.kind, "review");
      const fix = { ...source(`fix-${runId}`), sender };
      state = delivered(ok(continueReviewedWork(delivered(review.state), runId, fix)).state);
    }
    const escalated = endRun("r3");
    assert.strictEqual(escalated.next?.kind, "escalate");
    assert.strictEqual(escalated.next?.reviewer, peer.threadId);
    const resume = { itemId: id("a"), actor: user, action: "resume" } as const;
    state = delivered(ok(holdTask(delivered(escalated.state), resume)).state);
    assert.strictEqual(endRun("r4").next?.kind, "review");
  });

  it("keeps a precise blocker parked and cannot revive it with the old run end", () => {
    const state = delivered(ok(recordRequest(empty, request("a"))).state);
    const end = { dispatchId: `${id("a")}#1`, runId: "wait", userMessageId: prompt("a") };
    const dependency = { kind: "approval", requestId: "release" } as const;
    const blocked = ok(blockTask(state, { itemId: id("a"), actor: owner, dependency })).state;
    assert.isTrue(ok(runEnded(blocked, end)).duplicate);
    assert.isTrue(
      ok(
        dependencyResolved(blocked, {
          actor: system,
          dependency: { ...dependency, requestId: "other" },
        }),
      ).duplicate,
    );
    const resumed = ok(dependencyResolved(blocked, { actor: system, dependency }));
    assert.strictEqual(resumed.next?.revision, 2);
    assert.isTrue(ok(runEnded(delivered(resumed.state), end)).duplicate);
  });

  it("allows one explicit user resume while a delegate is running", () => {
    const state = delivered(ok(recordRequest(empty, request("a"))).state);
    const dependency = { kind: "task", taskId: "task-1" } as const;
    const blocked = ok(blockTask(state, { itemId: id("a"), actor: owner, dependency }));
    const [entry] = ownerQueueEntries(blocked.state);
    const resumed = ok(controlOwnerQueue(blocked.state, { ...entry!, type: "resume" }));
    assert.strictEqual(resumed.next?.revision, 2);
    assert.isNull(resumed.state.items[0]?.dependency);
    for (const next of [
      resumed.state,
      ok(claimDispatch(resumed.state, resumed.next!.id)).state,
      delivered(resumed.state),
    ]) {
      assert.isTrue(ok(dependencyResolved(next, { actor: system, dependency })).duplicate);
      assert.isTrue(
        ok(holdTask(next, { itemId: id("a"), actor: user, action: "resume" })).duplicate,
      );
    }
  });

  it("rejects a stale Resume after a paused dependency is satisfied", () => {
    const admitted = delivered(ok(recordRequest(empty, request("waiting"))).state);
    const dependency = { kind: "task", taskId: "fixture-dependency" } as const;
    const blocked = ok(blockTask(admitted, { itemId: id("waiting"), actor: owner, dependency }));
    const paused = ok(
      holdTask(blocked.state, { itemId: id("waiting"), actor: user, action: "pause" }),
    );
    const [snapshot] = ownerQueueEntries(paused.state);
    const resolved = ok(dependencyResolved(paused.state, { actor: system, dependency }));
    assert.deepStrictEqual(
      controlOwnerQueue(resolved.state, {
        type: "resume",
        id: id("waiting"),
        revision: snapshot!.revision,
        status: "paused",
        waitsOn: snapshot!.waitsOn,
      }),
      { ok: false, reason: "queue_changed" },
    );
  });
  it("clears only the confirmed queued items and rejects a stale confirmation", () => {
    const first = ok(recordRequest(empty, request("active")));
    const queue = ok(
      recordRequest(delivered(first.state), { ...request("photo"), source: source("photo") }),
    );
    const newer = ok(recordRequest(queue.state, request("newer")));
    assert.deepStrictEqual(controlOwnerQueue(newer.state, { type: "clear", ids: [id("photo")] }), {
      ok: false,
      reason: "queue_changed",
    });
    const paused = ok(holdTask(newer.state, { itemId: id("newer"), actor: user, action: "pause" }));
    const entries = ownerQueueEntries(paused.state);
    assert.deepStrictEqual(
      entries.map((entry) => [entry.seq, entry.status]),
      [
        [1, "active"],
        [2, "ready"],
        [3, "paused"],
      ],
    );
    assert.isFalse("source" in entries[1]!);
    const cleared = ok(controlOwnerQueue(paused.state, { type: "clear", ids: [id("photo")] }));
    assert.strictEqual(status(cleared.state, "active"), "active");
    assert.strictEqual(status(cleared.state, "photo"), "cancelled");
    assert.strictEqual(status(cleared.state, "newer"), "paused");
    assert.isNull(cleared.next);
    assert.deepStrictEqual(cleared.state.dispatches, paused.state.dispatches);
    assert.deepStrictEqual(
      controlOwnerQueue(cleared.state, {
        type: "resume",
        id: id("photo"),
        revision: 0,
        status: "ready",
        waitsOn: null,
      }),
      { ok: false, reason: "queue_changed" },
    );
  });
  it("keeps the ready queue parked when deferred work completes after the current item was cancelled", () => {
    const a = ok(recordRequest(empty, request("a")));
    const b = ok(recordRequest(a.state, request("b", peer)));
    const cancelled = ok(holdTask(b.state, { itemId: id("a"), actor: user, action: "cancel" }));
    const dependency = { kind: "task", taskId: "task-1" } as const;
    const waiting = ok(
      recordRequest(cancelled.state, { ...request("c"), actor: owner, dependency }),
    );
    const active = ok(dependencyResolved(waiting.state, { actor: system, dependency }));
    const done = ok(
      taskCompleted(delivered(active.state), {
        itemId: id("deferred:c"),
        actor: owner,
        evidence: "fixture green",
        run: { runId: "notice", userMessageId: "completion", delegateTaskId: "task-1" },
        receipt: true,
      }),
    );
    assert.isNull(done.next);
    assert.strictEqual(status(done.state, "deferred:c"), "completed");
    assert.strictEqual(status(done.state, "b"), "ready");
    assert.include(ownerWorkCheckpoint(done.state), "even if deferred work completes");
    const resumed = ok(holdTask(done.state, { itemId: id("b"), actor: user, action: "resume" }));
    assert.strictEqual(resumed.next?.itemId, id("b"));
  });

  it("starts only on admission into an empty list and keeps the current item", () => {
    const a = ok(recordRequest(empty, { ...request("a"), source: source("a") }));
    assert.strictEqual(a.next?.id, `${id("a")}#1`);
    assert.strictEqual(a.next?.kind, "source");
    const b = ok(recordRequest(a.state, request("b", peer)));
    assert.isNull(b.next);
    assert.strictEqual(status(b.state, "a"), "active");
    assert.strictEqual(status(b.state, "b"), "ready");
    // A duplicate admission (same source) is a replay.
    assert.isTrue(ok(recordRequest(b.state, request("b", peer))).duplicate);
  });

  it("starts fresh input around an orphan while preserving older queue entries", () => {
    const first = ok(
      recordRequest(empty, { ...request("withdrawn"), source: source("withdrawn") }),
    );
    const held = ok(
      recordRequest(delivered(first.state), { ...request("held"), source: source("held") }),
    );
    const fresh = { ...request("fresh"), source: source("fresh"), recoverOrphan: true };
    const continued = ok(recordRequest(held.state, fresh));
    assert.strictEqual(status(continued.state, "withdrawn"), "stalled");
    assert.strictEqual(status(continued.state, "held"), "ready");
    assert.strictEqual(status(continued.state, "fresh"), "active");
    assert.strictEqual(continued.next?.itemId, id("fresh"));
    assert.notInclude(ownerWorkCheckpoint(continued.state), "Do withdrawn");
    assert.isTrue(ok(recordRequest(continued.state, fresh)).duplicate);
    const failed = ok(withdrawRequest(continued.state, id("fresh")));
    const retried = ok(recordRequest(failed.state, { ...request("retry"), recoverOrphan: true }));
    assert.strictEqual(retried.next?.itemId, id("retry"));
    assert.strictEqual(status(retried.state, "withdrawn"), "stalled");
    assert.strictEqual(status(retried.state, "held"), "ready");
    const done = ok(
      taskCompleted(delivered(continued.state), {
        itemId: id("fresh"),
        actor: owner,
        evidence: "fixture check passed",
        ...viaRun("fresh"),
      }),
    );
    assert.isNull(done.next);
    assert.strictEqual(status(done.state, "held"), "ready");
    const cancelled = ok(
      holdTask(done.state, { itemId: id("withdrawn"), action: "cancel", actor: user }),
    );
    const resumed = ok(
      holdTask(cancelled.state, { itemId: id("held"), action: "resume", actor: user }),
    );
    assert.strictEqual(resumed.next?.itemId, id("held"));
    assert.strictEqual(status(resumed.state, "withdrawn"), "cancelled");
    const paused = ok(
      holdTask(held.state, { itemId: id("withdrawn"), action: "pause", actor: user }),
    );
    const afterPause = ok(recordRequest(paused.state, fresh));
    assert.strictEqual(status(afterPause.state, "withdrawn"), "paused");
    assert.strictEqual(status(afterPause.state, "fresh"), "active");
    assert.equal(afterPause.next?.itemId, id("fresh"));
  });

  it("advances only on completion of a delivered item, then reserves the held message", () => {
    const a = ok(recordRequest(empty, request("a")));
    const b = ok(recordRequest(a.state, { ...request("b", peer), source: source("b") }));
    // A's turn was reserved but not acknowledged: a completion cannot come from that run.
    assert.deepStrictEqual(
      taskCompleted(b.state, {
        itemId: id("a"),
        actor: owner,
        evidence: "fixture green",
        ...viaRun(prompt("a")),
      }),
      { ok: false, reason: "not_delivered" },
    );
    const done = ok(
      taskCompleted(delivered(b.state), {
        itemId: id("a"),
        actor: owner,
        evidence: "fixture green",
        ...viaRun(prompt("a")),
      }),
    );
    assert.strictEqual(done.next?.itemId, id("b"));
    // The accepted completion is bound to the revision and dispatch that delivered A.
    assert.deepStrictEqual(acceptedCompletion(done.state, id("a")), {
      itemId: id("a"),
      revision: 1,
      dispatchId: `${id("a")}#1`,
      evidence: "fixture green",
      runId: "run:owner",
      proof: "receipt",
    });
    assert.isNull(acceptedCompletion(done.state, id("b")));
    // B's own admitted message, never sent while A was open, is reserved for delivery.
    assert.strictEqual(done.next?.kind, "source");
    assert.strictEqual(done.next?.status, "pending");
    assert.deepStrictEqual(
      taskCompleted(done.state, {
        itemId: id("b"),
        actor: owner,
        evidence: "forged",
        ...viaRun("b"),
      }),
      { ok: false, reason: "not_delivered" },
    );
    assert.strictEqual(status(done.state, "b"), "active");
    const replay = ok(
      taskCompleted(done.state, {
        itemId: id("a"),
        actor: owner,
        evidence: "fixture green",
        ...viaRun(prompt("a")),
      }),
    );
    assert.isTrue(replay.duplicate);
  });

  it("rejects advances that are unauthorized, unverified or for a non-current item", () => {
    const b = ok(
      recordRequest(delivered(ok(recordRequest(empty, request("a"))).state), request("b")),
    );
    for (const actor of [user, peer, system]) {
      const r = taskCompleted(b.state, {
        itemId: id("a"),
        actor,
        evidence: "x",
        ...viaRun(prompt("a")),
      });
      assert.deepStrictEqual(r, { ok: false, reason: "unauthorized" });
    }
    assert.deepStrictEqual(
      taskCompleted(b.state, {
        itemId: id("a"),
        actor: owner,
        evidence: "  ",
        ...viaRun(prompt("a")),
      }),
      { ok: false, reason: "missing_evidence" },
    );
    assert.deepStrictEqual(
      taskCompleted(b.state, {
        itemId: id("b"),
        actor: owner,
        evidence: "x",
        ...viaRun(prompt("a")),
      }),
      { ok: false, reason: "not_active" },
    );
    assert.deepStrictEqual(recordRequest(b.state, { ...request("c"), actor: system }), {
      ok: false,
      reason: "unauthorized",
    });
  });

  it("retires legacy turn-end reminders during recovery", () => {
    const state = delivered(ok(recordRequest(empty, request("a"))).state);
    for (const status of ["pending", "claimed"] as const) {
      const reminder = { ...state.dispatches[0]!, id: `${id("a")}#1@run:first`, status };
      const recovered = ok(
        claimDispatch({ ...state, dispatches: [...state.dispatches, reminder] }, reminder.id),
      );
      assert.isNull(recovered.next);
      assert.strictEqual(recovered.state.dispatches.at(-1)?.status, "cancelled");
    }
  });

  it("requires a verified delivery of the current revision", () => {
    const b = ok(
      recordRequest(delivered(ok(recordRequest(empty, request("a"))).state), request("b")),
    );
    const complete = (run: ReturnType<typeof viaRun>) =>
      taskCompleted(b.state, { itemId: id("a"), actor: owner, evidence: "fixture green", ...run });
    // No live run, or a run another message started (a steer, a peer send, an older turn).
    assert.deepStrictEqual(complete({ run: null, receipt: true }), {
      ok: false,
      reason: "wrong_run",
    });
    assert.deepStrictEqual(complete(viaRun("message:steer")), { ok: false, reason: "wrong_run" });
    // Another revision's delivery does not bind either.
    assert.deepStrictEqual(complete(viaRun(prompt("a", 2))), { ok: false, reason: "wrong_run" });
    // A forged claim that no receipt of the run contains is refused, and A stays current.
    assert.deepStrictEqual(complete(viaRun(prompt("a"), false)), {
      ok: false,
      reason: "unverified_evidence",
    });
    assert.strictEqual(status(b.state, "a"), "active");
  });

  it("completes read-only work when the claiming run completes, even if its answer omits the evidence", () => {
    const b = ok(
      recordRequest(delivered(ok(recordRequest(empty, request("a"))).state), request("b")),
    );
    const claim = (evidence: string, readOnly = true) =>
      taskCompleted(b.state, {
        itemId: id("a"),
        actor: owner,
        evidence,
        ...viaRun(prompt("a"), false),
        readOnly,
      });
    // Too short to match anything meaningfully.
    assert.deepStrictEqual(claim("ok"), { ok: false, reason: "unverified_evidence" });
    const pending = ok(claim("audit shows 0 open findings"));
    // Waiting until the run ends: the item stays current and nothing else starts.
    assert.isNull(pending.next);
    assert.strictEqual(status(pending.state, "a"), "active");
    assert.isNull(acceptedCompletion(pending.state, id("a")));
    // Only the system, at the claiming run's end, decides it.
    assert.deepStrictEqual(
      responseSettled(pending.state, { actor: owner, runId: "run:owner", finalAnswer: "x" }),
      { ok: false, reason: "unauthorized" },
    );
    assert.isTrue(
      ok(
        responseSettled(pending.state, {
          actor: system,
          runId: "run:other",
          finalAnswer: "audit shows 0 open findings",
        }),
      ).duplicate,
    );
    // An interrupted or failed run settles no answer: the claim drops and the item continues.
    const dropped = ok(
      responseSettled(pending.state, {
        actor: system,
        runId: "run:owner",
        finalAnswer: null,
      }),
    );
    assert.strictEqual(status(dropped.state, "a"), "active");
    assert.isNull(dropped.state.items[0]?.pendingRunId);
    const done = ok(
      responseSettled(pending.state, {
        actor: system,
        runId: "run:owner",
        finalAnswer: "Diagnosis closed.",
      }),
    );
    assert.strictEqual(done.next?.itemId, id("b"));
    assert.deepStrictEqual(acceptedCompletion(done.state, id("a")), {
      itemId: id("a"),
      revision: 1,
      dispatchId: `${id("a")}#1`,
      evidence: "audit shows 0 open findings",
      runId: "run:owner",
      proof: "response",
    });
  });

  it("does not continue the next item after a read-only completion of the previous one", () => {
    const b = ok(
      recordRequest(delivered(ok(recordRequest(empty, request("a"))).state), {
        ...request("b"),
        source: source("b"),
      }),
    );
    const pending = ok(
      taskCompleted(b.state, {
        itemId: id("a"),
        actor: owner,
        evidence: "audit shows 0 open findings",
        ...viaRun(prompt("a"), false),
        readOnly: true,
      }),
    );
    const done = ok(
      responseSettled(pending.state, {
        actor: system,
        runId: "run:owner",
        finalAnswer: "audit shows 0 open findings",
      }),
    );
    assert.strictEqual(done.next?.itemId, id("b"));
    const sent = ok(dispatchSent(done.state, done.next!.id)).state;
    const after = ok(
      responseSettled(sent, {
        actor: system,
        runId: "run:owner",
        finalAnswer: "audit shows 0 open findings",
      }),
    );
    assert.isNull(after.next);
    assert.strictEqual(after.state.dispatches.filter((d) => d.itemId === id("b")).length, 1);
  });

  it("parks the current item on a block and resumes it on its exact dependency", () => {
    const b = ok(recordRequest(ok(recordRequest(empty, request("a"))).state, request("b")));
    const blocked = ok(
      blockTask(b.state, {
        itemId: id("a"),
        actor: owner,
        dependency: { kind: "task", taskId: "task-1" },
      }),
    );
    assert.isNull(blocked.next);
    assert.strictEqual(status(blocked.state, "a"), "blocked");
    assert.strictEqual(status(blocked.state, "b"), "ready");
    assert.isTrue(
      ok(
        dependencyResolved(blocked.state, {
          actor: system,
          dependency: { kind: "task", taskId: "x" },
        }),
      ).duplicate,
    );
    assert.deepStrictEqual(
      dependencyResolved(blocked.state, {
        actor: owner,
        dependency: { kind: "task", taskId: "task-1" },
      }),
      { ok: false, reason: "unauthorized" },
    );
    const woke = ok(
      dependencyResolved(blocked.state, {
        actor: system,
        dependency: { kind: "task", taskId: "task-1" },
      }),
    );
    assert.isNull(woke.next);
    assert.strictEqual(status(woke.state, "a"), "active");
    assert.strictEqual(status(woke.state, "b"), "ready");
  });

  it("reuses active work, admits past a block and accepts an earlier delivery after the queue advances", () => {
    const dependency = { kind: "task", taskId: "child" } as const;
    const blocked = ok(
      recordRequest(delivered(ok(recordRequest(empty, request("a"))).state), {
        ...request("wait"),
        actor: owner,
        dependency,
      }),
    );
    assert.equal(blocked.blockedItemId, id("a"));
    assert.lengthOf(blocked.state.items, 1);
    const busy = delivered(ok(recordRequest(blocked.state, request("b", peer))).state);
    const resolved = ok(dependencyResolved(busy, { actor: system, dependency }));
    assert.equal(status(resolved.state, "a"), "ready");
    assert.equal(status(resolved.state, "b"), "active");
    const complete = (state: OwnerWorkState, key: string) =>
      ok(
        taskCompleted(state, {
          actor: owner,
          itemId: id(key),
          evidence: "fixture green",
          ...viaRun(prompt(key)),
        }),
      );
    const next = complete(resolved.state, "b");
    assert.isNull(next.next);
    assert.equal(status(next.state, "a"), "active");
    assert.equal(status(complete(next.state, "a").state, "a"), "completed");
  });

  it("lets only the user pause, cancel and resume, without advancing", () => {
    const b = ok(recordRequest(ok(recordRequest(empty, request("a"))).state, request("b")));
    for (const actor of [owner, peer, system]) {
      assert.deepStrictEqual(holdTask(b.state, { itemId: id("a"), actor, action: "pause" }), {
        ok: false,
        reason: "unauthorized",
      });
    }
    const paused = ok(holdTask(b.state, { itemId: id("a"), actor: user, action: "pause" }));
    assert.isNull(paused.next);
    assert.strictEqual(status(paused.state, "b"), "ready");
    assert.deepStrictEqual(
      taskCompleted(paused.state, {
        itemId: id("a"),
        actor: owner,
        evidence: "x",
        ...viaRun(prompt("a")),
      }),
      { ok: false, reason: "held" },
    );
    const resumed = ok(holdTask(paused.state, { itemId: id("a"), actor: user, action: "resume" }));
    assert.strictEqual(resumed.next?.id, `${id("a")}#2`);
    assert.strictEqual(status(resumed.state, "a"), "active");

    // A dependency that resolves while paused stays held until the user resumes.
    const blocked = ok(
      blockTask(resumed.state, {
        itemId: id("a"),
        actor: owner,
        dependency: { kind: "approval", requestId: "req-1" },
      }),
    );
    const heldBlock = ok(
      holdTask(blocked.state, { itemId: id("a"), actor: user, action: "pause" }),
    );
    const resolvedWhilePaused = ok(
      dependencyResolved(heldBlock.state, {
        actor: system,
        dependency: { kind: "approval", requestId: "req-1" },
      }),
    );
    assert.isNull(resolvedWhilePaused.next);
    assert.strictEqual(status(resolvedWhilePaused.state, "a"), "paused");
    const released = ok(
      holdTask(resolvedWhilePaused.state, { itemId: id("a"), actor: user, action: "resume" }),
    );
    assert.strictEqual(released.next?.id, `${id("a")}#3`);

    // Cancelling the current item parks the list; the user's resume restarts it.
    const cancelled = ok(
      holdTask(released.state, { itemId: id("a"), actor: user, action: "cancel" }),
    );
    assert.isNull(cancelled.next);
    assert.strictEqual(status(cancelled.state, "b"), "ready");
    const restart = ok(
      holdTask(cancelled.state, { itemId: id("b"), actor: user, action: "resume" }),
    );
    assert.strictEqual(restart.next?.id, `${id("b")}#1`);
  });

  it("linearizes a hold against the dispatch claim", () => {
    const a = ok(recordRequest(empty, { ...request("a"), source: source("a") }));
    const reservation = a.next!.id;
    // A cancel committed before the claim refuses it: the send never starts.
    const cancelled = ok(holdTask(a.state, { itemId: id("a"), actor: user, action: "cancel" }));
    assert.deepStrictEqual(claimDispatch(cancelled.state, reservation), {
      ok: false,
      reason: "held",
    });
    const paused = ok(holdTask(a.state, { itemId: id("a"), actor: user, action: "pause" }));
    assert.isFalse(claimDispatch(paused.state, reservation).ok);
    // A claim committed first survives a later cancel and is acknowledged once sent.
    const claimed = ok(claimDispatch(a.state, reservation));
    assert.strictEqual(claimed.next?.status, "claimed");
    assert.isTrue(ok(claimDispatch(claimed.state, reservation)).duplicate);
    const late = ok(holdTask(claimed.state, { itemId: id("a"), actor: user, action: "cancel" }));
    assert.strictEqual(late.state.dispatches[0]?.status, "claimed");
    assert.strictEqual(
      ok(dispatchSent(late.state, reservation)).state.dispatches[0]?.status,
      "sent",
    );
    // A failed claimed send returns to pending while its revision runs, else it is cancelled.
    assert.strictEqual(
      ok(releaseClaim(claimed.state, reservation)).state.dispatches[0]?.status,
      "pending",
    );
    assert.strictEqual(
      ok(releaseClaim(late.state, reservation)).state.dispatches[0]?.status,
      "cancelled",
    );
    // A failed admitting send withdraws its claim too.
    assert.strictEqual(
      ok(withdrawRequest(claimed.state, id("a"))).state.dispatches[0]?.status,
      "withdrawn",
    );
  });

  it("withdraws an admission whose send failed", () => {
    const a = ok(recordRequest(empty, { ...request("a"), source: source("a") }));
    const withdrawn = ok(withdrawRequest(a.state, id("a")));
    assert.strictEqual(status(withdrawn.state, "a"), "cancelled");
    assert.strictEqual(withdrawn.state.dispatches[0]?.status, "withdrawn");
  });

  it("projects open work into a checkpoint and nothing when idle", () => {
    assert.strictEqual(ownerWorkCheckpoint(empty), "");
    const b = ok(recordRequest(ok(recordRequest(empty, request("a"))).state, request("b")));
    const text = ownerWorkCheckpoint(b.state);
    assert.include(text, "#1 [active, current]");
    assert.include(text, "#2 [ready]");
    assert.include(text, "next: Do a");
  });
});

describe("held attachment retention", () => {
  const pending = "pending-00000000-0000-4000-8000-000000000005";
  const withUpload = (sourceId: string) => ({
    ...source(sourceId),
    envelope: JSON.stringify({ attachments: [{ id: pending }, { id: "thread-x-claimed" }] }),
  });

  it("holds a queued item's uploads until its source is delivered", () => {
    const a = ok(recordRequest(empty, { ...request("a"), source: source("a") }));
    const b = ok(recordRequest(delivered(a.state), { ...request("b"), source: withUpload("b") }));
    assert.deepStrictEqual(heldPendingAttachmentIds(b.state), [pending]);
    const done = ok(
      taskCompleted(b.state, { itemId: id("a"), actor: owner, evidence: "x", ...viaRun("a") }),
    );
    // Reserved but not yet sent: still held.
    assert.deepStrictEqual(heldPendingAttachmentIds(done.state), [pending]);
    assert.deepStrictEqual(
      heldPendingAttachmentIds(ok(dispatchSent(done.state, done.next!.id)).state),
      [],
    );
  });

  it("releases a held item's uploads on cancel or withdrawal", () => {
    const a = ok(recordRequest(empty, { ...request("a"), source: source("a") }));
    const b = ok(recordRequest(delivered(a.state), { ...request("b"), source: withUpload("b") }));
    const cancelled = ok(holdTask(b.state, { itemId: id("b"), actor: user, action: "cancel" }));
    assert.deepStrictEqual(heldPendingAttachmentIds(cancelled.state), []);
    assert.deepStrictEqual(
      heldPendingAttachmentIds(ok(withdrawRequest(b.state, id("b"))).state),
      [],
    );
  });
});

describe("claimed source retention across restart", () => {
  it("keeps a claimed upload through cancel and an aged restart sweep until sent", () => {
    const pending = "pending-00000000-0000-4000-8000-000000000006";
    const attachmentsDir = NodeFS.mkdtempSync(
      NodePath.join(NodeOS.tmpdir(), "t3code-owner-claim-held-"),
    );
    try {
      const uploadedAt = 1_800_000_000_000;
      const uploadPath = NodePath.join(attachmentsDir, `${pending}.png`);
      NodeFS.writeFileSync(uploadPath, Buffer.from("pixels"));
      NodeFS.utimesSync(uploadPath, uploadedAt / 1000, uploadedAt / 1000);
      const persist = (state: OwnerWorkState) =>
        writeHeldPendingAttachments({
          attachmentsDir,
          key: `owner-work:${OWNER}`,
          attachmentIds: heldPendingAttachmentIds(state),
        });

      const a = ok(recordRequest(empty, { ...request("a"), source: source("a") }));
      const b = ok(
        recordRequest(delivered(a.state), {
          ...request("b"),
          source: { ...source("b"), envelope: JSON.stringify({ attachments: [{ id: pending }] }) },
        }),
      );
      const done = ok(
        taskCompleted(b.state, { itemId: id("a"), actor: owner, evidence: "x", ...viaRun("a") }),
      );
      const claimed = ok(claimDispatch(done.state, done.next!.id));
      const cancelled = ok(
        holdTask(claimed.state, { itemId: id("b"), actor: user, action: "cancel" }),
      );
      assert.strictEqual(status(cancelled.state, "b"), "cancelled");
      assert.deepStrictEqual(heldPendingAttachmentIds(cancelled.state), [pending]);
      persist(cancelled.state);

      // Restart more than a day later: the startup sweep runs before the loop recovers the claim.
      const later = uploadedAt + 25 * 60 * 60 * 1000;
      assert.deepStrictEqual(sweepStalePendingAttachments({ attachmentsDir, nowMs: later }), {
        deleted: 0,
      });
      assert.isTrue(NodeFS.existsSync(uploadPath));

      // Recovery sends the claim; the durable sent transition releases the upload.
      const sent = ok(dispatchSent(cancelled.state, done.next!.id));
      assert.deepStrictEqual(heldPendingAttachmentIds(sent.state), []);
      // A failed claim that a hold superseded is released too.
      assert.deepStrictEqual(
        heldPendingAttachmentIds(ok(releaseClaim(cancelled.state, done.next!.id)).state),
        [],
      );
      persist(sent.state);
      assert.deepStrictEqual(sweepStalePendingAttachments({ attachmentsDir, nowMs: later }), {
        deleted: 1,
      });
    } finally {
      NodeFS.rmSync(attachmentsDir, { recursive: true, force: true });
    }
  });
});

describe("OwnerWorkStore", () => {
  const withDatabase = <A, E>(
    dbPath: string,
    effect: Effect.Effect<A, E, OwnerWorkStore.OwnerWorkStore>,
  ) =>
    effect.pipe(
      Effect.provide(
        OwnerWorkStore.layer.pipe(
          Layer.provide(SqlitePersistence.layerFromPath(dbPath)),
          Layer.provide(NodeServices.layer),
        ),
      ),
    );

  it.effect(
    "records only meaningful owner notices and exposes the latest per item atomically",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const store = yield* OwnerWorkStore.OwnerWorkStore;
        const project = (thread: string, payload: object) => sql`
        INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
           created_at, updated_at, payload_json)
        VALUES (${thread}, 'p', 'task', 'replay', 'default', 'default', 'now', 'now', ${JSON.stringify(payload)})
      `;
        const admit = (thread: string) =>
          store.apply(thread, (s) => recordRequest(s, { ...request("a"), ownerThreadId: thread }));
        const block = (thread: string) =>
          store.apply(thread, (s) =>
            blockTask(s, {
              actor: owner,
              itemId: workItemId(thread, "a"),
              dependency: { kind: "approval", requestId: "private-id" },
            }),
          );
        for (const [thread, payload] of [
          ["child", { lineage: { relationshipToParent: "subagent" } }],
          ["remote", { delegatedFrom: {} }],
          ["thread:delegated-task:example", {}],
        ] as const) {
          yield* project(thread, payload);
          ok(yield* admit(thread));
          ok(yield* block(thread));
        }
        yield* project(OWNER, {});
        const admitted = ok(yield* admit(OWNER));
        ok(yield* store.apply(OWNER, (s) => dispatchSent(s, admitted.next!.id)));
        const advance = (event: DeliveryEvent) =>
          store.apply(OWNER, (s) => {
            const item = s.items[0]!;
            const result = reduceDeliveryLoop(item.loop ?? null, event, "now");
            if (!result.ok) throw Error(result.reason);
            return applyLoopTransition(s, item, result.loop);
          });
        const latest = sql`SELECT text FROM latest_owner_work_notices WHERE channel = 'telegram' ORDER BY id`;
        const sha = "abc123456789";
        yield* advance({ type: "start", deliveryMode: "direct" });
        yield* advance({ type: "code_ready", sha });
        assert.deepEqual(yield* sql`SELECT * FROM owner_work_notices`, []);
        yield* sql`CREATE TRIGGER fail_notice BEFORE INSERT ON owner_work_notices
                 BEGIN SELECT RAISE(ABORT, 'rollback'); END`;
        yield* Effect.flip(advance({ type: "published", sha }));
        assert.equal((yield* store.load(OWNER)).items[0]?.loop?.stage, "publishing");
        yield* sql`DROP TRIGGER fail_notice`;
        yield* advance({ type: "published", sha });
        assert.deepEqual(yield* latest, [{ text: "Task a: pushed abc1234, CI running" }]);
        yield* advance({ type: "ci", sha, status: "failed" });
        assert.deepEqual(yield* latest, [{ text: "Task a: CI failed, fixing" }]);
        for (const head of ["def4567", sha]) {
          yield* advance({ type: "code_ready", sha: head });
          yield* advance({ type: "published", sha: head });
          yield* advance({ type: "ci", sha: head, status: head === sha ? "passed" : "failed" });
        }
        assert.deepEqual(yield* latest, [{ text: "Task a: CI green, done" }]);
        assert.lengthOf(yield* sql`SELECT * FROM owner_work_notices`, 5);
        ok(
          yield* store.apply(OWNER, (s) =>
            taskCompleted(s, {
              actor: owner,
              itemId: id("a"),
              evidence: "verified build",
              ...viaRun(prompt("a")),
            }),
          ),
        );
        yield* project(peer.threadId, {});
        ok(yield* admit(peer.threadId));
        ok(yield* block(peer.threadId));
        assert.deepEqual(yield* latest, [
          { text: "Task a: completed" },
          { text: "Task a: blocked, need approval from you" },
        ]);
        yield* store.resolveDependency({ kind: "approval", requestId: "private-id" }, system);
        assert.deepEqual(yield* latest, [{ text: "Task a: completed" }]);
      }).pipe(
        Effect.provide(
          OwnerWorkStore.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory)),
        ),
      ),
  );

  it.effect("recovers one clear notice per sending chat until acknowledged", () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "queue-clear-"));
      const db = NodePath.join(dir, "state.sqlite");
      try {
        yield* withDatabase(
          db,
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const first = ok(yield* store.apply(OWNER, (s) => recordRequest(s, request("active"))));
            yield* store.apply(OWNER, (s) => dispatchSent(s, first.next!.id));
            const senders = [...Array<string>(7).fill(peer.threadId), "other", OWNER, "user"];
            for (const [index, sender] of senders.entries()) {
              const key = String(index);
              ok(
                yield* store.apply(OWNER, (s) =>
                  recordRequest(s, {
                    ...request(key),
                    source: {
                      ...source(key),
                      sender: sender === "user" ? sender : { threadId: sender },
                    },
                  }),
                ),
              );
            }
            const entries = ownerQueueEntries(yield* store.load(OWNER));
            assert.lengthOf(
              entries.filter((entry) => entry.fromOtherChat),
              8,
            );
            ok(
              yield* store.apply(OWNER, (s) =>
                controlOwnerQueue(s, { type: "clear", ids: senders.map((_, i) => id(String(i))) }),
              ),
            );
          }),
        );
        yield* withDatabase(
          db,
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const notices = yield* store.pendingClears();
            assert.deepEqual(
              notices.map((n) => n.threadId),
              [peer.threadId, "other"],
            );
            assert.include(notices[0]!.text, "Task 0");
            assert.include(notices[0]!.text, "2 more");
            assert.notInclude(notices[0]!.text, "Task 5");
            assert.include(notices[1]!.text, "Task 7");
            for (const n of notices) yield* store.markWoken(n.id, n.threadId);
            assert.deepEqual(yield* store.pendingClears(), []);
          }),
        );
      } finally {
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }
    }),
  );

  it.effect("commits the delivery loop with its item and recovers it after restart", () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "delivery-loop-"));
      const dbPath = NodePath.join(dir, "state.sqlite");
      try {
        const expected = yield* Effect.gen(function* () {
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          const service = yield* OwnerWorkLoop.OwnerWorkLoop;
          const sql = yield* SqlClient.SqlClient;
          const input = { callerThreadId: ThreadId.make(OWNER), itemId: id("a") };
          const other = { ...input, callerThreadId: ThreadId.make(peer.threadId) };
          const event = { type: "code_ready", sha: "abc" } as const;
          const admitted = ok(yield* store.apply(OWNER, (s) => recordRequest(s, request("a"))));
          yield* store.apply(OWNER, (s) => dispatchSent(s, admitted.next!.id));
          assert.deepEqual(yield* service.startLoop(other), { ok: false, reason: "unknown_item" });
          const changes = yield* store.changes.pipe(
            Stream.take(5),
            Stream.runCollect,
            Effect.forkChild({ startImmediately: true }),
          );
          const started = yield* service.startLoop({ ...input, maxRounds: 0 });
          if (!started.ok) throw new Error(started.reason);
          assert.equal(started.loop.stage, "coding");
          assert.deepEqual(yield* service.reportLoop({ ...other, event }), {
            ok: false,
            reason: "unknown_item",
          });
          const ready = yield* service.reportLoop({ ...input, event });
          if (!ready.ok) throw new Error(ready.reason);
          const current = yield* service.list(input.callerThreadId);
          assert.equal(current.items[0]?.nextStep, ready.requiredStep);
          const published = { type: "published", sha: "abc" } as const;
          const failed = { type: "ci", sha: "abc", status: "failed" } as const;
          assert.isTrue((yield* service.reportLoop({ ...input, event: published })).ok);
          const result = yield* service.reportLoop({ ...input, event: failed });
          if (!result.ok) throw new Error(result.reason);
          assert.equal(result.loop.stage, "escalated");
          assert.deepEqual(
            yield* service.reportLoop({
              ...input,
              // @ts-expect-error -- an untyped caller must not be able to release an escalation.
              event: { type: "resume" },
            }),
            { ok: false, reason: "unauthorized" },
          );
          assert.deepEqual(yield* service.reportLoop({ ...input, event: failed }), {
            ...result,
            duplicate: true,
          });
          const stalled = yield* store.load(OWNER);
          assert.equal(stalled.items[0]?.status, "stalled");
          assert.lengthOf(
            stalled.dispatches.filter((d) => d.kind === "escalate"),
            1,
          );
          assert.deepEqual(
            holdTask(stalled, { actor: owner, action: "resume", itemId: input.itemId }),
            { ok: false, reason: "unauthorized" },
          );
          yield* sql`CREATE TRIGGER abort_loop BEFORE UPDATE ON owner_work_loops
            BEGIN SELECT RAISE(ABORT, 'rollback'); END`;
          yield* Effect.flip(
            store.apply(OWNER, (s) =>
              holdTask(s, { actor: user, action: "cancel", itemId: input.itemId }),
            ),
          );
          ok(
            yield* store.apply(peer.threadId, (s) =>
              recordRequest(s, { ...request("b"), ownerThreadId: peer.threadId }),
            ),
          );
          assert.deepEqual(yield* Fiber.join(changes), [OWNER, OWNER, OWNER, OWNER, peer.threadId]);
          const closed = { ...other, itemId: workItemId(peer.threadId, "b") };
          yield* sql`DROP TRIGGER abort_loop`;
          const rejected = { ok: false, reason: "loop_unreadable" } as const;
          const future = JSON.stringify({ ...result.loop, heldStage: "future_stage" });
          for (const json of [future, "malformed"]) {
            yield* sql`INSERT OR REPLACE INTO owner_work_loops (item_id, loop_json)
              VALUES (${closed.itemId}, ${json})`;
            assert.deepEqual(yield* service.startLoop(closed), rejected);
            assert.deepEqual(yield* service.reportLoop({ ...closed, event }), rejected);
            const rows = yield* store.listRoadmap();
            assert.include(
              rows.find((row) => row.id === closed.itemId),
              {
                loop: null,
                loopUnreadable: true,
              },
            );
            ok(
              yield* store.apply(peer.threadId, (state) => ({
                ok: true,
                duplicate: false,
                next: null,
                state: {
                  ...state,
                  items: state.items.map((item) => ({ ...item, loop: ready.loop })),
                },
              })),
            );
            const [stored] = yield* sql<{ loop_json: string }>`
              SELECT loop_json FROM owner_work_loops WHERE item_id = ${closed.itemId}
            `;
            assert.equal(stored?.loop_json, json);
          }
          yield* sql`DELETE FROM owner_work_loops WHERE item_id = ${closed.itemId}`;
          ok(
            yield* store.apply(peer.threadId, (s) =>
              holdTask(s, { actor: user, action: "cancel", itemId: closed.itemId }),
            ),
          );
          assert.deepEqual(yield* service.startLoop(closed), { ok: false, reason: "not_active" });
          assert.deepEqual(yield* service.reportLoop({ ...closed, event }), {
            ok: false,
            reason: "not_active",
          });
          yield* sql`INSERT INTO owner_work_loops (item_id, loop_json)
            VALUES (${closed.itemId}, 'malformed')`;
          return result.loop;
        }).pipe(
          Effect.provide(
            OwnerWorkLoop.layerService.pipe(
              Layer.provideMerge(OwnerWorkStore.layer),
              Layer.provide(
                ServerSettingsService.layerTest({
                  projectSettingsOverrides: {
                    [liveThreadShell(ThreadId.make(OWNER)).projectId]: { deliveryMode: "direct" },
                  },
                }),
              ),
              Layer.provide(
                Layer.mock(ThreadManagementService.ThreadManagementService)({
                  getThreadShell: (id) => {
                    const shell = liveThreadShell(id);
                    return Effect.succeed({ ...shell, archivedAt: shell.createdAt });
                  },
                }),
              ),
              Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
              Layer.provide(NodeServices.layer),
            ),
          ),
          Effect.scoped,
        );
        yield* withDatabase(
          dbPath,
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const state = yield* store.load(OWNER);
            const [item] = state.items;
            assert.equal(item?.status, "stalled");
            assert.deepEqual(item?.loop, {
              ...expected,
              ownerProgress: { revision: 1, idleRuns: 0 },
            });
            assert.equal(item?.nextStep, requiredStep(expected));
            const rows = yield* store.listRoadmap();
            const row = rows.find((entry) => entry.id === id("a"));
            assert.isNull(rows.find((entry) => entry.id !== id("a"))?.loop);
            assert.isTrue((yield* store.load(peer.threadId)).items[0]?.loopUnreadable);
            ok(
              yield* store.apply(peer.threadId, (s) =>
                recordRequest(s, { ...request("c"), ownerThreadId: peer.threadId }),
              ),
            );
            const { heldStage, ...view } = expected;
            assert.equal(heldStage, "coding");
            assert.deepEqual(row?.loop, { ...view, reviewedSha: null, verdict: null, findings: 0 });
            const entry = ownerQueueEntries(state)[0]!;
            const resumed = ok(
              yield* store.apply(OWNER, (s) =>
                controlOwnerQueue(s, {
                  type: "resume",
                  id: entry.id,
                  revision: entry.revision,
                  status: "stalled",
                  waitsOn: entry.waitsOn,
                }),
              ),
            );
            assert.equal(resumed.next?.kind, "prompt");
            const [active] = (yield* store.load(OWNER)).items;
            assert.equal(active?.status, "active");
            assert.include(active?.loop, { stage: "coding", heldStage: null, fixRounds: 0 });
            assert.equal(active?.nextStep, requiredStep(active!.loop!));
            const pending = (yield* store.pendingDispatches()).filter((d) => d.itemId === entry.id);
            assert.deepEqual(pending, [resumed.next]);
          }),
        );
      } finally {
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }
    }),
  );

  it.effect("settles a read-only claim after a restart and advances in order once", () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "owner-work-"));
      const dbPath = NodePath.join(dir, "state.sqlite");
      const claim = "audit shows 0 open findings";
      try {
        yield* withDatabase(
          dbPath,
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const a = ok(yield* store.apply(OWNER, (s) => recordRequest(s, request("a"))));
            yield* store.apply(OWNER, (s) => dispatchSent(s, a.next!.id));
            yield* store.apply(OWNER, (s) => recordRequest(s, request("b")));
            yield* store.apply(OWNER, (s) => recordRequest(s, request("c")));
            yield* store.apply(OWNER, (s) =>
              taskCompleted(s, {
                itemId: id("a"),
                actor: owner,
                evidence: claim,
                ...viaRun(prompt("a"), false),
                readOnly: true,
              }),
            );
          }),
        );
        // "Crash": the claiming run finalizes while the server is down.
        yield* withDatabase(
          dbPath,
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const claims = yield* store.pendingClaims();
            assert.deepStrictEqual(claims, [{ ownerThreadId: OWNER, runId: "run:owner" }]);
            const settle = () =>
              store.apply(OWNER, (s) =>
                responseSettled(s, { actor: system, runId: "run:owner", finalAnswer: claim }),
              );
            const done = ok(yield* settle());
            assert.strictEqual(done.next?.itemId, id("b"));
            assert.strictEqual(status(done.state, "c"), "ready");
            assert.isTrue(ok(yield* settle()).duplicate);
            assert.deepStrictEqual(yield* store.pendingClaims(), []);
          }),
        );
      } finally {
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }
    }),
  );

  it.effect("recovers a completion and its next reservation after a restart before dispatch", () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "owner-work-"));
      const dbPath = NodePath.join(dir, "state.sqlite");
      try {
        const reserved = yield* withDatabase(
          dbPath,
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const a = yield* store.apply(OWNER, (s) =>
              recordRequest(s, { ...request("a"), source: source("a") }),
            );
            return ok(a).next!;
          }),
        );
        // "Crash" here: the process stops before the reservation is delivered.
        yield* withDatabase(
          dbPath,
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const pending = yield* store.pendingDispatches();
            assert.deepStrictEqual(
              pending.map((d) => d.id),
              [reserved.id],
            );
            assert.strictEqual(pending[0]?.kind, "source");
            const loaded = yield* store.load(OWNER);
            assert.deepStrictEqual(loaded.items[0]?.source, source("a"));
            // A replayed admission reuses the same item and reservation.
            const replay = yield* store.apply(OWNER, (s) =>
              recordRequest(s, { ...request("a"), source: source("a") }),
            );
            assert.isTrue(ok(replay).duplicate);
            yield* store.apply(OWNER, (s) => dispatchSent(s, reserved.id));
            assert.strictEqual((yield* store.pendingDispatches()).length, 0);
            yield* store.apply(OWNER, (s) => recordRequest(s, request("b", peer)));
            const done = yield* store.apply(OWNER, (s) =>
              taskCompleted(s, {
                itemId: id("a"),
                actor: owner,
                evidence: "fixture green",
                ...viaRun("a"),
              }),
            );
            // The completion commits B's reservation durably; a crash here leaves it pending
            // for startup recovery instead of losing it.
            assert.strictEqual(ok(done).next?.status, "pending");
            assert.deepStrictEqual(
              (yield* store.pendingDispatches()).map((d) => d.id),
              [`${id("b")}#1`],
            );

            // Block B on a delegate task; the loop parks with zero pending reservations.
            yield* store.apply(OWNER, (s) =>
              blockTask(s, {
                itemId: id("b"),
                actor: owner,
                dependency: { kind: "task", taskId: "task-1" },
              }),
            );
            assert.strictEqual((yield* store.pendingDispatches()).length, 0);
            const unrelated = yield* store.resolveDependency(
              { kind: "task", taskId: "task-9" },
              system,
            );
            assert.strictEqual(unrelated.length, 0);
            const woke = yield* store.resolveDependency({ kind: "task", taskId: "task-1" }, system);
            assert.strictEqual(woke.length, 1);
            assert.isNull(ok(woke[0]!).next);
            const state = yield* store.load(OWNER);
            assert.strictEqual(status(state, "b"), "active");
            assert.strictEqual(status(state, "a"), "completed");
          }),
        );
      } finally {
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }
    }),
  );
  it.effect("wakes a pull request wait only on its exact head, once", () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "owner-work-pr-"));
      try {
        yield* withDatabase(
          NodePath.join(dir, "state.sqlite"),
          Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const a = yield* store.apply(OWNER, (s) => recordRequest(s, request("a")));
            yield* store.apply(OWNER, (s) => dispatchSent(s, ok(a).next!.id));
            const url = "https://github.com/acme/repo/pull/7";
            yield* store.apply(OWNER, (s) =>
              blockTask(s, {
                itemId: id("a"),
                actor: owner,
                dependency: { kind: "pull_request", url, headSha: "head-new" },
              }),
            );
            const pr = (headSha: string) => ({ kind: "pull_request" as const, url, headSha });
            // A stale head and another pull request never wake it.
            assert.lengthOf(yield* store.resolveDependency(pr("head-old"), system), 0);
            assert.lengthOf(
              yield* store.resolveDependency({ ...pr("head-new"), url: `${url}0` }, system),
              0,
            );
            // A user stop parks it: the exact head then leaves it held.
            yield* store.apply(OWNER, (s) =>
              holdTask(s, { itemId: id("a"), actor: user, action: "pause" }),
            );
            const parked = yield* store.resolveDependency(pr("head-new"), system);
            assert.isNull(ok(parked[0]!).next);
            assert.strictEqual(status(yield* store.load(OWNER), "a"), "paused");
            const resumed = yield* store.apply(OWNER, (s) =>
              holdTask(s, { itemId: id("a"), actor: user, action: "resume" }),
            );
            assert.strictEqual(ok(resumed).next?.id, `${id("a")}#2`);
            // A duplicate observation of the same head reserves nothing more.
            assert.lengthOf(yield* store.resolveDependency(pr("head-new"), system), 0);
            assert.deepStrictEqual(
              (yield* store.pendingDispatches()).map((d) => d.id),
              [`${id("a")}#2`],
            );
          }),
        );
      } finally {
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }
    }),
  );

  it("expires only after 72 hours and allows explicit resume", () => {
    const a = ok(recordRequest({ items: [], dispatches: [] }, request("a"))).state;
    const state = {
      ...a,
      items: a.items.map((item) => ({
        ...item,
        status: "blocked" as const,
        blockedSince: "1970-01-01T00:00:00.000Z",
        dependency: { kind: "task" as const, taskId: "missing" },
      })),
    };
    const limit = 72 * 3600_000;
    assert.equal(status(ok(expireBlocked(state, limit)).state, "a"), "blocked");
    const stalled = ok(expireBlocked(state, limit + 1)).state;
    assert.equal(status(stalled, "a"), "stalled");
    assert.equal(
      status(ok(holdTask(stalled, { itemId: id("a"), actor: user, action: "resume" })).state, "a"),
      "active",
    );
  });

  it.effect.each(["checks", "merge", "closed", "unwatched"] as const)(
    "resumes durable dependent work only after its watched PR event: %s",
    (event) =>
      Effect.gen(function* () {
        const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "owner-work-pr-loop-"));
        const url = "https://github.com/acme/repo/pull/7";
        let detail = { state: "open", headSha: "head-new", checks: [{ status: "pending" }] };
        let reads = 0;
        let lookups = 0;
        const link = {
          url,
          host: "github.com",
          repository: "acme/repo",
          number: 7,
          watch: { headSha: "head-new" },
        };
        const projections = ProjectionStore.ProjectionStoreV2.of({
          findThread: () =>
            Effect.succeed({
              projectId: "project-1",
              pullRequests: event === "unwatched" && lookups++ > 0 ? [] : [link],
            } as never),
        } as never);
        const pullRequests = PullRequestService.PullRequestService.of({
          detail: (input: { readonly allowStale?: boolean }) => {
            reads += 1;
            assert.isFalse(input.allowStale ?? true);
            return Effect.succeed(detail as never);
          },
        } as never);
        // Only the merge fixture has a reachable owner. Capture its delayed handoff.
        const launched: string[] = [];
        const threads = ThreadManagementService.ThreadManagementService.of({
          getThreadShell: (threadId: string) =>
            Effect.succeed(
              event === "merge" && threadId === OWNER
                ? { projectId: "project-1", archivedAt: null, deletedAt: null }
                : null,
            ),
          sendToThread: (input: { threadId: string; projectId: string; text: string }) =>
            Effect.sync(() => {
              assert.equal(input.threadId, OWNER);
              assert.equal(input.projectId, "project-1");
              assert.include(input.text, "Delegate coding PR2");
              launched.push("pr2");
            }),
        } as never);
        try {
          yield* Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
            const a = yield* store.apply(OWNER, (s) => recordRequest(s, request("a")));
            yield* store.apply(OWNER, (s) => dispatchSent(s, ok(a).next!.id));
            const caller = ThreadId.make(OWNER);
            if (event === "closed" || event === "unwatched") {
              if (event === "unwatched")
                detail = { state: "merged", headSha: "different", checks: [] };
              ok(
                yield* loop.block({
                  callerThreadId: caller,
                  itemId: id("a"),
                  dependency: {
                    kind: event === "closed" ? "pull_request_merge" : "pull_request",
                    url,
                  },
                }),
              );
              if (event === "closed")
                yield* loop.pullRequestSettled({ url, headSha: "different", closed: true });
              const result = yield* store.load(OWNER);
              assert.equal(status(result, "a"), "active");
              if (event === "closed") assert.include(result.items[0]!.nextStep, "closed unmerged");
              return;
            }
            if (event === "merge") {
              assert.equal(caller, OWNER);
              assert.isTrue(
                NodePath.resolve(dir).startsWith(NodePath.resolve(NodeOS.tmpdir()) + NodePath.sep),
              );
              launched.push("pr1");
              const task = {
                key: "pr2",
                title: "PR2",
                nextStep: "Delegate coding PR2 after PR1 merges",
              };
              ok(
                yield* loop.block({
                  callerThreadId: caller,
                  task,
                  dependency: { kind: "pull_request_merge", url },
                }),
              );
              const pending = Effect.map(store.pendingDispatches(), (rows) =>
                rows.map((row) => row.id),
              );
              yield* loop.pullRequestSettled({ url, headSha: "head-new" });
              yield* loop.pullRequestSettled({ url: url + "0", headSha: "head-new", merged: true });
              assert.deepStrictEqual(yield* pending, []);
              assert.equal(status(yield* store.load(OWNER), "a"), "blocked");
              assert.deepStrictEqual(launched, ["pr1"]);
              const merge = loop.pullRequestSettled({ url, headSha: "head-new", merged: true });
              yield* merge;
              assert.deepStrictEqual(launched, ["pr1", "pr2"]);
              yield* merge;
              assert.deepStrictEqual(launched, ["pr1", "pr2"]);
              assert.deepStrictEqual(yield* pending, []);
              return;
            }
            // An unwatched URL is refused; the model cannot name a head.
            const refused = yield* Effect.flip(
              loop.block({
                callerThreadId: caller,
                itemId: id("a"),
                dependency: { kind: "pull_request", url: `${url}0` },
              }),
            );
            assert.include(refused.message, "not watching");
            // Pending checks prove nothing: it parks on the watch's exact head.
            ok(
              yield* loop.block({
                callerThreadId: caller,
                itemId: id("a"),
                dependency: { kind: "pull_request", url },
              }),
            );
            const parked = yield* store.load(OWNER);
            assert.deepStrictEqual(parked.items[0]?.dependency, {
              kind: "pull_request",
              url,
              headSha: "head-new",
            });
            assert.strictEqual(status(parked, "a"), "blocked");
            assert.strictEqual(reads, 1);
            // Already terminal at registration: the fresh read wakes it once, without a change notice.
            const resumed = ok(
              yield* store.apply(OWNER, (s) =>
                holdTask(s, { itemId: id("a"), actor: user, action: "resume" }),
              ),
            );
            assert.strictEqual(resumed.next?.revision, 2);
            detail = { state: "open", headSha: "head-new", checks: [{ status: "completed" }] };
            ok(
              yield* loop.block({
                callerThreadId: caller,
                itemId: id("a"),
                dependency: { kind: "pull_request", url },
              }),
            );
            const woke = yield* store.load(OWNER);
            assert.strictEqual(status(woke, "a"), "active");
            const pending = (yield* store.pendingDispatches()).map((d) => d.id);
            assert.lengthOf(pending, 1);
            // A repeated terminal observation reserves nothing more.
            yield* loop.pullRequestSettled({ url, headSha: "head-new" });
            assert.deepStrictEqual(
              (yield* store.pendingDispatches()).map((d) => d.id),
              pending,
            );
          }).pipe(
            Effect.provide(
              OwnerWorkLoop.layerService.pipe(
                Layer.provide(ServerSettingsService.layerTest()),
                Layer.provideMerge(
                  OwnerWorkStore.layer.pipe(
                    Layer.provide(
                      SqlitePersistence.layerFromPath(NodePath.join(dir, "state.sqlite")),
                    ),
                    Layer.provide(NodeServices.layer),
                  ),
                ),
                Layer.provide(Layer.succeed(ProjectionStore.ProjectionStoreV2, projections)),
                Layer.provide(Layer.succeed(PullRequestService.PullRequestService, pullRequests)),
                Layer.provide(
                  Layer.succeed(ThreadManagementService.ThreadManagementService, threads),
                ),
              ),
            ),
          );
        } finally {
          NodeFS.rmSync(dir, { recursive: true, force: true });
        }
      }),
  );
});
