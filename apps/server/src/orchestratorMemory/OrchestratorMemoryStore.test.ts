import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { MessageId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as Memory from "./OrchestratorMemoryStore.ts";

const ownerThreadId = ThreadId.make("owner");
const request = {
  ownerThreadId,
  sourceMessageId: MessageId.make("m1"),
  subject: "Change Atlantis",
};
const target = { ownerThreadId, seq: 1, actor: "agent" } as const;
const testLayer = Memory.layer.pipe(Layer.provideMerge(Sqlite.layerMemory));

it.effect("orchestrator memory snapshots retain open entries and only the newest 20 closures", () =>
  Effect.gen(function* () {
    const store = yield* Memory.OrchestratorMemoryStore;
    const first = yield* store.captureRequest(request);
    const active = yield* store.save({
      ownerThreadId,
      actor: "agent",
      subject: "Active",
      status: "in_progress",
    });
    const deferred = yield* store.save({
      ownerThreadId,
      actor: "agent",
      subject: "Later",
      status: "deferred",
    });
    const closed = yield* Effect.forEach(
      Array.from({ length: 21 }, (_, i) => i),
      (i) => store.save({ ownerThreadId, actor: "user", subject: String(i), status: "cancelled" }),
    );
    const hidden = yield* store.captureRequest({
      ...request,
      sourceMessageId: MessageId.make("m2"),
    });
    yield* store.resolve({ ...target, seq: hidden.seq, status: "dismissed" });
    const events = yield* store.subscribe(ownerThreadId).pipe(
      Stream.take(2),
      Stream.tap((event) =>
        event.type === "snapshot" ? store.resolve({ ...target, status: "dismissed" }) : Effect.void,
      ),
      Stream.runCollect,
    );
    assert.deepEqual(events[0], {
      type: "snapshot",
      entries: [first, active, deferred, ...closed.slice(1)],
    });
    assert.equal(events[1]?.type === "upsert" && events[1].entry.status, "dismissed");
  }).pipe(Effect.provide(testLayer)),
);

it.effect("a stale sweep or receipt cannot claim or consume a replacement deadline", () =>
  Effect.gen(function* () {
    const store = yield* Memory.OrchestratorMemoryStore;
    const first = yield* store.save({ ...target, subject: "Wake", dueAt: "1970-01-01T00:00:05Z" });
    assert.isUndefined(yield* store.claimWake(first));
    yield* TestClock.adjust("5 seconds");
    const revision = yield* store.claimWake(first);
    assert.equal(revision, first.updatedAt);
    const edited = yield* store.save({ ...target, subject: "Edited" });
    assert.equal(yield* store.claimWake(edited), revision);
    const next = yield* store.save({ ...target, dueAt: "1970-01-01T00:00:10Z" });
    yield* TestClock.adjust("5 seconds");
    assert.isUndefined(yield* store.claimWake(edited));
    assert.equal(yield* store.claimWake(next), next.updatedAt);
    yield* store.finishWake(first.id, first.updatedAt, "sent");
    assert.deepEqual(yield* store.openDue(next.dueAt!), [next]);
    yield* store.resolve({ ...target, actor: "user", status: "cancelled" });
    assert.isUndefined(yield* store.claimWake(next));
  }).pipe(Effect.provide(testLayer)),
);

it.effect("deduplicates capture across restarts and allocates seq per owner", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const dir = yield* fs.makeTempDirectoryScoped();
    const database = Memory.layer.pipe(Layer.provide(Sqlite.layerFromPath(`${dir}/memory.sqlite`)));
    const first = yield* Effect.gen(function* () {
      const store = yield* Memory.OrchestratorMemoryStore;
      yield* store.captureRequest(request);
      return yield* store.save({ ...request, actor: "agent", project: "Atlantis", kind: "intent" });
    }).pipe(Effect.provide(database));
    yield* Effect.gen(function* () {
      const store = yield* Memory.OrchestratorMemoryStore;
      assert.deepEqual(yield* store.captureRequest(request), first);
      assert.equal(
        (yield* store.captureRequest({ ...request, sourceMessageId: MessageId.make("m2") })).seq,
        2,
      );
      assert.equal(
        (yield* store.captureRequest({ ...request, ownerThreadId: ThreadId.make("other") })).seq,
        1,
      );
      assert.equal((yield* store.list(ownerThreadId)).length, 2);
    }).pipe(Effect.provide(database));
  }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("notifies only after the outer commit, never on rollback or replay", () =>
  Effect.gen(function* () {
    const store = yield* Memory.OrchestratorMemoryStore;
    const sql = yield* SqlClient.SqlClient;
    const subscription = yield* PubSub.subscribe(store.changes);
    const transaction = store.captureRequest(request).pipe(
      Effect.tap(() =>
        Effect.gen(function* () {
          assert.isTrue(yield* PubSub.isEmpty(store.changes));
        }),
      ),
    );
    yield* Effect.flip(
      sql.withTransaction(transaction.pipe(Effect.andThen(Effect.fail("rollback")))),
    );
    assert.deepEqual(yield* store.list(ownerThreadId), []);
    assert.isTrue(yield* PubSub.isEmpty(store.changes));
    yield* sql.withTransaction(transaction);
    assert.equal(yield* PubSub.take(subscription), ownerThreadId);
    yield* store.captureRequest(request);
    assert.isTrue(yield* PubSub.isEmpty(store.changes));
  }).pipe(Effect.provide(testLayer)),
);

it.effect("enforces resolution evidence, dismissal, actor and stale edit rules", () =>
  Effect.gen(function* () {
    const store = yield* Memory.OrchestratorMemoryStore;
    const first = yield* store.captureRequest(request);
    const reject = Effect.fnUntraced(function* (effect: ReturnType<typeof store.save>) {
      assert.equal((yield* Effect.flip(effect))._tag, "OrchestratorMemoryError");
    });
    yield* reject(store.resolve({ ...target, status: "done" }));
    yield* reject(
      store.resolve({ ...target, status: "done", evidence: { kind: "sha", ref: " " } }),
    );
    yield* reject(store.resolve({ ...target, status: "superseded" }));
    yield* reject(store.resolve({ ...target, status: "cancelled" }));
    yield* reject(
      store.save({
        ...target,
        status: "cancelled",
        evidence: { kind: "response", ref: "uncited" },
      }),
    );
    yield* reject(store.save({ ...target, subject: "x".repeat(161) }));
    yield* reject(store.save({ ...target, dueAt: "2026-12-22T13:00:00" }));
    yield* reject(store.save({ ...target, dueAt: "2026-02-30T13:00:00+08:00" }));
    yield* store.resolve({ ...target, status: "dismissed" });
    yield* reject(store.reopen(target));
    const reopen = store.reopen({ ...target, actor: "user" });
    yield* reopen;
    yield* reject(store.save({ ...target, expectedUpdatedAt: first.updatedAt, subject: "stale" }));
    yield* reject(store.save({ ...target, status: "dismissed" }));
    const done = yield* store.resolve({
      ...target,
      status: "done",
      evidence: { kind: "sha", ref: "abc1234" },
    });
    assert.isNotNull(done.resolvedAt);
    yield* reject(store.save({ ...target, subject: "changed" }));
    yield* reject(store.save({ ...target, status: "requested" }));
    assert.isNull((yield* reopen).evidence);
    yield* store.captureRequest({ ...request, sourceMessageId: MessageId.make("m2") });
    yield* store.resolve({ ...target, status: "superseded", links: { supersededBySeq: 2 } });
    assert.isUndefined((yield* reopen).links.supersededBySeq);
    yield* store.resolve({ ...target, status: "cancelled", actor: "user" });
    yield* reopen;
    const citedUserMessageId = MessageId.make("cancel");
    yield* store.resolve({
      ...target,
      status: "cancelled",
      citedUserMessageId,
      evidence: { kind: "response", ref: citedUserMessageId },
    });
  }).pipe(Effect.provide(testLayer)),
);

it.effect("steering leaves work open, offset deadlines re-arm and closing disarms", () =>
  Effect.gen(function* () {
    const store = yield* Memory.OrchestratorMemoryStore;
    yield* store.captureRequest(request);
    yield* store.save({ ...target, status: "in_progress", dueAt: "2026-12-22T13:00:00+08:00" });
    const due = "2026-12-22T05:00:00.000Z";
    const steered = yield* store.annotateSteer({
      ...target,
      steeredAt: "2026-12-21T00:00:00Z",
      steeredToSeq: 2,
      statusReason: "steered to #2",
    });
    assert.equal(steered.status, "in_progress");
    assert.deepEqual(yield* store.openDue(due), [steered]);
    assert.deepEqual(yield* store.list(ownerThreadId, { statuses: [] }), []);
    assert.deepEqual(
      yield* store.list(ownerThreadId, { query: "ATLANTIS", statuses: ["in_progress"] }),
      [steered],
    );
    yield* store.save({ ...target, dueAt: "2026-12-23T05:00:00Z", status: "deferred" });
    assert.deepEqual(yield* store.openDue(due), []);
    yield* store.resolve({
      ...target,
      status: "superseded",
      evidence: { kind: "task", ref: "replaced" },
    });
    assert.deepEqual(yield* store.openDue("2026-12-24T00:00:00Z"), []);
  }).pipe(Effect.provide(testLayer)),
);

it.effect(
  "parking preserves source and brief across drop, undo and approval, and wakes only by request",
  () =>
    Effect.gen(function* () {
      const store = yield* Memory.OrchestratorMemoryStore;
      const source = yield* store.captureRequest(request);
      const dueAt = "2099-01-01T00:00:00.000Z";
      yield* store.save({ ...target, dueAt });
      const park = { ...target, status: "parked" } as const;
      for (const note of [null, " ", "x".repeat(2001)]) {
        yield* Effect.flip(store.save({ ...park, note }));
      }
      const note = "CSV for offline use. Decide encryption.";
      const topic = yield* store.save({ ...park, note });
      assert.equal(topic.sourceMessageId, source.sourceMessageId);
      assert.deepEqual(yield* store.openDue(dueAt), []);
      const reminder = yield* store.save({ ...target, dueAt });
      assert.deepEqual(yield* store.openDue(dueAt), [reminder]);
      const dropped = yield* store.control({
        threadId: ownerThreadId,
        id: topic.id,
        expectedUpdatedAt: reminder.updatedAt,
        action: { type: "cancel" },
      });
      assert.deepEqual(yield* store.openDue(dueAt), []);
      const restored = yield* store.control({
        threadId: ownerThreadId,
        id: topic.id,
        expectedUpdatedAt: dropped.updatedAt,
        action: { type: "reopen" },
      });
      assert.equal(restored.status, "parked");
      assert.equal(restored.note, note);
      assert.equal((yield* store.save({ ...target, status: "in_progress" })).note, note);
    }).pipe(Effect.provide(testLayer)),
);
