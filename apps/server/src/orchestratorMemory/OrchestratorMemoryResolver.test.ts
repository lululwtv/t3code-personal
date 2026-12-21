import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as Work from "../orchestration-v2/OwnerWork.ts";
import * as OwnerWorkStore from "../orchestration-v2/OwnerWorkStore.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as Resolver from "./OrchestratorMemoryResolver.ts";
import * as Memory from "./OrchestratorMemoryStore.ts";

const ownerThreadId = ThreadId.make("owner");
const sourceMessageId = MessageId.make("request");
const itemId = Work.workItemId(ownerThreadId, sourceMessageId);
const user = { kind: "user" } as const;
const request = {
  ownerThreadId,
  sourceId: sourceMessageId,
  actor: user,
  title: "Deliver",
  nextStep: "Send",
  source: { messageId: sourceMessageId, commandId: "command", sender: "user", envelope: "{}" },
} as const;
const stores = Layer.mergeAll(
  Memory.layer,
  OwnerWorkStore.layer,
  EventSink.layer.pipe(
    Layer.provide(Layer.merge(EventStore.layer, ProjectionStore.layer)),
    Layer.provide(NodeCrypto.layerDigest),
  ),
).pipe(Layer.provideMerge(Sqlite.layerMemory));
const live = Resolver.layer.pipe(Layer.provideMerge(stores));

const setup = Effect.gen(function* () {
  const memory = yield* Memory.OrchestratorMemoryStore;
  const work = yield* OwnerWorkStore.OwnerWorkStore;
  const apply = Effect.fnUntraced(function* (
    transition: (state: Work.OwnerWorkState) => Work.WorkResult,
  ) {
    const result = yield* work.apply(ownerThreadId, transition);
    assert.isTrue(result.ok);
  });
  yield* apply((state) => Work.recordRequest(state, request));
  yield* apply((state) => Work.dispatchSent(state, itemId + "#1"));
  return { memory, apply };
});

for (const proof of ["receipt", "response"] as const) {
  it.effect(`resolves only an accepted ${proof} and leaves unrelated entries alone`, () =>
    Effect.gen(function* () {
      const { memory, apply } = yield* setup;
      const unrelated = yield* memory.captureRequest({
        ownerThreadId,
        subject: "Other",
        sourceMessageId: MessageId.make("other"),
      });
      yield* memory.save({
        ownerThreadId,
        subject: "Deliver",
        actor: "agent",
        ...(proof === "receipt" ? { links: { workItemId: itemId } } : { sourceMessageId }),
      });
      const changes = yield* PubSub.subscribe(memory.changes);
      const evidence = "  " + "delivered ".repeat(45);
      yield* apply((state) =>
        Work.taskCompleted(state, {
          actor: { kind: "owner" },
          itemId,
          evidence,
          readOnly: true,
          receipt: proof === "receipt",
          run: { runId: "run", userMessageId: sourceMessageId },
        }),
      );
      if (proof === "response") {
        assert.equal((yield* memory.list(ownerThreadId))[1]?.status, "requested");
        yield* apply((state) =>
          Work.responseSettled(state, {
            actor: { kind: "system" },
            runId: "run",
            finalAnswer: evidence,
          }),
        );
      }
      yield* PubSub.take(changes);
      const [other, done] = yield* memory.list(ownerThreadId);
      assert.deepEqual(other, unrelated);
      assert.equal(done?.status, "done");
      assert.deepEqual(done?.evidence, {
        kind: proof === "receipt" ? "receipt" : "task",
        ref: itemId,
        note: "delivered ".repeat(40).trim(),
      });
    }).pipe(Effect.provide(live)),
  );
}

it.effect("mirrors a block, pause and user cancellation without losing the reason", () =>
  Effect.gen(function* () {
    const { memory, apply } = yield* setup;
    yield* memory.captureRequest({ ownerThreadId, sourceMessageId, subject: "Deliver" });
    const changes = yield* PubSub.subscribe(memory.changes);
    yield* apply((state) =>
      Work.blockTask(state, {
        itemId,
        actor: { kind: "owner" },
        dependency: { kind: "task", taskId: "child" },
      }),
    );
    yield* PubSub.take(changes);
    assert.equal((yield* memory.list(ownerThreadId))[0]?.statusReason, "blocked on task:child");
    for (const action of ["pause", "cancel"] as const) {
      yield* apply((state) => Work.holdTask(state, { actor: user, itemId, action }));
      yield* PubSub.take(changes);
      const [entry] = yield* memory.list(ownerThreadId);
      assert.equal(entry?.status, action === "pause" ? "in_progress" : "cancelled");
      assert.include(entry?.statusReason ?? "", action);
    }
  }).pipe(Effect.provide(live)),
);

it.effect("mirrors supersession but never treats failed delivery as a user cancellation", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const work = yield* OwnerWorkStore.OwnerWorkStore;
    const failed = yield* memory.captureRequest({
      ownerThreadId,
      sourceMessageId,
      subject: "Failed",
    });
    yield* work.apply(ownerThreadId, (state) => Work.recordRequest(state, request));
    yield* work.apply(ownerThreadId, (state) => Work.withdrawRequest(state, itemId));
    const replaced = Work.workItemId(ownerThreadId, "old");
    yield* work.apply(ownerThreadId, (state) =>
      Work.recordRequest(state, {
        ...request,
        sourceId: "old",
        source: { ...request.source, messageId: "old" },
      }),
    );
    yield* work.apply(ownerThreadId, (state) =>
      Work.recordRequest(state, {
        ...request,
        sourceId: "new",
        source: { ...request.source, messageId: "new" },
        supersedes: [replaced],
      }),
    );
    yield* memory.save({
      ownerThreadId,
      actor: "agent",
      subject: "Old",
      links: { workItemId: replaced },
    });
    const changes = yield* PubSub.subscribe(memory.changes);
    yield* PubSub.take(changes).pipe(Effect.provide(Resolver.layer));
    const [unchanged, superseded] = yield* memory.list(ownerThreadId);
    assert.deepEqual(unchanged, failed);
    assert.equal(superseded?.status, "superseded");
    assert.equal(superseded?.evidence?.ref, replaced);
  }).pipe(Effect.provide(stores)),
);

it.effect("resolves a published loop on restart and never writes a closed entry again", () =>
  Effect.gen(function* () {
    const { memory, apply } = yield* setup;
    const sha = "abcd1234";
    const url = "https://example.com/ci";
    yield* memory.captureRequest({ ownerThreadId, sourceMessageId, subject: "Deliver" });
    yield* apply((state) => ({
      ok: true,
      duplicate: false,
      next: null,
      state: {
        ...state,
        items: state.items.map((item) => ({
          ...item,
          loop: {
            stage: "done",
            deliveryMode: "direct",
            headSha: sha,
            publishedSha: sha,
            reviewedSha: sha,
            verdict: "approved",
            ci: { status: "passed", url },
            round: 1,
            fixRounds: 0,
            maxRounds: 3,
            findings: [],
            heldStage: null,
            updatedAt: "2026-12-21T01:00:00Z",
          },
        })),
      },
    }));
    const changes = yield* PubSub.subscribe(memory.changes);
    yield* PubSub.take(changes).pipe(Effect.provide(Resolver.layer));
    const [done] = yield* memory.list(ownerThreadId);
    assert.deepEqual(done?.evidence, { kind: "sha", ref: sha, note: url });
    yield* apply((state) => Work.holdTask(state, { actor: user, itemId, action: "cancel" }));
    yield* memory.save({
      ownerThreadId,
      actor: "agent",
      subject: "Replay",
      links: { workItemId: itemId },
    });
    yield* PubSub.take(changes);
    yield* PubSub.take(changes).pipe(Effect.provide(Resolver.layer));
    const [unchanged, replay] = yield* memory.list(ownerThreadId);
    assert.deepEqual(unchanged, done);
    assert.equal(replay?.status, "cancelled");
  }).pipe(Effect.provide(stores)),
);

it.effect("records a completed delegate for verification and keeps the request open", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const events = yield* EventSink.EventSinkV2;
    const taskId = NodeId.make("child");
    const now = yield* DateTime.now;
    const providerInstanceId = ProviderInstanceId.make("codex");
    yield* memory.save({ ownerThreadId, actor: "agent", subject: "Deliver", links: { taskId } });
    const changes = yield* PubSub.subscribe(memory.changes);
    yield* events.write({
      events: [
        {
          type: "subagent.updated",
          threadId: ownerThreadId,
          id: EventId.make("event"),
          occurredAt: now,
          nodeId: taskId,
          providerInstanceId,
          payload: {
            threadId: ownerThreadId,
            id: taskId,
            status: "completed",
            origin: "app_owned",
            runId: null,
            parentNodeId: NodeId.make("parent"),
            createdBy: "agent",
            driver: ProviderDriverKind.make("codex"),
            providerInstanceId,
            providerThreadId: null,
            childThreadId: ThreadId.make("child-thread"),
            nativeTaskRef: null,
            prompt: "Deliver",
            title: null,
            model: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            result: "done",
          },
        },
      ],
    });
    yield* PubSub.take(changes);
    const [entry] = yield* memory.list(ownerThreadId);
    assert.equal(entry?.status, "in_progress");
    assert.equal(entry?.statusReason, "task child completed; verify");
    assert.isNull(entry?.resolvedAt);
    assert.isNull(entry?.evidence);
  }).pipe(Effect.provide(live)),
);
