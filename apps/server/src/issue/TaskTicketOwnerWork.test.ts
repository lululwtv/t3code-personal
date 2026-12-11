import { assert, describe, it } from "@effect/vitest";
import { ProjectId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  dispatchSent,
  holdTask,
  recordRequest,
  taskCompleted,
  workItemId,
  type OwnerWorkState,
  type WorkResult,
} from "../orchestration-v2/OwnerWork.ts";
import * as OwnerWorkStore from "../orchestration-v2/OwnerWorkStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as TaskTicketPersistence from "../persistence/TaskTickets.ts";
import * as TaskTicketLifecycle from "./TaskTicketLifecycle.ts";
import * as TaskTicketOwnerWork from "./TaskTicketOwnerWork.ts";

const OWNER = "thread:ticket-owner";
const projectId = ProjectId.make("project-synthetic");
const envelope = (text: string, createdBy = "user") =>
  JSON.stringify({ type: "message.dispatch", createdBy, text, messageId: "m" });

/** A synthetic lifecycle: records each call; nothing reaches a tracker. */
const fakeLifecycle = () => {
  const calls = {
    starts: [] as Array<TaskTicketLifecycle.TaskStartedEvent>,
    completions: [] as Array<TaskTicketLifecycle.VerifiedTaskCompletion>,
    failNext: 0,
  };
  const result = <A>(value: A) =>
    Effect.sync(() =>
      calls.failNext > 0
        ? (calls.failNext--, { status: "failed", error: {} } as never)
        : ({ status: "done", value } as const),
    );
  const service = TaskTicketLifecycle.TaskTicketLifecycle.of({
    taskStarted: (event) =>
      Effect.suspend(() => {
        calls.starts.push(event);
        return result(null as never);
      }),
    taskCompleted: (completion) =>
      Effect.suspend(() => {
        calls.completions.push(completion);
        return result(null as never);
      }),
  });
  return { calls, layer: Layer.succeed(TaskTicketLifecycle.TaskTicketLifecycle, service) };
};

const engine = Layer.succeed(Orchestrator.OrchestratorV2, {
  getThreadShell: () => Effect.succeed({ projectId, deletedAt: null, archivedAt: null }),
  streamDomainEvents: Stream.empty,
} as unknown as Orchestrator.OrchestratorV2["Service"]);
const projections = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
  getRun: () => Effect.succeed(undefined),
} as unknown as ProjectionStore.ProjectionStoreV2["Service"]);

const Db = Layer.mergeAll(OwnerWorkStore.layer, TaskTicketPersistence.layer).pipe(
  Layer.provideMerge(SqlitePersistence.layerMemory),
);

const ok = (result: WorkResult) => {
  assert.isTrue(result.ok, JSON.stringify(result));
};

const admit = (sourceId: string, text: string, sender: "user" | "peer" = "user") =>
  Effect.gen(function* () {
    const store = yield* OwnerWorkStore.OwnerWorkStore;
    ok(
      yield* store.apply(OWNER, (state) =>
        recordRequest(state, {
          ownerThreadId: OWNER,
          sourceId,
          actor: sender === "user" ? { kind: "user" } : { kind: "peer", threadId: "thread:peer" },
          title: text.split("\n")[0]!,
          nextStep: text,
          source: {
            commandId: `cmd-${sourceId}`,
            messageId: sourceId,
            sender: sender === "user" ? "user" : { threadId: "thread:peer" },
            envelope: envelope(text, sender === "user" ? "user" : "agent"),
          },
        }),
      ),
    );
    const state: OwnerWorkState = yield* store.load(OWNER);
    for (const dispatch of state.dispatches.filter((entry) => entry.status === "pending"))
      ok(yield* store.apply(OWNER, (latest) => dispatchSent(latest, dispatch.id)));
  });

const complete = (sourceId: string, receipt: boolean) =>
  OwnerWorkStore.OwnerWorkStore.use((store) =>
    store.apply(OWNER, (state) =>
      taskCompleted(state, {
        itemId: workItemId(OWNER, sourceId),
        actor: { kind: "owner" },
        evidence: "Merged https://example.test/pr/1",
        run: { runId: `run-${sourceId}`, userMessageId: sourceId },
        receipt,
      }),
    ),
  );

const withHook = <A, E, R>(
  lifecycle: ReturnType<typeof fakeLifecycle>,
  f: (hook: Effect.Success<typeof TaskTicketOwnerWork.make>) => Effect.Effect<A, E, R>,
) =>
  TaskTicketOwnerWork.make.pipe(
    Effect.flatMap(f),
    Effect.provide(Layer.mergeAll(lifecycle.layer, engine, projections)),
  );

describe("TaskTicketOwnerWork", () => {
  it("parses only an explicit, user-authenticated !ticket directive", () => {
    const item = (text: string, sender: "user" | { threadId: string } = "user") =>
      ({
        seq: 3,
        source: {
          commandId: "c",
          messageId: "m",
          sender,
          envelope: envelope(text, sender === "user" ? "user" : "agent"),
        },
      }) as never;
    assert.deepStrictEqual(TaskTicketOwnerWork.ticketRequest(item("!ticket Fix login\nsteps")), {
      title: "Fix login",
    });
    assert.deepStrictEqual(TaskTicketOwnerWork.ticketRequest(item("!TICKET")), {
      title: "T3 task #3",
    });
    assert.isNull(TaskTicketOwnerWork.ticketRequest(item("What does !ticket do?")));
    assert.isNull(TaskTicketOwnerWork.ticketRequest(item("please file a ticket and fix it")));
    assert.isNull(TaskTicketOwnerWork.ticketRequest(item("!tickets later")));
    assert.isNull(
      TaskTicketOwnerWork.ticketRequest(item("!ticket Fix", { threadId: "thread:peer" })),
    );
  });

  it.effect("files a started ticketed item once, without the prompt, and nothing else", () =>
    Effect.gen(function* () {
      const lifecycle = fakeLifecycle();
      yield* admit("m1", "!ticket Fix login redirect\nSecret prompt details here");
      yield* admit("m2", "What time is it?");
      yield* admit("m3", "!ticket From a peer", "peer");
      yield* withHook(lifecycle, (hook) =>
        hook.reconcile(OWNER).pipe(Effect.andThen(hook.reconcile(OWNER))),
      );
      assert.strictEqual(lifecycle.calls.starts.length, 1);
      const [start] = lifecycle.calls.starts;
      assert.strictEqual(start!.itemId, workItemId(OWNER, "m1"));
      assert.strictEqual(start!.projectId, projectId);
      assert.strictEqual(start!.title, "Fix login redirect");
      assert.notInclude(start!.body, "Secret prompt");
      assert.strictEqual(lifecycle.calls.completions.length, 0);
    }).pipe(Effect.provide(Db)),
  );

  it.effect("closes only on an accepted, verified completion with a stable transition", () =>
    Effect.gen(function* () {
      const lifecycle = fakeLifecycle();
      yield* admit("m1", "!ticket Ship it");
      // An unverified claim is rejected by owner work and never reaches the tracker.
      const rejected = yield* complete("m1", false);
      assert.isFalse(rejected.ok);
      yield* withHook(lifecycle, (hook) => hook.reconcile(OWNER));
      assert.strictEqual(lifecycle.calls.completions.length, 0);
      ok(yield* complete("m1", true));
      yield* withHook(lifecycle, (hook) => hook.reconcile(OWNER));
      // A restart (fresh hook) repeats the same transition id; the lifecycle dedupes on it.
      yield* withHook(lifecycle, (hook) => hook.reconcile(OWNER));
      assert.strictEqual(lifecycle.calls.completions.length, 2);
      const [first, second] = lifecycle.calls.completions;
      assert.strictEqual(first!.itemId, workItemId(OWNER, "m1"));
      assert.strictEqual(first!.transitionId, second!.transitionId);
      assert.include(first!.transitionId, "run-m1");
    }).pipe(Effect.provide(Db)),
  );

  it.effect("never closes a cancelled item", () =>
    Effect.gen(function* () {
      const lifecycle = fakeLifecycle();
      yield* admit("m1", "!ticket Doomed");
      const store = yield* OwnerWorkStore.OwnerWorkStore;
      ok(
        yield* store.apply(OWNER, (state) =>
          holdTask(state, {
            itemId: workItemId(OWNER, "m1"),
            actor: { kind: "user" },
            action: "cancel",
          }),
        ),
      );
      yield* withHook(lifecycle, (hook) => hook.reconcile(OWNER));
      assert.strictEqual(lifecycle.calls.starts.length, 1);
      assert.strictEqual(lifecycle.calls.completions.length, 0);
    }).pipe(Effect.provide(Db)),
  );

  it.effect("skips tracker calls for durably settled tickets after a restart", () =>
    Effect.gen(function* () {
      const lifecycle = fakeLifecycle();
      yield* admit("m1", "!ticket Done before restart");
      ok(yield* complete("m1", true));
      const repository = yield* TaskTicketPersistence.TaskTicketRepository;
      const taskId = TaskTicketLifecycle.taskTicketTaskId(projectId, workItemId(OWNER, "m1"));
      yield* repository.claim({
        taskId,
        destination: "d",
        tracker: "synthetic",
        host: "tracker.test",
        scope: "ACME",
        scopeId: "id-ACME",
        cwd: "/tmp",
        idempotencyKey: "k",
        marker: "mk",
        title: "Done before restart",
        assigneeId: "acct",
        priority: "P2",
        priorityLabel: "priority: P2",
        origin: "created",
        closeOnCompletion: true,
        phase: "closed",
        key: "1",
        issueId: "issue-1",
        displayKey: "#1",
        url: "https://tracker.test/1",
        closeAttempt: null,
      });
      yield* repository.recordCompletion(taskId, { transitionId: "t", acceptedAt: "a" });
      yield* withHook(lifecycle, (hook) => hook.reconcile(OWNER));
      assert.strictEqual(lifecycle.calls.starts.length, 0);
      assert.strictEqual(lifecycle.calls.completions.length, 0);
    }).pipe(Effect.provide(Db)),
  );

  it.effect("retries with backoff while the tracker is down, without blocking the task", () =>
    Effect.gen(function* () {
      const lifecycle = fakeLifecycle();
      lifecycle.calls.failNext = 2;
      yield* admit("m1", "!ticket Flaky tracker");
      yield* withHook(lifecycle, (hook) => hook.reconcile(OWNER));
      assert.strictEqual(lifecycle.calls.starts.length, 1);
      yield* TestClock.adjust("5 seconds");
      assert.strictEqual(lifecycle.calls.starts.length, 2);
      yield* TestClock.adjust("10 seconds");
      assert.strictEqual(lifecycle.calls.starts.length, 3);
      yield* TestClock.adjust("10 minutes");
      assert.strictEqual(lifecycle.calls.starts.length, 3);
      // The owner item is untouched by tracker trouble.
      const state = yield* OwnerWorkStore.OwnerWorkStore.use((store) => store.load(OWNER));
      assert.strictEqual(state.items[0]!.status, "active");
    }).pipe(Effect.provide(Db)),
  );
});
