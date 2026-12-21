import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  withMessageSenderNote,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../orchestration-v2/testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import { traceSqlRouting } from "../persistence/testkit/SqliteRouting.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Memory from "./OrchestratorMemoryStore.ts";
import * as Waker from "./OrchestratorMemoryWaker.ts";

const ownerThreadId = ThreadId.make("thread:memory");
const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const request = {
  ownerThreadId,
  actor: "user",
  subject: "Send deck",
  recipient: "Aki",
  condition: "unless Cognition replies",
  dueAt: "1970-01-01T00:00:10Z",
} as const;

const runtime = Layer.unwrap(
  Effect.gen(function* () {
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    const replay = ProviderReplayHarness.layerWithRegistry(
      { name: "memory" },
      ProviderAdapterRegistry.layerSingle(
        makeCapturingCodexAdapter(turns, { modelSelection, response: "ok" }),
      ),
      { databaseLayer: Sqlite.layerMemory, runEffectWorker: false },
    );
    return ThreadManagement.layer.pipe(
      Layer.provide(Layer.mergeAll(replay, ServerSettings.layerTest(), CommandReceiptStore.layer)),
      Layer.provideMerge(Sqlite.layerMemory),
    );
  }),
);

const createOwner = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  yield* threads.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    threadId: ownerThreadId,
    projectId: ProjectId.make("project:memory"),
    title: "Memory owner",
    modelSelection,
    runtimeMode: "approval-required",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  return threads;
});

const startWaker = Effect.gen(function* () {
  const tick = yield* Ref.make<Effect.Effect<void>>(Effect.die("Missing memory sweep"));
  const scheduler = Layer.mock(Scheduler.Scheduler)({
    register: (name, work) =>
      Effect.gen(function* () {
        assert.equal(name, "orchestrator-memory");
        const context = yield* Effect.context<Effect.Services<typeof work>>();
        yield* Ref.set(tick, work.pipe(Effect.provideContext(context), Effect.orDie));
      }),
  });
  const context = yield* Layer.build(
    Layer.merge(Waker.layer, Memory.layer).pipe(Layer.provide(scheduler)),
  );
  const store = yield* Memory.OrchestratorMemoryStore.pipe(Effect.provideContext(context));
  return { store, sweep: yield* Ref.get(tick) };
});

it.effect("queues only at the deadline, skips idle SQL and re-arms after a deadline edit", () =>
  Effect.gen(function* () {
    const threads = yield* createOwner;
    const sql = yield* SqlClient.SqlClient;
    const { store, sweep } = yield* startWaker;
    const messages = threads
      .getThreadRecords(ownerThreadId, ["messages"])
      .pipe(Effect.map((p) => p.messages));
    const entry = yield* store.save(request);
    const cancelled = yield* store.save({ ...request, subject: "Cancel me" });
    yield* store.resolve({ ownerThreadId, seq: cancelled.seq, actor: "user", status: "cancelled" });
    const { queries, trace } = traceSqlRouting();
    yield* trace(sweep);
    assert.isAbove(queries.length, 0);
    queries.length = 0;
    yield* TestClock.adjust("9999 millis");
    yield* trace(sweep);
    assert.isEmpty(queries);
    assert.isEmpty(yield* messages);
    yield* TestClock.adjust("1 millis");
    yield* sweep;
    yield* sweep;
    const sent = yield* messages;
    assert.lengthOf(sent, 1);
    const message = sent[0]!;
    assert.equal(message.id, `memory:${entry.id}:${entry.updatedAt}`);
    assert.equal(message.createdBy, "agent");
    assert.equal(message.creationSource, "server");
    assert.equal(message.scheduledTaskId, `memory:${entry.id}`);
    assert.include(withMessageSenderNote(message, message.text), "not the user");
    assert.include(message.text, request.condition);
    assert.isEmpty(yield* sql`SELECT 1 FROM scheduled_tasks`);
    yield* store.save({
      ...request,
      seq: entry.seq,
      status: "deferred",
      dueAt: "1970-01-01T00:00:15Z",
    });
    yield* TestClock.adjust("5 seconds");
    yield* sweep;
    assert.lengthOf(yield* messages, 2);
  }).pipe(Effect.provide(runtime)),
);

it.effect("recovers on both sides of queue acceptance with one durable message", () =>
  Effect.gen(function* () {
    const threads = yield* createOwner;
    const sql = yield* SqlClient.SqlClient;
    const entry = yield* Effect.gen(function* () {
      const { store } = yield* startWaker;
      const saved = yield* store.save({ ...request, status: "in_progress" });
      yield* TestClock.adjust("10 seconds");
      assert.equal(yield* store.claimWake(saved), saved.updatedAt);
      return saved;
    }).pipe(Effect.scoped);
    yield* Effect.gen(function* () {
      const { sweep } = yield* startWaker;
      yield* sweep;
      assert.lengthOf((yield* threads.getThreadRecords(ownerThreadId, ["messages"])).messages, 1);
    }).pipe(Effect.scoped);
    // Restore the crash window after acceptance but before the sent marker commits.
    yield* sql`UPDATE orchestrator_memory SET wake_status = 'claimed', woken_at = ${entry.updatedAt}`;
    const { sweep, store } = yield* startWaker;
    yield* sweep;
    assert.isEmpty(yield* store.openDue(request.dueAt));
    assert.lengthOf((yield* threads.getThreadRecords(ownerThreadId, ["messages"])).messages, 1);
  }).pipe(Effect.provide(runtime)),
);

it.effect("records unavailable owners once and keeps the requests open", () =>
  Effect.gen(function* () {
    const threads = yield* createOwner;
    yield* threads.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("archive"),
      threadId: ownerThreadId,
    });
    const sql = yield* SqlClient.SqlClient;
    const { store, sweep } = yield* startWaker;
    yield* store.save(request);
    yield* store.save({ ...request, ownerThreadId: ThreadId.make("missing") });
    yield* TestClock.adjust("10 seconds");
    yield* sweep;
    assert.deepEqual(
      yield* sql`SELECT status, wake_status FROM orchestrator_memory ORDER BY wake_status`,
      [
        { status: "requested", wake_status: "error:archived" },
        { status: "requested", wake_status: "error:missing" },
      ],
    );
    const { queries, trace } = traceSqlRouting();
    yield* TestClock.adjust("5 seconds");
    yield* trace(sweep);
    assert.isEmpty(queries);
  }).pipe(Effect.provide(runtime)),
);
