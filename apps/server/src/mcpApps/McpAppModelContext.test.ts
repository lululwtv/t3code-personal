import { ThreadId, TurnItemId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import { runMigrations } from "../persistence/Migrations.ts";
import * as Memory from "../orchestratorMemory/OrchestratorMemoryStore.ts";
import * as McpAppModelContext from "./McpAppModelContext.ts";

const database = NodeSqliteClient.layer({ filename: ":memory:" });
const layer = it.layer(
  Layer.merge(database, McpAppModelContext.layer.pipe(Layer.provide(database))),
);

const threadId = ThreadId.make("thread-context");
const forkId = ThreadId.make("thread-context-fork");

const insertAppItem = (itemId: string, runId: string, runStatus: string) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`
      INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES (${runId}, ${threadId}, ${runId.length}, 'codex', ${runStatus}, '2026-01-01', '{}')
    `;
    yield* sql`
      INSERT INTO orchestration_v2_projection_turn_items
        (turn_item_id, thread_id, run_id, ordinal, type, status, updated_at, payload_json)
      VALUES (${itemId}, ${threadId}, ${runId}, 0, 'dynamic_tool', 'completed', '2026-01-01', '{}')
    `;
  });

it.effect("offers only the current thread's memory and omits empty or unavailable memory", () =>
  Effect.gen(function* () {
    yield* runMigrations();
    const context = yield* McpAppModelContext.McpAppModelContext;
    const read = McpAppModelContext.forProvider(context, threadId);
    assert.deepEqual(yield* read, []);
    yield* Effect.gen(function* () {
      const store = yield* Memory.OrchestratorMemoryStore;
      assert.deepEqual(yield* read, []);
      const entry = yield* store.save({
        ownerThreadId: threadId,
        actor: "user",
        subject: "send deck",
      });
      assert.deepEqual(yield* read, [
        { key: "t3_memory", text: "#1 requested: send deck", updatedAt: entry.updatedAt },
      ]);
      assert.deepEqual(yield* McpAppModelContext.forProvider(context, forkId), []);
      yield* TestClock.adjust("1 second");
      yield* store.resolve({
        ownerThreadId: threadId,
        seq: 1,
        actor: "user",
        status: "done",
        evidence: { kind: "sha", ref: "abc1234" },
      });
      assert.match((yield* read)[0]!.text, /#1 done .*send deck · abc1234/);
    }).pipe(Effect.provide(Memory.layer));
  }).pipe(Effect.provide(McpAppModelContext.layer.pipe(Layer.provideMerge(database)))),
);

layer("McpAppModelContext", (it) => {
  it.effect("sends only apps still in the thread's history, including a fork's", () =>
    Effect.gen(function* () {
      yield* runMigrations();
      const store = yield* McpAppModelContext.McpAppModelContext;
      yield* insertAppItem("item-kept", "run-a", "completed");
      yield* insertAppItem("item-rolled-back", "run-bb", "rolled_back");
      const set = (thread: ThreadId, itemId: string, text: string) =>
        store.set({
          threadId: thread,
          itemId: TurnItemId.make(itemId),
          server: "todos",
          tool: "list_todos",
          text,
        });
      yield* set(threadId, "item-kept", "kept");
      yield* set(threadId, "item-rolled-back", "from a rolled-back run");
      yield* set(threadId, "item-deleted", "from an item that is gone");

      yield* set(forkId, "item-kept", "from the fork");
      yield* set(forkId, "item-rolled-back", "inherited before the rollback");

      const texts = (thread: ThreadId) =>
        store.forThread(thread).pipe(Effect.map((entries) => entries.map((entry) => entry.text)));
      assert.deepEqual(yield* texts(threadId), ["kept"]);
      assert.deepEqual(yield* texts(forkId), ["from the fork", "inherited before the rollback"]);

      yield* set(threadId, "item-kept", "");
      assert.deepEqual(yield* texts(threadId), []);
    }),
  );
});
