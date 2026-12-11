import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`
    CREATE TABLE IF NOT EXISTS owner_work_items (
      item_id TEXT PRIMARY KEY,
      owner_thread_id TEXT NOT NULL,
      source_id TEXT NOT NULL,
      seq INTEGER NOT NULL,
      title TEXT NOT NULL,
      next_step TEXT NOT NULL,
      status TEXT NOT NULL,
      held_status TEXT,
      dependency_json TEXT,
      dependency_key TEXT,
      evidence TEXT,
      completed_run_id TEXT,
      completion_proof TEXT,
      pending_run_id TEXT,
      revision INTEGER NOT NULL,
      source_command_id TEXT,
      source_message_id TEXT,
      source_sender TEXT,
      source_envelope TEXT,
      UNIQUE (owner_thread_id, source_id)
    )
  `;

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_owner_work_items_dependency
      ON owner_work_items(dependency_key)
      WHERE dependency_key IS NOT NULL
  `;

  yield* sql`
    CREATE TABLE IF NOT EXISTS owner_work_dispatches (
      dispatch_id TEXT PRIMARY KEY,
      owner_thread_id TEXT NOT NULL,
      item_id TEXT NOT NULL,
      revision INTEGER NOT NULL,
      kind TEXT NOT NULL,
      status TEXT NOT NULL,
      initial INTEGER NOT NULL DEFAULT 0
    )
  `;

  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_owner_work_dispatches_pending
      ON owner_work_dispatches(owner_thread_id)
      WHERE status IN ('pending', 'claimed')
  `;
});
