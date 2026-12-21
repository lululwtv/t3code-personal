import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS orchestrator_memory (
      id TEXT PRIMARY KEY,
      owner_thread_id TEXT NOT NULL,
      seq INTEGER NOT NULL,
      source_message_id TEXT,
      auto_captured INTEGER NOT NULL,
      status TEXT NOT NULL,
      due_at TEXT,
      wake_status TEXT,
      woken_at TEXT,
      payload_json TEXT NOT NULL,
      UNIQUE (owner_thread_id, seq)
    )
  `;
  yield* sql`
    CREATE UNIQUE INDEX IF NOT EXISTS idx_orchestrator_memory_source
    ON orchestrator_memory(owner_thread_id, source_message_id)
    WHERE source_message_id IS NOT NULL
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS idx_orchestrator_memory_due
    ON orchestrator_memory(due_at)
    WHERE status IN ('requested', 'in_progress', 'deferred') AND due_at IS NOT NULL
  `;
});
