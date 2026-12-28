import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`UPDATE orchestrator_memory SET payload_json = json_set(payload_json, '$.note', NULL)
 WHERE json_type(payload_json, '$.note') IS NULL`;
  yield* sql`DROP INDEX IF EXISTS idx_orchestrator_memory_due`;
  yield* sql`CREATE INDEX idx_orchestrator_memory_due ON orchestrator_memory(due_at)
 WHERE status IN ('requested', 'in_progress', 'deferred', 'parked') AND due_at IS NOT NULL`;
});
