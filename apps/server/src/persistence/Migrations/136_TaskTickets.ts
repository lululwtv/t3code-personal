import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS task_tickets (
      task_id TEXT PRIMARY KEY,
      destination TEXT,
      -- NULL while only a verified completion has arrived, before any start claimed the task.
      record_json TEXT,
      completion_json TEXT
    )
  `;
});
