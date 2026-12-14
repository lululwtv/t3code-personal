import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE learned_reply_preferences (
      project_id TEXT PRIMARY KEY NOT NULL,
      preference TEXT NOT NULL CHECK (preference IN ('concise', 'detailed', 'default')),
      thread_id TEXT NOT NULL,
      run_id TEXT NOT NULL,
      message_id TEXT NOT NULL,
      message_at TEXT NOT NULL,
      message_ordinal INTEGER NOT NULL
    )
  `;
});
