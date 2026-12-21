import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE owner_work_loops (
      item_id TEXT PRIMARY KEY REFERENCES owner_work_items(item_id) ON DELETE CASCADE,
      owner_thread_id TEXT NOT NULL,
      loop_json TEXT NOT NULL
    )
  `;
});
