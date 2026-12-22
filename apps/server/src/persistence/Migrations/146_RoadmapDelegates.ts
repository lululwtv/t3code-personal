import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE roadmap_delegates(item_id TEXT PRIMARY KEY,owner_thread_id TEXT NOT NULL,title TEXT NOT NULL,created_at TEXT NOT NULL,loop_json TEXT NOT NULL,dependencies TEXT NOT NULL,stages TEXT NOT NULL,child_thread_id TEXT)`;
  yield* sql`CREATE INDEX roadmap_delegate_owner ON roadmap_delegates(owner_thread_id)`;
});
