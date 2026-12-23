import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE project_outcomes ADD COLUMN decision_source TEXT`;
  yield* sql`CREATE TABLE project_outcome_reports (
 thread_id TEXT NOT NULL, run_id TEXT NOT NULL, status TEXT NOT NULL, summary TEXT NOT NULL,
 PRIMARY KEY(thread_id,run_id))`;
});
