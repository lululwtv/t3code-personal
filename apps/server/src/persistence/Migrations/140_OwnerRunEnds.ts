import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Old installations left arbitrary first messages active indefinitely. Never wake that backlog.
  yield* sql`ALTER TABLE owner_work_dispatches ADD COLUMN tracked INTEGER NOT NULL DEFAULT 0`;
  yield* sql`ALTER TABLE owner_work_dispatches ADD COLUMN ended_run_id TEXT`;
  yield* sql`ALTER TABLE owner_work_dispatches ADD COLUMN reviewer TEXT`;
  yield* sql`ALTER TABLE owner_work_dispatches ADD COLUMN follow_up TEXT`;
  yield* sql`CREATE UNIQUE INDEX owner_work_run_end ON owner_work_dispatches
    (owner_thread_id, item_id, revision, ended_run_id) WHERE ended_run_id IS NOT NULL`;
  yield* sql`CREATE INDEX owner_work_delivery ON owner_work_dispatches(item_id, revision)`;
  yield* sql`CREATE INDEX owner_work_target ON owner_work_dispatches(COALESCE(reviewer, owner_thread_id))
    WHERE tracked = 1 AND status IN ('sent', 'claimed')`;
});
