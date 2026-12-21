import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE owner_work_items ADD COLUMN slack_channel TEXT`;
  yield* sql`ALTER TABLE owner_work_items ADD COLUMN slack_thread_ts TEXT`;
  yield* sql`ALTER TABLE owner_work_notices ADD COLUMN slack_project_id TEXT`;
  yield* sql`ALTER TABLE owner_work_notices ADD COLUMN slack_transport TEXT`;
  yield* sql`ALTER TABLE owner_work_notices ADD COLUMN wake_thread_id TEXT`;
  yield* sql`ALTER TABLE owner_work_notices ADD COLUMN sent_ts TEXT`;
  yield* sql`ALTER TABLE owner_work_notices ADD COLUMN refusal_reason TEXT`;
  yield* sql`CREATE INDEX owner_work_slack_pending ON owner_work_notices(item_id)
    WHERE channel = 'slack' AND wake_thread_id IS NULL AND sent_ts IS NULL AND refusal_reason IS NULL`;
});
