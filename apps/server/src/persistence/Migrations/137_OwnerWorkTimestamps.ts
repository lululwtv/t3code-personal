import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE owner_work_items ADD COLUMN created_at TEXT`;
  yield* sql`ALTER TABLE owner_work_items ADD COLUMN updated_at TEXT`;
});
