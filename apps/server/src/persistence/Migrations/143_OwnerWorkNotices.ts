import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE owner_work_notices (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      channel TEXT NOT NULL,
      item_id TEXT NOT NULL REFERENCES owner_work_items(item_id) ON DELETE CASCADE,
      transition TEXT NOT NULL,
      sha TEXT NOT NULL,
      text TEXT NOT NULL,
      created_at TEXT NOT NULL,
      UNIQUE (channel, item_id, transition, sha)
    )
  `;
  yield* sql`CREATE INDEX owner_work_notices_since ON owner_work_notices(channel, created_at)`;
  yield* sql`CREATE INDEX owner_work_notices_item ON owner_work_notices(channel, item_id, id)`;
  // Keep old keys for deduplication. Only the newest id can be reserved by a reader.
  yield* sql`
    CREATE VIEW latest_owner_work_notices AS
    SELECT n.* FROM owner_work_notices n JOIN owner_work_items w USING (item_id)
    WHERE n.id = (SELECT max(id) FROM owner_work_notices
                  WHERE channel = n.channel AND item_id = n.item_id)
      AND w.status NOT IN ('cancelled', 'superseded', 'paused')
      AND (n.transition <> 'blocked' OR w.status = 'blocked')
      AND (n.transition <> 'escalated' OR w.status = 'stalled')
  `;
});
