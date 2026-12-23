import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS project_outcomes (id TEXT PRIMARY KEY, source TEXT NOT NULL, target TEXT NOT NULL, fingerprint TEXT NOT NULL, handover INTEGER NOT NULL, reason TEXT NOT NULL, delivered INTEGER NOT NULL DEFAULT 0)`;
  yield* sql`ALTER TABLE project_outcomes ADD COLUMN source_run TEXT`;
  // Both sources share the bridge's numeric receipt space, including deleted receipts.
  yield* sql`DROP VIEW latest_owner_work_notices`;
  yield* sql`CREATE TABLE notices (
    id INTEGER PRIMARY KEY AUTOINCREMENT, channel TEXT NOT NULL,
    item_id TEXT REFERENCES owner_work_items(item_id) ON DELETE CASCADE,
    transition TEXT NOT NULL, sha TEXT NOT NULL, text TEXT NOT NULL, created_at TEXT NOT NULL,
    slack_project_id TEXT, slack_transport TEXT, wake_thread_id TEXT, sent_ts TEXT, refusal_reason TEXT,
    project_turn TEXT UNIQUE,
    CHECK ((item_id IS NOT NULL AND project_turn IS NULL) OR
           (item_id IS NULL AND project_turn IS NOT NULL AND channel = 'telegram')),
    UNIQUE (channel, item_id, transition, sha)
  )`;
  yield* sql`INSERT INTO notices SELECT *, NULL FROM owner_work_notices`;
  yield* sql`UPDATE sqlite_sequence SET seq = max(seq, coalesce(
    (SELECT seq FROM sqlite_sequence WHERE name='owner_work_notices'),0)) WHERE name='notices'`;
  yield* sql`DROP TABLE owner_work_notices`;
  yield* sql`ALTER TABLE notices RENAME TO owner_work_notices`;
  yield* sql`CREATE INDEX owner_work_notices_since ON owner_work_notices(channel, created_at)`;
  yield* sql`CREATE INDEX owner_work_notices_item ON owner_work_notices(channel, item_id, id)`;
  yield* sql`CREATE INDEX owner_work_slack_pending ON owner_work_notices(item_id)
    WHERE channel = 'slack' AND wake_thread_id IS NULL AND sent_ts IS NULL AND refusal_reason IS NULL`;
  yield* sql`CREATE VIEW latest_owner_work_notices AS
    SELECT n.* FROM owner_work_notices n LEFT JOIN owner_work_items w USING (item_id)
    WHERE n.project_turn IS NOT NULL OR (
      n.id = (SELECT max(id) FROM owner_work_notices WHERE channel=n.channel AND item_id=n.item_id)
      AND w.status NOT IN ('cancelled','superseded','paused')
      AND (n.transition <> 'blocked' OR w.status = 'blocked')
      AND (n.transition <> 'escalated' OR w.status = 'stalled'))`;
});
