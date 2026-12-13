import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // The observed signal that a task started, kept so a restart files its ticket from the same proof.
  yield* sql`
    CREATE TABLE IF NOT EXISTS task_ticket_starts (
      task_id TEXT PRIMARY KEY,
      proof_json TEXT NOT NULL
    )
  `;
  // When owner work durably accepted an item's completion: set once, in the accepting commit.
  const columns = yield* sql<{ readonly name: string }>`PRAGMA table_info(owner_work_items)`;
  if (!columns.some((column) => column.name === "accepted_at"))
    yield* sql`ALTER TABLE owner_work_items ADD COLUMN accepted_at TEXT`;
});
