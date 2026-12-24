import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import { MODE_STOP_CONDITION } from "../../orchestration-v2/deferredCommandMessage.ts";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql.unsafe(`
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_messages_mode_stop_idx
    ON orchestration_v2_projection_messages(thread_id, created_at, message_id)
    WHERE ${MODE_STOP_CONDITION}
  `);
});
