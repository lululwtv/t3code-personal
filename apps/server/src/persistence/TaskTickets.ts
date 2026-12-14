/**
 * One tracker ticket per task, kept in the destination it was filed in. Records move only by
 * compare-and-set on their stored value; a verified completion is stored beside the record.
 * @module persistence/TaskTickets
 */
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import {
  PersistenceDecodeError,
  PersistenceSqlError,
  type TaskTicketRepositoryError,
} from "./Errors.ts";

/**
 * `creating`/`unverified` are reconciled by marker before any write; `closing` is re-read before
 * acting. Only a verified readback reaches `open`, and only a verified completion `closed`.
 */
export const TaskTicketPhase = Schema.Literals([
  "creating",
  "unverified",
  "open",
  "closing",
  "closed",
]);
export type TaskTicketPhase = typeof TaskTicketPhase.Type;

export const TaskTicketRecord = Schema.Struct({
  taskId: Schema.String,
  /** The tracker kind, host and scope as one opaque key; see `taskTicketDestination`. */
  destination: Schema.String,
  tracker: Schema.String,
  host: Schema.String,
  scope: Schema.String,
  /** The scope's stable identity (repository, Linear team or Jira project id), checked on readback. */
  scopeId: Schema.String,
  cwd: Schema.String,
  /** Stable per task and destination; sent to trackers with native idempotency. */
  idempotencyKey: Schema.String,
  /** An alphanumeric token written into the body, so it reads back unchanged through any escaping. */
  marker: Schema.String,
  title: Schema.String,
  /** The assignee's stable account id, never a display name or login alone. */
  assigneeId: Schema.String,
  priority: Schema.String,
  priorityLabel: Schema.String,
  /** `created` tickets carry the marker; `reused` ones were filed by someone else. */
  origin: Schema.Literals(["created", "reused"]),
  closeOnCompletion: Schema.Boolean,
  phase: TaskTicketPhase,
  key: Schema.NullOr(Schema.String),
  /** The ticket's own stable id once its readback verified; a key can follow a moved issue. */
  issueId: Schema.optionalKey(Schema.NullOr(Schema.String)),
  displayKey: Schema.NullOr(Schema.String),
  url: Schema.NullOr(Schema.String),
  /** The completion that claimed the close, and when; another may take over only after its lease. */
  closeAttempt: Schema.NullOr(Schema.Struct({ id: Schema.String, at: Schema.Number })),
});
export type TaskTicketRecord = typeof TaskTicketRecord.Type;

/** A verified completion, recorded once and kept until the ticket closes. */
export const TaskTicketCompletion = Schema.Struct({
  transitionId: Schema.String,
  acceptedAt: Schema.String,
});
export type TaskTicketCompletion = typeof TaskTicketCompletion.Type;

/**
 * The durable signal a task's work started: an explicit `!ticket` request, or the first completed,
 * provider-normalized `file_change` of the run that received the item's current revision.
 */
export const TaskTicketStartProof = Schema.Struct({
  projectId: Schema.String,
  itemId: Schema.String,
  revision: Schema.Number,
  signal: Schema.Literals(["directive", "file_change"]),
  runId: Schema.NullOr(Schema.String),
  turnItemId: Schema.NullOr(Schema.String),
  title: Schema.String,
});
export type TaskTicketStartProof = typeof TaskTicketStartProof.Type;

export interface StoredTaskTicket {
  readonly record: TaskTicketRecord;
  readonly completion: TaskTicketCompletion | null;
}

const RecordJson = Schema.fromJsonString(TaskTicketRecord);
const StartProofJson = Schema.fromJsonString(TaskTicketStartProof);
const CompletionJson = Schema.fromJsonString(TaskTicketCompletion);
const Row = Schema.Struct({
  record: Schema.NullOr(RecordJson),
  completion: Schema.NullOr(CompletionJson),
});

export const taskTicketDestination = (target: {
  readonly tracker: string;
  readonly host: string;
  readonly scope: string;
}) => JSON.stringify([target.tracker, target.host.trim(), target.scope.trim()]);

export class TaskTicketRepository extends Context.Service<
  TaskTicketRepository,
  {
    /** Absent until a start claims the task, even when a completion is already recorded. */
    readonly get: (
      taskId: string,
    ) => Effect.Effect<Option.Option<StoredTaskTicket>, TaskTicketRepositoryError>;
    /** Sets the record only when the task has none, keeping any recorded completion; true when it did. */
    readonly claim: (record: TaskTicketRecord) => Effect.Effect<boolean, TaskTicketRepositoryError>;
    /** Replaces `from` with `to` only while the stored record is still exactly `from`. */
    readonly transition: (
      from: TaskTicketRecord,
      to: TaskTicketRecord,
    ) => Effect.Effect<boolean, TaskTicketRepositoryError>;
    /**
     * Records a verified completion once, even before any start claimed the task, so the start
     * that later claims it closes on it. A later completion never replaces the first.
     */
    readonly recordCompletion: (
      taskId: string,
      completion: TaskTicketCompletion,
    ) => Effect.Effect<boolean, TaskTicketRepositoryError>;
    /** Keeps the first start proof per task; later observations never replace it. */
    readonly recordStart: (
      taskId: string,
      proof: TaskTicketStartProof,
    ) => Effect.Effect<boolean, TaskTicketRepositoryError>;
    readonly getStart: (
      taskId: string,
    ) => Effect.Effect<Option.Option<TaskTicketStartProof>, TaskTicketRepositoryError>;
  }
>()("t3/persistence/TaskTickets/TaskTicketRepository") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const encodeRecord = Schema.encodeEffect(RecordJson);
  const encodeCompletion = Schema.encodeEffect(CompletionJson);
  const decodeRow = Schema.decodeUnknownEffect(Row);
  const encodeStart = Schema.encodeEffect(StartProofJson);
  const decodeStart = Schema.decodeUnknownEffect(StartProofJson);
  const decodeError = (cause: Schema.SchemaError) =>
    PersistenceDecodeError.fromSchemaError("TaskTicketRecord", cause);
  const sqlError = (operation: string) => (cause: unknown) =>
    new PersistenceSqlError({ operation, cause });
  const encode = (record: TaskTicketRecord) =>
    encodeRecord(record).pipe(Effect.mapError(decodeError));

  return TaskTicketRepository.of({
    get: Effect.fn("TaskTicketRepository.get")(function* (taskId) {
      const rows = yield* sql`
        SELECT record_json AS "record", completion_json AS "completion" FROM task_tickets
        WHERE task_id = ${taskId}
      `.pipe(Effect.mapError(sqlError("getTaskTicket")));
      if (rows.length === 0) return Option.none();
      const row = yield* decodeRow(rows[0]).pipe(Effect.mapError(decodeError));
      return row.record === null
        ? Option.none()
        : Option.some({ record: row.record, completion: row.completion });
    }),
    claim: Effect.fn("TaskTicketRepository.claim")(function* (record) {
      const json = yield* encode(record);
      const rows = yield* sql`
        INSERT INTO task_tickets (task_id, destination, record_json)
        VALUES (${record.taskId}, ${record.destination}, ${json})
        ON CONFLICT (task_id) DO UPDATE
          SET destination = excluded.destination, record_json = excluded.record_json
          WHERE task_tickets.record_json IS NULL
        RETURNING task_id
      `.pipe(Effect.mapError(sqlError("claimTaskTicket")));
      return rows.length === 1;
    }),
    transition: Effect.fn("TaskTicketRepository.transition")(function* (from, to) {
      if (from.taskId !== to.taskId || from.destination !== to.destination) return false;
      const before = yield* encode(from);
      const after = yield* encode(to);
      const rows = yield* sql`
        UPDATE task_tickets SET record_json = ${after}
        WHERE task_id = ${to.taskId} AND record_json = ${before}
        RETURNING task_id
      `.pipe(Effect.mapError(sqlError("transitionTaskTicket")));
      return rows.length === 1;
    }),
    recordCompletion: Effect.fn("TaskTicketRepository.recordCompletion")(
      function* (taskId, completion) {
        const json = yield* encodeCompletion(completion).pipe(Effect.mapError(decodeError));
        const rows = yield* sql`
        INSERT INTO task_tickets (task_id, completion_json)
        VALUES (${taskId}, ${json})
        ON CONFLICT (task_id) DO UPDATE SET completion_json = excluded.completion_json
          WHERE task_tickets.completion_json IS NULL
        RETURNING task_id
      `.pipe(Effect.mapError(sqlError("recordTaskTicketCompletion")));
        return rows.length === 1;
      },
    ),
    recordStart: Effect.fn("TaskTicketRepository.recordStart")(function* (taskId, proof) {
      const json = yield* encodeStart(proof).pipe(Effect.mapError(decodeError));
      const rows = yield* sql`
        INSERT INTO task_ticket_starts (task_id, proof_json) VALUES (${taskId}, ${json})
        ON CONFLICT (task_id) DO NOTHING
        RETURNING task_id
      `.pipe(Effect.mapError(sqlError("recordTaskTicketStart")));
      return rows.length === 1;
    }),
    getStart: Effect.fn("TaskTicketRepository.getStart")(function* (taskId) {
      const rows = yield* sql<{ readonly proof_json: string }>`
        SELECT proof_json FROM task_ticket_starts WHERE task_id = ${taskId}
      `.pipe(Effect.mapError(sqlError("getTaskTicketStart")));
      if (rows.length === 0) return Option.none();
      return Option.some(
        yield* decodeStart(rows[0]!.proof_json).pipe(Effect.mapError(decodeError)),
      );
    }),
  });
});

export const layer = Layer.effect(TaskTicketRepository, make);
