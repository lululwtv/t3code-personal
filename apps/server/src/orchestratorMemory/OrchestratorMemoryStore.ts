import {
  type MessageId,
  type OrchestratorMemoryControlInput,
  OrchestratorMemoryEntry as Entry,
  OrchestratorMemoryError,
  type OrchestratorMemoryEvent,
  OrchestratorMemorySave,
  type OrchestratorMemoryStatus,
  type ThreadId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type { Fragment } from "effect/sql/Statement";
import * as Stream from "effect/Stream";
import { PersistenceSqlError } from "../persistence/Errors.ts";
import * as DueHint from "../scheduling/DueHint.ts";

interface Target {
  readonly ownerThreadId: ThreadId;
  readonly seq: number;
  readonly expectedUpdatedAt?: string;
}
export interface SaveInput extends OrchestratorMemorySave {
  readonly ownerThreadId: ThreadId;
  readonly actor: Entry["createdBy"];
  readonly sourceMessageId?: MessageId | null;
  readonly expectedUpdatedAt?: string;
  /** A citation verified against a human message in this thread by the caller. */
  readonly citedUserMessageId?: MessageId;
}
type Resolution = SaveInput &
  Target & {
    readonly status: "done" | "superseded" | "cancelled" | "dismissed";
  };
interface Capture {
  readonly ownerThreadId: ThreadId;
  readonly sourceMessageId: MessageId;
  readonly subject: string;
}
type Mutation =
  | { type: "capture"; input: Capture }
  | { type: "save"; input: SaveInput }
  | { type: "resolve"; input: Resolution }
  | {
      type: "steer";
      input: Target & { steeredToSeq: number; steeredAt: string; statusReason: string };
    }
  | { type: "reopen"; input: Target & { actor: Entry["createdBy"] } };

const invalid = (message: string) => new OrchestratorMemoryError({ message });
const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(Entry));
const encode = Schema.encodeEffect(Schema.fromJsonString(Entry));
const readSave = Schema.decodeUnknownEffect(OrchestratorMemorySave);
const isMemoryError = Schema.is(OrchestratorMemoryError);
const closed = (status: OrchestratorMemoryStatus) =>
  status !== "requested" &&
  status !== "in_progress" &&
  status !== "deferred" &&
  status !== "parked";
const nextRevision = (now: number, old?: Entry) =>
  DateTime.formatIso(DateTime.makeUnsafe(Math.max(now, old ? Date.parse(old.updatedAt) + 1 : now)));

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const changes = yield* PubSub.unbounded<ThreadId>();
  const dueHint = DueHint.make();
  const pending = sql`status IN ('requested', 'in_progress', 'deferred', 'parked')
    AND due_at IS NOT NULL AND wake_status IN ('armed', 'claimed')`;
  const write = Effect.fn("OrchestratorMemoryStore.write")(
    function* (op: Mutation) {
      const { ownerThreadId: owner } = op.input;
      const seq = "seq" in op.input ? op.input.seq : undefined;
      const source = "sourceMessageId" in op.input ? (op.input.sourceMessageId ?? null) : null;
      const [row] = yield* sql<{ payload_json: string; auto_captured: number }>`
      SELECT payload_json, auto_captured FROM orchestrator_memory WHERE owner_thread_id = ${owner}
      AND ${seq === undefined ? sql`source_message_id = ${source}` : sql`seq = ${seq}`}`;
      const old = row && (yield* decode(row.payload_json));
      if (old && op.type === "capture") return old;
      if (
        !old &&
        op.type !== "capture" &&
        (op.type !== "save" || (seq !== undefined && op.input.status && closed(op.input.status)))
      ) {
        return yield* invalid("Unknown memory entry.");
      }
      if (
        "expectedUpdatedAt" in op.input &&
        op.input.expectedUpdatedAt !== undefined &&
        old?.updatedAt !== op.input.expectedUpdatedAt
      )
        return yield* invalid("Memory entry changed. Reload it.");

      const now = yield* Clock.currentTimeMillis;
      const stamp = nextRevision(now, old);
      const actor = "actor" in op.input ? op.input.actor : "system";
      const patch = yield* readSave(op.input).pipe(
        Effect.mapError(() => invalid("Invalid memory fields.")),
      );
      if (patch.dueAt && Date.parse(patch.dueAt) <= now)
        return yield* invalid("dueAt must be in the future.");
      let entry: Entry;
      if (old) {
        entry = old;
      } else {
        if (!patch.subject) return yield* invalid("A new memory needs a subject.");
        const [next] = yield* sql<{ id: string; seq: number }>`
        SELECT lower(hex(randomblob(16))) AS id, coalesce(max(seq), 0) + 1 AS seq
        FROM orchestrator_memory WHERE owner_thread_id = ${owner}`;
        if (!next) return yield* invalid("Could not allocate memory entry.");
        entry = {
          ...next,
          ownerThreadId: owner,
          sourceMessageId: source,
          createdBy: actor,
          createdAt: stamp,
          updatedAt: stamp,
          resolvedAt: null,
          kind: "request",
          subject: patch.subject,
          action: "",
          recipient: null,
          project: null,
          condition: null,
          note: null,
          dueAt: null,
          status: "requested",
          statusReason: null,
          links: {},
          evidence: null,
          steeredAt: null,
          steeredToSeq: null,
        };
      }
      if (op.type === "reopen") {
        if (actor !== "user" || !closed(entry.status))
          return yield* invalid("Only a user can reopen a closed entry.");
        const { supersededBySeq: _, ...links } = entry.links;
        entry = {
          ...entry,
          status: entry.parkedAt ? "parked" : "requested",
          statusReason: null,
          evidence: null,
          resolvedAt: null,
          links,
        };
      } else if (op.type === "steer") {
        if (entry.status !== "requested" && entry.status !== "in_progress")
          return yield* invalid("Cannot steer this entry.");
        const { steeredAt, steeredToSeq, statusReason } = op.input;
        entry = { ...entry, steeredAt, steeredToSeq, statusReason };
      } else {
        entry = {
          ...entry,
          ...patch,
          links: { ...entry.links, ...patch.links },
          ...(patch.dueAt && { dueAt: DateTime.formatIso(DateTime.makeUnsafe(patch.dueAt)) }),
        };
        if (old && closed(old.status) && !Equal.equals(old, entry))
          return yield* invalid("Closed entries require user reopen.");
        if (entry.status === "parked") {
          if (!entry.note) return yield* invalid("Parking a topic needs a note.");
          if (old?.status !== "parked") {
            entry = { ...entry, parkedAt: stamp, dueAt: patch.dueAt ? entry.dueAt : null };
          }
        } else if (entry.parkedAt && entry.status !== "cancelled") {
          entry = { ...entry, parkedAt: null };
        }
        if (entry.status === "done" && !entry.evidence)
          return yield* invalid("Done needs evidence.");
        if (
          entry.status === "superseded" &&
          !entry.evidence &&
          (!entry.links.supersededBySeq || entry.links.supersededBySeq === entry.seq)
        ) {
          return yield* invalid("Superseded needs a replacement or evidence.");
        }
        if (
          entry.status === "cancelled" &&
          actor !== "user" &&
          !(
            actor === "agent" &&
            "citedUserMessageId" in op.input &&
            op.input.citedUserMessageId &&
            entry.evidence?.ref === op.input.citedUserMessageId
          )
        ) {
          return yield* invalid("Cancellation needs the user's message as evidence.");
        }
        if (
          entry.status === "dismissed" &&
          old?.status !== "dismissed" &&
          row?.auto_captured !== 1
        ) {
          return yield* invalid("Only an unclassified auto-capture can be dismissed.");
        }
      }
      if (old && Equal.equals(old, entry) && !(row?.auto_captured && op.type === "save"))
        return old;
      entry = { ...entry, updatedAt: stamp, resolvedAt: closed(entry.status) ? stamp : null };
      const payload = yield* encode(entry).pipe(
        Effect.mapError(() => invalid("Invalid memory entry.")),
      );
      const armed = entry.dueAt !== null && !closed(entry.status);
      const reset = !armed || entry.dueAt !== old?.dueAt || op.type === "reopen";
      const auto = op.type === "capture" || (op.type === "steer" && row?.auto_captured === 1);
      yield* sql`
      INSERT INTO orchestrator_memory
        (id, owner_thread_id, seq, source_message_id, auto_captured, status, due_at, wake_status, payload_json)
      VALUES (${entry.id}, ${owner}, ${entry.seq}, ${entry.sourceMessageId}, ${Number(auto)},
        ${entry.status}, ${entry.dueAt}, ${armed ? "armed" : null}, ${payload})
      ON CONFLICT(id) DO UPDATE SET payload_json = excluded.payload_json, status = excluded.status,
        due_at = excluded.due_at, auto_captured = excluded.auto_captured,
        wake_status = CASE WHEN ${Number(reset)} THEN excluded.wake_status ELSE wake_status END,
        woken_at = CASE WHEN ${Number(reset)} THEN NULL ELSE woken_at END`;
      if (
        entry.status === "dismissed" ||
        entry.status === "cancelled" ||
        (entry.status === "done" && entry.evidence?.kind === "response")
      ) {
        const steered = yield* read(sql`owner_thread_id = ${owner}
          AND json_extract(payload_json, '$.steeredToSeq') = ${entry.seq}`);
        for (const prior of steered) {
          if (
            !prior.steeredAt ||
            prior.statusReason !== `steered to #${entry.seq} on ${prior.steeredAt.slice(0, 10)}`
          )
            continue;
          const cleared = yield* encode({
            ...prior,
            steeredToSeq: null,
            steeredAt: null,
            statusReason: null,
            updatedAt: nextRevision(now, prior),
          });
          yield* sql`UPDATE orchestrator_memory SET payload_json = ${cleared} WHERE id = ${prior.id}`;
        }
      }
      yield* sql.afterCommit(
        dueHint.invalidate.pipe(Effect.andThen(PubSub.publish(changes, owner)), Effect.asVoid),
      );
      return entry;
    },
    sql.withTransaction,
    Effect.mapError((cause) =>
      isMemoryError(cause) ? cause : new PersistenceSqlError({ operation: "writeMemory", cause }),
    ),
  );

  const read = Effect.fn("OrchestratorMemoryStore.read")(
    function* (where: Fragment) {
      const rows = yield* sql<{
        payload_json: string;
      }>`SELECT payload_json FROM orchestrator_memory WHERE ${where}`;
      return yield* Effect.forEach(rows, (row) => decode(row.payload_json));
    },
    Effect.mapError((cause) => new PersistenceSqlError({ operation: "readMemory", cause })),
  );

  const control = Effect.fn("OrchestratorMemoryStore.control")(function* ({
    threadId,
    id,
    expectedUpdatedAt,
    action,
  }: OrchestratorMemoryControlInput) {
    const [entry] = yield* read(sql`owner_thread_id = ${threadId} AND id = ${id}`);
    if (!entry) return yield* invalid("Unknown memory entry.");
    const target = {
      ownerThreadId: threadId,
      seq: entry.seq,
      expectedUpdatedAt,
      actor: "user",
    } as const;
    switch (action.type) {
      case "edit":
        if (closed(entry.status)) return yield* invalid("Closed entries require user reopen.");
        return yield* write({ type: "save", input: { ...action.fields, ...target } });
      case "cancel":
        return yield* write({
          type: "resolve",
          input: { ...target, status: "cancelled", statusReason: "cancelled by user" },
        });
      case "defer":
        return yield* write({
          type: "save",
          input: { ...target, status: "deferred", statusReason: action.reason },
        });
      case "reopen":
        return yield* write({ type: "reopen", input: target });
    }
  });

  // Keep previously open rows for one more read so dismissals and older closures reach the client.
  const window = (threadId: ThreadId, open: readonly number[]) =>
    read(sql`owner_thread_id = ${threadId} AND (
      status IN ('requested', 'in_progress', 'deferred', 'parked')
      OR seq IN (SELECT seq FROM orchestrator_memory WHERE owner_thread_id = ${threadId}
        AND status IN ('done', 'cancelled', 'superseded') ORDER BY json_extract(payload_json, '$.resolvedAt') DESC, seq DESC LIMIT 20)
      ${open.length ? sql`OR ${sql.in("seq", open)}` : sql``}
    ) ORDER BY seq`);

  const subscribe = (
    threadId: ThreadId,
  ): Stream.Stream<OrchestratorMemoryEvent, PersistenceSqlError> =>
    Stream.unwrap(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(changes);
        const entries = yield* window(threadId, []);
        let previous = new Map(entries.map((entry) => [entry.seq, entry]));
        return Stream.concat(
          Stream.make({ type: "snapshot" as const, entries }),
          Stream.fromSubscription(subscription).pipe(
            Stream.filter((owner) => owner === threadId),
            Stream.mapEffect(() => {
              const open = [...previous.values()]
                .filter((e) => !closed(e.status))
                .map((e) => e.seq);
              return window(threadId, open);
            }),
            Stream.flatMap((rows) => {
              const changed = rows.filter((e) => previous.get(e.seq)?.updatedAt !== e.updatedAt);
              previous = new Map(rows.map((entry) => [entry.seq, entry]));
              return Stream.fromIterable(changed);
            }),
            Stream.map((entry) => ({ type: "upsert" as const, entry })),
          ),
        );
      }),
    );

  return {
    changes,
    control,
    subscribe,
    captureRequest: (input: Capture) => write({ type: "capture", input }),
    save: (input: SaveInput) => write({ type: "save", input }),
    resolve: (input: Resolution) => write({ type: "resolve", input }),
    reopen: (input: Target & { actor: Entry["createdBy"] }) => write({ type: "reopen", input }),
    annotateSteer: (input: Extract<Mutation, { type: "steer" }>["input"]) =>
      write({ type: "steer", input }),
    list: Effect.fn("OrchestratorMemoryStore.list")(function* (
      threadId: ThreadId,
      options: { query?: string; statuses?: readonly OrchestratorMemoryStatus[] } = {},
    ) {
      if (options.statuses?.length === 0) return [];
      const filter = options.statuses ? sql`AND ${sql.in("status", options.statuses)}` : sql``;
      const entries = yield* read(sql`owner_thread_id = ${threadId} ${filter} ORDER BY seq`);
      const query = options.query?.trim().toLowerCase();
      return !query
        ? entries
        : entries.filter((e) =>
            [
              e.subject,
              e.note,
              e.action,
              e.recipient,
              e.project,
              e.condition,
              e.statusReason,
              e.evidence?.ref,
              e.evidence?.note,
            ].some((text) => text?.toLowerCase().includes(query)),
          );
    }),
    openDue: (now: string) =>
      read(
        sql`${pending} AND due_at <= ${DateTime.formatIso(DateTime.makeUnsafe(now))} ORDER BY due_at, id`,
      ),
    dueHint,
    nextWakeAt: Effect.fn("OrchestratorMemoryStore.nextWakeAt")(
      function* () {
        const [row] = yield* sql<{ due_at: string }>`
          SELECT due_at FROM orchestrator_memory WHERE ${pending} ORDER BY due_at LIMIT 1`;
        return row ? Date.parse(row.due_at) : Infinity;
      },
      Effect.mapError((cause) => new PersistenceSqlError({ operation: "nextMemoryWake", cause })),
    ),
    claimWake: Effect.fn("OrchestratorMemoryStore.claimWake")(
      function* (entry: Entry) {
        const now = DateTime.formatIso(yield* DateTime.now);
        // While claimed, pin the original revision across edits and receipt replays.
        const [claim] = yield* sql<{ woken_at: string }>`
          UPDATE orchestrator_memory SET wake_status = 'claimed',
            woken_at = coalesce(woken_at, ${entry.updatedAt})
          WHERE id = ${entry.id} AND ${pending} AND due_at <= ${now}
            AND json_extract(payload_json, '$.updatedAt') = ${entry.updatedAt}
          RETURNING woken_at`;
        if (claim) yield* sql.afterCommit(dueHint.invalidate);
        return claim?.woken_at;
      },
      Effect.mapError((cause) => new PersistenceSqlError({ operation: "claimMemoryWake", cause })),
    ),
    finishWake: Effect.fn("OrchestratorMemoryStore.finishWake")(
      function* (
        id: string,
        revision: string,
        result: "sent" | "error:missing" | "error:archived",
      ) {
        const sentAt = result === "sent" ? DateTime.formatIso(yield* DateTime.now) : null;
        yield* sql`UPDATE orchestrator_memory SET wake_status = ${result}, woken_at = ${sentAt}
          WHERE id = ${id} AND wake_status = 'claimed' AND woken_at = ${revision}`;
        yield* sql.afterCommit(dueHint.invalidate);
      },
      Effect.mapError((cause) => new PersistenceSqlError({ operation: "finishMemoryWake", cause })),
    ),
  };
});

export class OrchestratorMemoryStore extends Context.Service<
  OrchestratorMemoryStore,
  Effect.Success<typeof make>
>()("t3/orchestratorMemory/OrchestratorMemoryStore") {}
export const layer = Layer.effect(OrchestratorMemoryStore, make);
