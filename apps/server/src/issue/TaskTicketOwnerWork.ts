/**
 * Owner work → task tickets (bound projects only): one ticket per item once its work verifiably
 * started (a `!ticket` line or the first completed `file_change`); closed only on accepted completion.
 * @module issue/TaskTicketOwnerWork
 */
import { ProjectId, ThreadId, type RunId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import {
  acceptedCompletion,
  deliveredMessages,
  isWithdrawn,
  type OwnerWorkState,
  type WorkItem,
} from "../orchestration-v2/OwnerWork.ts";
import * as OwnerWorkStore from "../orchestration-v2/OwnerWorkStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as TaskTicketPersistence from "../persistence/TaskTickets.ts";
import { forkParked } from "../serverActivation.ts";
import * as TaskTicketLifecycle from "./TaskTicketLifecycle.ts";

const DIRECTIVE = /^[ \t]*!ticket(?:[ \t]+([^\n]*?))?[ \t]*(?:\r?\n|$)/i;
const TITLE_LIMIT = 120;

/**
 * The explicit ticket request carried by the item's own admitted user dispatch, or null. The
 * authority is the stored authenticated envelope, never the model or a peer's text.
 */
export const ticketRequest = (item: WorkItem): { readonly title: string } | null => {
  if (item.source === null || item.source.sender !== "user") return null;
  let envelope: unknown;
  try {
    envelope = JSON.parse(item.source.envelope);
  } catch {
    return null;
  }
  if (typeof envelope !== "object" || envelope === null) return null;
  const command = envelope as Record<string, unknown>;
  if (
    command.type !== "message.dispatch" ||
    command.createdBy !== "user" ||
    typeof command.text !== "string"
  )
    return null;
  const match = DIRECTIVE.exec(command.text);
  if (!match) return null;
  const title = (match[1] ?? "").trim().slice(0, TITLE_LIMIT);
  return { title: title === "" ? `T3 task #${item.seq}` : title };
};

/** Statuses whose work may still be observed starting; held, stopped or replaced work never does. */
const STARTABLE = new Set(["active", "blocked", "completed"]);

const CONTINUATION_HOPS = 16;

const PENDING_CLOSE: ReadonlySet<string> = new Set([
  "create-pending",
  "close-in-progress",
  "awaiting-success-transition",
]);

/** Enough backoff (about 15 minutes) to outlast a stale close claim's lease. */
const RETRY_LIMIT = 8;
const retryDelay = (attempt: number) => Duration.seconds(Math.min(300, 5 * 2 ** attempt));

export const make = Effect.gen(function* () {
  const tickets = yield* TaskTicketLifecycle.TaskTicketLifecycle;
  const store = yield* OwnerWorkStore.OwnerWorkStore;
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sql = yield* SqlClient.SqlClient;
  const repository = yield* TaskTicketPersistence.TaskTicketRepository;
  const lock = yield* Semaphore.make(1);
  /** In-process memo only; durable truth is the ticket repository, re-read after a restart. */
  const settled = new Set<string>();
  const failures = new Map<string, number>();

  /**
   * The acceptance time owner work persisted in the accepting commit. Items accepted before that
   * column existed fall back to their run's end; with neither, nothing is invented and the
   * completion waits (an empty time never verifies).
   */
  const acceptedAt = Effect.fn("TaskTicketOwnerWork.acceptedAt")(function* (
    owner: ThreadId,
    itemId: string,
    runId: string,
  ) {
    const persisted = yield* store.acceptedAt(itemId).pipe(Effect.orElseSucceed(() => null));
    if (persisted !== null) return persisted;
    const run = yield* projections
      .getRun(owner, runId as RunId)
      .pipe(Effect.orElseSucceed(() => undefined));
    return run?.completedAt === undefined || run.completedAt === null
      ? ""
      : DateTime.formatIso(run.completedAt);
  });

  /** Durable progress: settled work needs no tracker call, even after a restart. */
  const stored = (projectId: ProjectId, itemId: string) =>
    repository.get(TaskTicketLifecycle.taskTicketTaskId(projectId, itemId)).pipe(
      Effect.map(Option.getOrNull),
      Effect.orElseSucceed(() => null),
    );
  const startSettled = (ticket: TaskTicketPersistence.StoredTaskTicket | null) =>
    ticket !== null && ticket.record.phase !== "creating" && ticket.record.phase !== "unverified";
  const completionSettled = (ticket: TaskTicketPersistence.StoredTaskTicket | null) =>
    ticket !== null &&
    ticket.completion !== null &&
    (ticket.record.phase === "closed" || !ticket.record.closeOnCompletion);

  /**
   * The first completed provider-normalized `file_change` in the owner's runs that received the
   * item's current revision (continuations included). Rolled-back runs and other threads never
   * count; neither does any prompt, assistant text or tool argument.
   */
  const codingStart = Effect.fn("TaskTicketOwnerWork.codingStart")(function* (
    owner: string,
    state: OwnerWorkState,
    item: WorkItem,
  ) {
    const delivered = deliveredMessages(state, item);
    if (delivered.size === 0) return null;
    const runs = yield* sql<{
      readonly run_id: string;
      readonly status: string;
      readonly message_id: string | null;
      readonly origin: string | null;
    }>`
      SELECT run_id, status,
        json_extract(payload_json, '$.userMessageId') AS message_id,
        COALESCE(
          json_extract(payload_json, '$.restartContinuationOfRunId'),
          json_extract(payload_json, '$.usageLimitContinuationOfRunId'),
          json_extract(payload_json, '$.manualContinuationOfRunId')
        ) AS origin
      FROM orchestration_v2_projection_runs WHERE thread_id = ${owner}
    `;
    const byId = new Map(runs.map((run) => [run.run_id, run]));
    const rootMessage = (run: (typeof runs)[number]) => {
      let current = run;
      for (let hop = 0; hop < CONTINUATION_HOPS && current.origin !== null; hop++) {
        const previous = byId.get(current.origin);
        if (previous === undefined) break;
        current = previous;
      }
      return current.message_id;
    };
    const owned = runs
      .filter((run) => run.status !== "rolled_back")
      .filter((run) => {
        const root = rootMessage(run);
        return root !== null && delivered.has(root);
      })
      .map((run) => run.run_id);
    if (owned.length === 0) return null;
    const rows = yield* sql<{ readonly turn_item_id: string; readonly run_id: string }>`
      SELECT turn_item_id, run_id FROM orchestration_v2_projection_turn_items
      WHERE thread_id = ${owner}
        AND ${sql.in("run_id", owned)}
        AND type = 'file_change' AND status = 'completed'
      ORDER BY ordinal ASC LIMIT 1
    `;
    return rows[0] ?? null;
  });

  /**
   * The item's durable start proof: the stored one, else a newly observed one. The owner state and
   * the evidence are read fresh and the proof recorded in one transaction, so a cancel, pause or
   * new revision committed meanwhile can never be filed from a stale read. Returns that fresh state
   * too; no tracker I/O happens here.
   */
  const startProof = Effect.fn("TaskTicketOwnerWork.startProof")(function* (
    owner: string,
    projectId: ProjectId,
    itemId: string,
  ) {
    const taskId = TaskTicketLifecycle.taskTicketTaskId(projectId, itemId);
    return yield* sql.withTransaction(
      Effect.gen(function* () {
        const state = yield* store.load(owner);
        const item = state.items.find((entry) => entry.id === itemId);
        if (item === undefined) return { state, proof: null };
        const existing = yield* repository.getStart(taskId);
        if (Option.isSome(existing)) return { state, proof: existing.value };
        if (item.revision === 0 || isWithdrawn(state, item)) return { state, proof: null };
        if (!STARTABLE.has(item.status) || item.heldStatus !== null) return { state, proof: null };
        // A reservation alone is not a start: the revision must have reached its owner run.
        if (deliveredMessages(state, item).size === 0) return { state, proof: null };
        const request = ticketRequest(item);
        const coding = request === null ? yield* codingStart(owner, state, item) : null;
        if (request === null && coding === null) return { state, proof: null };
        const proof: TaskTicketPersistence.TaskTicketStartProof = {
          projectId,
          itemId: item.id,
          revision: item.revision,
          signal: request === null ? "file_change" : "directive",
          runId: coding?.run_id ?? null,
          turnItemId: coding?.turn_item_id ?? null,
          // Generic unless the user named it in their own `!ticket` line: no prompt, file or path.
          title: request?.title ?? `T3 task #${item.seq}`,
        };
        yield* repository.recordStart(taskId, proof);
        return {
          state,
          proof: Option.getOrElse(yield* repository.getStart(taskId), () => proof),
        };
      }),
    );
  });

  /** Returns whether anything failed and should be retried. */
  const reconcileOnce = Effect.fn("TaskTicketOwnerWork.reconcile")(function* (owner: string) {
    const threadId = ThreadId.make(owner);
    const shell = yield* engine.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null));
    if (shell === null || shell.deletedAt !== null) return false;
    const projectId = ProjectId.make(shell.projectId);
    if (!tickets.bound(projectId)) return false;
    const initial = yield* store.load(owner);
    let failed = false;
    for (const { id: itemId } of initial.items) {
      const item = { id: itemId };
      const startKey = `start:${item.id}`;
      // Fresh state per item, read in the same transaction that records the proof; closure below
      // is judged on that state, never on the earlier read.
      const { state, proof } = yield* startProof(owner, projectId, itemId);
      if (proof === null) continue;
      if (!settled.has(startKey)) {
        if (startSettled(yield* stored(projectId, item.id))) settled.add(startKey);
        else {
          const result = yield* tickets.taskStarted({
            projectId,
            itemId: item.id,
            title: proof.title,
            // Never the prompt: the item's body stays in the chat it was sent to.
            body: `Tracked by T3 Code for owner work item ${item.id}.`,
          });
          if (result.status === "failed") failed = true;
          else if (
            result.status === "done" &&
            !startSettled({ record: result.value, completion: null })
          )
            failed = true; // created but not yet verified: reconcile again
          else settled.add(startKey);
        }
      }
      const accepted = acceptedCompletion(state, item.id);
      const completeKey = `complete:${item.id}`;
      if (accepted === null || settled.has(completeKey)) continue;
      if (completionSettled(yield* stored(projectId, item.id))) {
        settled.add(completeKey);
        continue;
      }
      const verified = TaskTicketLifecycle.verifiedCompletionFromTransition({
        projectId,
        itemId: item.id,
        transitionId: `${accepted.dispatchId}:${accepted.runId}`,
        to: "completed",
        accepted: true,
        acceptedAt: yield* acceptedAt(threadId, item.id, accepted.runId),
      });
      if (Option.isNone(verified)) continue;
      const result = yield* tickets.taskCompleted(verified.value);
      if (result.status === "failed") failed = true;
      else if (
        result.status === "done" &&
        !result.value.closed &&
        PENDING_CLOSE.has(result.value.reason)
      )
        // A live close claim, an unverified create or no success move yet: still owed, so it
        // stays unsettled and is retried past the close lease, and re-read on restart.
        failed = true;
      else settled.add(completeKey);
    }
    return failed;
  });

  const reconcile = (owner: string): Effect.Effect<void> =>
    lock
      .withPermits(1)(reconcileOnce(owner))
      .pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Task ticket reconciliation failed", { cause }).pipe(Effect.as(true)),
        ),
        Effect.flatMap((failed) => {
          if (!failed) {
            failures.delete(owner);
            return Effect.void;
          }
          // Tracker downtime: a bounded, backing-off retry; a restart re-reads durable state.
          const attempt = failures.get(owner) ?? 0;
          if (attempt >= RETRY_LIMIT) return Effect.void;
          failures.set(owner, attempt + 1);
          return Effect.sleep(retryDelay(attempt)).pipe(
            Effect.andThen(Effect.suspend(() => reconcile(owner))),
            Effect.forkDetach,
            Effect.asVoid,
          );
        }),
      );

  const owners = sql<{ readonly owner_thread_id: string }>`
    SELECT DISTINCT owner_thread_id FROM owner_work_items
  `.pipe(
    Effect.map((rows) => rows.map((row) => row.owner_thread_id)),
    Effect.orElseSucceed(() => [] as ReadonlyArray<string>),
  );

  return {
    reconcile,
    reconcileAll: owners.pipe(
      Effect.flatMap((ids) => Effect.forEach(ids, reconcile, { discard: true })),
    ),
    /** Committed owner transitions: a completion is seen only after it is durable. */
    committed: Stream.runForEach(store.changes, reconcile),
    events: Stream.runForEach(engine.streamDomainEvents, (event) =>
      event.type === "run.updated" ||
      (event.type === "turn-item.updated" &&
        event.payload.type === "file_change" &&
        event.payload.status === "completed")
        ? reconcile(event.threadId)
        : Effect.void,
    ),
  };
});

/** Startup sweep, committed owner changes and run/file-change events; no timer drives it beyond a failed call's bounded retry. */
export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const hook = yield* make;
    yield* forkParked(hook.committed);
    yield* forkParked(hook.events);
    yield* forkParked(hook.reconcileAll);
  }),
);
