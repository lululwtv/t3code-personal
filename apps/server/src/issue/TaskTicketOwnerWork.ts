/**
 * Owner work → task tickets. Only a user-authenticated item with a leading `!ticket` line files a
 * ticket; it closes only on the item's accepted completion, never on cancel or stop.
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

export interface TicketActions {
  readonly starts: ReadonlyArray<TaskTicketLifecycle.TaskStartedEvent>;
  readonly completions: ReadonlyArray<{
    readonly itemId: string;
    readonly runId: string;
    readonly transitionId: string;
  }>;
}

/** What durable owner state asks of the tracker now; repeated calls ask the same. */
export const ticketActions = (state: OwnerWorkState, projectId: ProjectId): TicketActions => {
  const starts: Array<TaskTicketLifecycle.TaskStartedEvent> = [];
  const completions: Array<TicketActions["completions"][number]> = [];
  for (const item of state.items) {
    const request = ticketRequest(item);
    if (request === null || item.revision === 0 || isWithdrawn(state, item)) continue;
    starts.push({
      projectId,
      itemId: item.id,
      title: request.title,
      // Never the prompt: the item's body stays in the chat it was sent to.
      body: `Tracked by T3 Code for owner work item ${item.id}.`,
    });
    const accepted = acceptedCompletion(state, item.id);
    if (accepted !== null)
      completions.push({
        itemId: item.id,
        runId: accepted.runId,
        transitionId: `${accepted.dispatchId}:${accepted.runId}`,
      });
  }
  return { starts, completions };
};

const RETRY_LIMIT = 5;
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

  const acceptedAt = (owner: ThreadId, runId: string) =>
    projections.getRun(owner, runId as RunId).pipe(
      Effect.map((run) => run?.completedAt ?? null),
      Effect.orElseSucceed(() => null),
      Effect.flatMap((completed) =>
        completed === null ? DateTime.now : Effect.succeed(completed),
      ),
      Effect.map(DateTime.formatIso),
    );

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

  /** Returns whether anything failed and should be retried. */
  const reconcileOnce = Effect.fn("TaskTicketOwnerWork.reconcile")(function* (owner: string) {
    const threadId = ThreadId.make(owner);
    const shell = yield* engine.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null));
    if (shell === null || shell.deletedAt !== null) return false;
    const state = yield* store.load(owner);
    const projectId = ProjectId.make(shell.projectId);
    const actions = ticketActions(state, projectId);
    let failed = false;
    for (const start of actions.starts) {
      const key = `start:${start.itemId}`;
      if (settled.has(key)) continue;
      if (startSettled(yield* stored(projectId, start.itemId))) {
        settled.add(key);
        continue;
      }
      const result = yield* tickets.taskStarted(start);
      if (result.status === "failed") failed = true;
      else settled.add(key);
    }
    for (const completion of actions.completions) {
      const key = `complete:${completion.itemId}`;
      if (settled.has(key)) continue;
      if (completionSettled(yield* stored(projectId, completion.itemId))) {
        settled.add(key);
        continue;
      }
      const verified = TaskTicketLifecycle.verifiedCompletionFromTransition({
        projectId,
        itemId: completion.itemId,
        transitionId: completion.transitionId,
        to: "completed",
        accepted: true,
        acceptedAt: yield* acceptedAt(threadId, completion.runId),
      });
      if (Option.isNone(verified)) continue;
      const result = yield* tickets.taskCompleted(verified.value);
      if (result.status === "failed") failed = true;
      else settled.add(key);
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
    SELECT DISTINCT owner_thread_id FROM owner_work_items WHERE source_sender = 'user'
  `.pipe(
    Effect.map((rows) => rows.map((row) => row.owner_thread_id)),
    Effect.orElseSucceed(() => [] as ReadonlyArray<string>),
  );

  return {
    reconcile,
    reconcileAll: owners.pipe(
      Effect.flatMap((ids) => Effect.forEach(ids, reconcile, { discard: true })),
    ),
    events: Stream.runForEach(engine.streamDomainEvents, (event) =>
      event.type === "run.updated" ? reconcile(event.payload.threadId) : Effect.void,
    ),
  };
});

/** Startup sweep plus run events; no timer drives it beyond a failed call's bounded retry. */
export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const hook = yield* make;
    yield* forkParked(hook.events);
    yield* forkParked(hook.reconcileAll);
  }),
);
