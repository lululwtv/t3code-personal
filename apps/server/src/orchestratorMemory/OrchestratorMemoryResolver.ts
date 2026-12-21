import { type OrchestratorMemoryEntry, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Queue from "effect/Queue";
import * as Schedule from "effect/Schedule";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import {
  acceptedCompletion,
  dependencyKey,
  isWithdrawn,
  type OwnerWorkState,
  type WorkItem,
} from "../orchestration-v2/OwnerWork.ts";
import * as OwnerWorkStore from "../orchestration-v2/OwnerWorkStore.ts";
import { forkParked } from "../serverActivation.ts";
import * as Memory from "./OrchestratorMemoryStore.ts";

const trimmed = (text: string, limit: number) => text.trim().slice(0, limit).trimEnd();

function updateFor(
  entry: OrchestratorMemoryEntry,
  state: OwnerWorkState,
  item: WorkItem | undefined,
  completedTasks: ReadonlySet<string>,
): Memory.SaveInput | undefined {
  const target = {
    ownerThreadId: entry.ownerThreadId,
    seq: entry.seq,
    expectedUpdatedAt: entry.updatedAt,
    actor: "system" as const,
  };
  if (item) {
    if (item.status === "cancelled" || item.status === "superseded") {
      if (isWithdrawn(state, item)) return;
      return {
        ...target,
        actor: "user",
        status: item.status,
        statusReason: `work item #${item.seq} ${item.status} by user`,
        evidence: { kind: "task", ref: item.id },
      };
    }
    if (item.loop?.stage === "done" && item.loop.publishedSha?.trim()) {
      const note = trimmed(item.loop.ci?.url ?? "", 400);
      return {
        ...target,
        status: "done",
        statusReason: null,
        evidence: { kind: "sha", ref: item.loop.publishedSha.trim(), ...(note && { note }) },
      };
    }
    if (item.status === "completed") {
      const proof = acceptedCompletion(state, item.id);
      if (proof?.evidence.trim()) {
        return {
          ...target,
          status: "done",
          statusReason: null,
          evidence: {
            kind: proof.proof === "receipt" ? "receipt" : "task",
            ref: item.id,
            note: trimmed(proof.evidence, 400),
          },
        };
      }
    }
  }
  let reason;
  if (item?.status === "blocked" || item?.status === "paused") {
    reason =
      item.dependency && item.status === "blocked"
        ? `blocked on ${dependencyKey(item.dependency)}`
        : `work item #${item.seq} ${item.status}`;
  } else if (entry.links.taskId && completedTasks.has(entry.links.taskId)) {
    reason = `task ${trimmed(entry.links.taskId, 217)} completed; verify`;
  }
  if (reason) {
    const statusReason = trimmed(reason, 240);
    if (entry.status !== "in_progress" || entry.statusReason !== statusReason) {
      return { ...target, status: "in_progress", statusReason };
    }
  }
}

const make = Effect.gen(function* () {
  const work = yield* OwnerWorkStore.OwnerWorkStore;
  const memory = yield* Memory.OrchestratorMemoryStore;
  const events = yield* EventSink.EventSinkV2;
  const sql = yield* SqlClient.SqlClient;

  const reconcile = Effect.fn("OrchestratorMemoryResolver.reconcile")(function* (owner: ThreadId) {
    const entries = yield* memory.list(owner, {
      statuses: ["requested", "in_progress", "deferred"],
    });
    if (!entries.length) return;
    const state = yield* work.load(owner);
    const byId = new Map(state.items.map((item) => [item.id, item]));
    const bySource = new Map(state.items.map((item) => [item.source?.messageId, item]));
    const taskIds = entries.flatMap((entry) => (entry.links.taskId ? [entry.links.taskId] : []));
    const tasks =
      taskIds.length === 0
        ? []
        : yield* sql<{ subagent_id: string }>`
      SELECT subagent_id FROM orchestration_v2_projection_subagents
      WHERE thread_id = ${owner} AND origin = 'app_owned' AND status = 'completed'
      AND ${sql.in("subagent_id", taskIds)}`;
    const completed = new Set(tasks.map((row) => row.subagent_id));
    for (const entry of entries) {
      const item = entry.links.workItemId
        ? byId.get(entry.links.workItemId)
        : entry.sourceMessageId
          ? bySource.get(entry.sourceMessageId)
          : undefined;
      const update = updateFor(entry, state, item, completed);
      if (update) {
        yield* memory
          .save(update)
          .pipe(
            Effect.catch((error) =>
              Effect.logWarning("Memory resolution skipped", {
                owner,
                seq: entry.seq,
                error: error._tag,
              }),
            ),
          );
      }
    }
  });

  const watch = Effect.gen(function* () {
    // Subscribe before the startup scan. Memory changes also cover links saved after completion.
    const pending = yield* Queue.unbounded<string>();
    const enqueue = (owner: string) => Queue.offer(pending, owner);
    yield* Stream.runForEach(work.changes, enqueue).pipe(
      Effect.forkScoped({ startImmediately: true }),
    );
    const changes = yield* PubSub.subscribe(memory.changes);
    const afterSequence = yield* events.latestSequence();
    const delegates = events.stream({ afterSequence, eventType: "subagent.updated" }).pipe(
      Stream.filter(
        ({ event }) => event.type === "subagent.updated" && event.payload.status === "completed",
      ),
      Stream.map(({ event }) => event.threadId),
    );
    const owners = yield* sql<{ owner_thread_id: string }>`
      SELECT DISTINCT owner_thread_id FROM orchestrator_memory
      WHERE status IN ('requested', 'in_progress', 'deferred')`;
    yield* Queue.offerAll(
      pending,
      owners.map((row) => row.owner_thread_id),
    );
    yield* Stream.fromQueue(pending).pipe(
      Stream.merge(Stream.fromSubscription(changes)),
      Stream.merge(delegates),
      Stream.runForEachArray((batch) =>
        Effect.forEach(new Set(batch), (owner) =>
          reconcile(ThreadId.make(owner)).pipe(
            Effect.catch((error) =>
              Effect.logWarning("Memory reconciliation failed", { owner, error: error._tag }),
            ),
          ),
        ),
      ),
    );
  });
  yield* forkParked(
    Effect.scoped(watch).pipe(
      Effect.tapError(() => Effect.logWarning("Restarting memory resolver")),
      Effect.retry(Schedule.spaced("1 second")),
    ),
  );
});

export const layer = Layer.effectDiscard(make);
