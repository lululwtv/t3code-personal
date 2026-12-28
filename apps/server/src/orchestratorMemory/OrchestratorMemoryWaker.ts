import {
  CommandId,
  MessageId,
  type OrchestratorMemoryEntry,
  ScheduledTaskId,
} from "@t3tools/contracts";
import { routineSpan } from "@t3tools/shared/observability";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as Memory from "./OrchestratorMemoryStore.ts";

function wakeText(entry: OrchestratorMemoryEntry) {
  if (entry.status === "parked") {
    return `Parked topic #${entry.seq} reminder: ${entry.subject}. Read its note with t3_memory_list. If still parked and due, remind the user. Wait for approval before starting work.`;
  }
  return [
    `Memory #${entry.seq} is due: ${entry.subject}`,
    entry.action && entry.action !== entry.subject && `Action: ${entry.action}`,
    entry.recipient && `Recipient: ${entry.recipient}`,
    entry.condition && `Condition: ${entry.condition}`,
    "Check the current entry and any condition now. If it is closed or rescheduled, stop.",
    "If it no longer applies, save it as superseded with evidence. Otherwise act within your existing authorization and save it as done with evidence only after completion.",
  ]
    .filter(Boolean)
    .join("\n");
}

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const store = yield* Memory.OrchestratorMemoryStore;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const scheduler = yield* Scheduler.Scheduler;
    const due = store.dueHint;

    const wake = Effect.fn("OrchestratorMemoryWaker.wake")(function* (
      entry: OrchestratorMemoryEntry,
    ) {
      const threadId = entry.ownerThreadId;
      const shell = yield* threads.getThreadShell(threadId);
      const revision = yield* store.claimWake(entry);
      if (revision === undefined) return;
      if (!shell || shell.deletedAt !== null)
        return yield* store.finishWake(entry.id, revision, "error:missing");
      if (shell.archivedAt !== null)
        return yield* store.finishWake(entry.id, revision, "error:archived");

      const key = `memory:${entry.id}:${revision}`;
      yield* threads
        .sendToThread({
          projectId: shell.projectId,
          threadId,
          commandId: CommandId.make(key),
          messageId: MessageId.make(key),
          scheduledTaskId: ScheduledTaskId.make(`memory:${entry.id}`),
          text: wakeText(entry),
          attachments: [],
          mode: "queue",
          createdBy: "agent",
          creationSource: "server",
        })
        .pipe(
          Effect.andThen(store.finishWake(entry.id, revision, "sent")),
          Effect.catchTags({
            ThreadManagementThreadArchivedError: () =>
              store.finishWake(entry.id, revision, "error:archived"),
          }),
        );
    });

    const sweep = Effect.fn("OrchestratorMemoryWaker.sweep", { attributes: routineSpan })(
      function* () {
        const now = yield* DateTime.now;
        const nowMs = DateTime.toEpochMillis(now);
        if (yield* due.isIdle(nowMs)) return;
        for (const entry of yield* store.openDue(DateTime.formatIso(now))) {
          yield* wake(entry).pipe(
            Effect.catch((error) =>
              Effect.logWarning("Memory wake failed", { id: entry.id, error: error._tag }),
            ),
          );
        }
        const version = yield* due.version;
        yield* due.record(version, yield* store.nextWakeAt(), nowMs);
      },
    );
    yield* scheduler.register("orchestrator-memory", sweep());
  }),
).pipe(Layer.provide(Memory.layer));
