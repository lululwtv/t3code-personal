import type { OrchestrationV2ConversationMessage } from "@t3tools/contracts";
import { isOrchestratorThread } from "@t3tools/shared/model";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Option from "effect/Option";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Memory from "./OrchestratorMemoryStore.ts";
import { isNonRequest } from "./requestIntent.ts";

function isUserSubmission(message: OrchestrationV2ConversationMessage) {
  return (
    message.role === "user" &&
    message.createdBy === "user" &&
    (message.creationSource === "web" || message.creationSource === "mobile") &&
    !message.senderThreadId &&
    !message.linkedSender &&
    !message.scheduledTaskId &&
    !message.notification &&
    !message.delegatedCompletion &&
    !message.context?.guest &&
    !message.idleCompaction &&
    !message.workflowScript &&
    DateTime.toEpochMillis(message.createdAt) === DateTime.toEpochMillis(message.updatedAt)
  );
}

const make = Effect.gen(function* () {
  const events = yield* EventStore.EventStoreV2;
  const memory = yield* Memory.OrchestratorMemoryStore;
  const sql = yield* SqlClient.SqlClient;
  // Persistence-only clients (such as the project CLI) have no orchestrator roles.
  const roles = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  if (Option.isNone(roles)) return events;
  const settings = roles.value;

  const capture = Effect.fn("RequestCapture.capture")(function* (
    message: OrchestrationV2ConversationMessage,
  ) {
    const ownerThreadId = message.threadId;
    const text = message.text.trim();
    if (/^(?:\/|!work(?:\s|$))/iu.test(text) || isNonRequest(text)) return;
    if (!isOrchestratorThread(yield* settings.getSettings, ownerThreadId)) return;

    const replacement = /^(?:replace|change|revise|supersede) (?:request )?#(\d+)\b/iu.exec(text);
    const older = replacement
      ? yield* memory.list(ownerThreadId, { statuses: ["requested", "in_progress"] })
      : [];
    const request = yield* memory.captureRequest({
      ownerThreadId,
      sourceMessageId: message.id,
      subject:
        text
          .replace(/\s+/gu, " ")
          .slice(0, 160)
          .replace(/[\uD800-\uDBFF]$/u, "")
          .trimEnd() || "Attachment",
    });
    if (!older.length || older.some((entry) => entry.id === request.id)) return;
    if (request.status !== "requested" || request.createdBy !== "system") return;

    const clock = yield* Clock.Clock;
    for (const entry of older) {
      if (entry.seq !== Number(replacement?.[1])) continue;
      const answered = yield* sql`
        SELECT 1 FROM orchestration_v2_projection_messages
        WHERE thread_id = ${ownerThreadId} AND role = 'assistant' AND streaming = 0
          AND created_at >= ${entry.createdAt} LIMIT 1
      `;
      if (answered.length) continue;
      if (entry.seq >= request.seq || entry.steeredAt === entry.updatedAt) continue;
      // The store advances updatedAt by at least 1 ms. Stamp both fields together so a
      // later save is distinguishable from the annotation itself, even after a restart.
      const time = Math.max(Date.parse(request.createdAt), Date.parse(entry.updatedAt) + 1);
      const steeredAt = DateTime.formatIso(DateTime.makeUnsafe(time));
      const stampClock: Clock.Clock = Object.create(clock, {
        currentTimeMillis: { value: Effect.succeed(time) },
        currentTimeMillisUnsafe: { value: () => time },
      });
      yield* memory
        .annotateSteer({
          ownerThreadId,
          seq: entry.seq,
          expectedUpdatedAt: entry.updatedAt,
          steeredToSeq: request.seq,
          steeredAt,
          statusReason: `steered to #${request.seq} on ${steeredAt.slice(0, 10)}`,
        })
        .pipe(
          Effect.provideService(Clock.Clock, stampClock),
          Effect.catchCause((cause) =>
            Effect.logWarning("Memory steering failed", { ownerThreadId, seq: entry.seq, cause }),
          ),
        );
    }
  });

  // EventSink appends inside the transaction for projections and receipts. Keep the
  // existing append span on the hot path and capture before providers can save.
  return EventStore.EventStoreV2.of({
    ...events,
    append: Effect.fnUntraced(function* (input) {
      const stored = yield* events.append(input);
      for (const { event } of stored) {
        if (event.type !== "message.updated" || !isUserSubmission(event.payload)) continue;
        yield* capture(event.payload).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Memory capture failed", { threadId: event.threadId, cause }),
          ),
        );
      }
      return stored;
    }),
  });
});

export const layer = Layer.effect(EventStore.EventStoreV2, make).pipe(
  Layer.provide(Layer.merge(EventStore.layerFromOrchestrationEventStore, Memory.layer)),
);
