import {
  MessageId,
  OrchestratorMcpFailure,
  type OrchestratorMemoryError,
} from "@t3tools/contracts";
import { isOrchestratorThread } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import { OrchestratorMemoryStore } from "../../../orchestratorMemory/OrchestratorMemoryStore.ts";
import type { PersistenceSqlError } from "../../../persistence/Errors.ts";
import { ServerSettingsService } from "../../../serverSettings.ts";
import * as Invocation from "../../McpInvocationContext.ts";
import * as Access from "../../McpToolAccess.ts";
import { assertLiveCaller, readCaller, unavailable } from "../../threadAccess.ts";
import { MemoryToolkit } from "./tools.ts";

const owner = Effect.fn("Memory.owner")(function* () {
  const context = yield* readCaller();
  const { thread } = yield* Invocation.requireThreadScope(context.scope, "Memory");
  const settings = yield* ServerSettingsService;
  const enabled = yield* settings.getSettings.pipe(
    Effect.map((value) => isOrchestratorThread(value, thread.threadId)),
    Effect.orElseSucceed(() => false),
  );
  if (thread.subagent || !enabled || !context.caller) {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: "Only orchestrators can use memory.",
    });
  }
  yield* assertLiveCaller(context);
  return {
    threadId: thread.threadId,
    runId: context.caller.activeRunId,
    threads: context.threads,
    store: yield* OrchestratorMemoryStore,
  };
});

const failure = (error: OrchestratorMemoryError | PersistenceSqlError) =>
  new OrchestratorMcpFailure({
    code: error._tag === "OrchestratorMemoryError" ? "invalid_request" : "orchestration_error",
    message: error.message,
  });

export const layer = Access.toLayer(MemoryToolkit, {
  t3_memory_save: Access.writes(
    Effect.fn("Memory.save")(function* (input) {
      const { threadId, runId, threads, store } = yield* owner();
      if (!runId) return yield* unavailable();
      const { runs, turnItems } = yield* threads
        .getThreadRecords(threadId, ["runs", "turnItems"], {
          runIds: [runId],
          turnItemRunIds: [runId],
          turnItemTypes: ["user_message"],
        })
        .pipe(Effect.mapError(unavailable));
      const steer = turnItems.findLast(
        (item) => item.type === "user_message" && item.steerDelivered,
      );
      const sourceMessageId =
        steer?.type === "user_message"
          ? steer.messageId
          : runs.find((run) => run.id === runId)?.userMessageId;
      if (!sourceMessageId) return yield* unavailable();
      let citedUserMessageId: MessageId | undefined;
      if (input.status === "cancelled" && input.evidence) {
        const id = MessageId.make(input.evidence.ref);
        const message = (yield* threads
          .getMessagesById(threadId, [id])
          .pipe(Effect.mapError(unavailable))).get(id);
        if (message?.createdBy === "user" && message.role === "user") citedUserMessageId = id;
      }
      const { seq, status, subject } = yield* store
        .save({
          ...input,
          ownerThreadId: threadId,
          sourceMessageId,
          actor: "agent",
          ...(citedUserMessageId && { citedUserMessageId }),
        })
        .pipe(Effect.mapError(failure));
      return { seq, status, subject };
    }),
  ),
  t3_memory_list: Access.reads(
    Effect.fn("Memory.list")(function* ({ query, status }) {
      const { store, threadId } = yield* owner();
      const entries = yield* store
        .list(threadId, {
          ...(query && { query }),
          ...(status && { statuses: [status] }),
        })
        .pipe(Effect.mapError(failure));
      return {
        entries: entries
          .slice(-20)
          .reverse()
          .map(
            ({
              seq,
              status,
              subject,
              action,
              project,
              recipient,
              dueAt,
              condition,
              statusReason,
              evidence,
            }) => ({
              seq,
              status,
              subject,
              action,
              project,
              recipient,
              dueAt,
              condition,
              statusReason,
              evidence,
            }),
          ),
      };
    }),
  ),
});
