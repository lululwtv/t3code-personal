import {
  MessageId,
  type OrchestrationV2Run,
  type RunId,
  OrchestratorMcpFailure,
  type OrchestratorMemoryError,
} from "@t3tools/contracts";
import { isOrchestratorThread } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";
import { OrchestratorMemoryStore } from "../../../orchestratorMemory/OrchestratorMemoryStore.ts";
import { isNonRequest } from "../../../orchestratorMemory/requestIntent.ts";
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
      let sourceRunId: RunId | undefined = runId;
      let sourceMessageId: MessageId | undefined;
      const visited = new Set<RunId>();
      while (sourceRunId && !visited.has(sourceRunId)) {
        visited.add(sourceRunId);
        const records: Pick<
          Effect.Success<ReturnType<typeof threads.getThreadRecords>>,
          "runs" | "turnItems"
        > = yield* threads
          .getThreadRecords(threadId, ["runs", "turnItems"], {
            runIds: [sourceRunId],
            turnItemRunIds: [sourceRunId],
            turnItemTypes: ["user_message"],
          })
          .pipe(Effect.mapError(unavailable));
        const { runs, turnItems } = records;
        const steer = turnItems.findLast(
          (item) => item.type === "user_message" && item.steerDelivered,
        );
        if (steer?.type === "user_message") {
          sourceMessageId = steer.messageId;
          break;
        }
        const run: OrchestrationV2Run | undefined = runs.find((run) => run.id === sourceRunId);
        sourceRunId =
          run?.manualContinuationOfRunId ??
          run?.restartContinuationOfRunId ??
          run?.usageLimitContinuationOfRunId;
        if (!sourceRunId) sourceMessageId = run?.userMessageId;
      }
      if (!sourceMessageId) return yield* unavailable();
      if (input.seq === undefined && (input.kind === undefined || input.kind === "request")) {
        const source = (yield* threads
          .getMessagesById(threadId, [sourceMessageId])
          .pipe(Effect.mapError(unavailable))).get(sourceMessageId);
        if (source && isNonRequest(source.text)) {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message: "Questions and acknowledgments are not requested work.",
          });
        }
      }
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
    Effect.fn("Memory.list")(function* ({ query, status, seq }) {
      const { store, threadId } = yield* owner();
      const entries = yield* store
        .list(threadId, {
          ...(query && { query }),
          ...(status && { statuses: [status] }),
        })
        .pipe(Effect.mapError(failure));
      return {
        entries: entries
          .filter((entry) => seq === undefined || entry.seq === seq)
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
              note,
            }) => ({
              ...(note && (status === "parked" || seq !== undefined || query) && { note }),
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
