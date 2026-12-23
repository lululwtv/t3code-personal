import {
  isProviderNativeSubagentThread,
  type OrchestrationV2AppThread,
  type OrchestrationV2Run,
  type ServerSettings,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export const outcomeInstruction =
  "Call report_outcome once, last before the final answer, using unfinished unless the requested result is confirmed working.";

export function watchesOutcome(
  settings: ServerSettings,
  thread: Pick<
    OrchestrationV2AppThread,
    "id" | "projectId" | "lineage" | "creationSource" | "delegatedFrom" | "workflowRun"
  >,
  run: Pick<OrchestrationV2Run, "ordinal" | "delegatedTaskId">,
) {
  const target = settings.projectMainThreadIds[thread.projectId];
  return (
    !!target &&
    thread.id !== settings.globalMainThreadId &&
    !Object.values(settings.projectMainThreadIds).includes(thread.id) &&
    !thread.lineage.sideChat &&
    !thread.lineage.workflowStep &&
    !thread.workflowRun &&
    !thread.delegatedFrom &&
    !isProviderNativeSubagentThread(thread) &&
    !run.delegatedTaskId &&
    (thread.lineage.relationshipToParent !== "subagent" ||
      (thread.lineage.parentThreadId === target && run.ordinal !== 1))
  );
}

export const saveOutcome = Effect.fn("saveOutcome")(function* (
  threadId: ThreadId,
  runId: RunId,
  status: string,
  summary: string,
) {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`INSERT INTO project_outcome_reports VALUES (${threadId},${runId},${status},${summary})
 ON CONFLICT(thread_id,run_id) DO UPDATE SET status=excluded.status,summary=excluded.summary`;
});
