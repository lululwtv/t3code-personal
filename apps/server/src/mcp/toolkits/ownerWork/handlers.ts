import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import {
  type DeliveryLoop,
  type DeliveryResult,
  requiredStep,
} from "../../../orchestration-v2/DeliveryLoop.ts";
import {
  deferredItemId,
  dependencyKey,
  isOpen,
  isDeferredWork,
  type OwnerWorkState,
  type WorkItem,
  type WorkResult,
  QUEUED_TITLE,
} from "../../../orchestration-v2/OwnerWork.ts";
import * as OwnerWorkLoop from "../../../orchestration-v2/OwnerWorkLoop.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { saveOutcome } from "../../../project/outcomeReport.ts";
import * as SqlClient from "effect/sql/SqlClient";
import { OwnerWorkToolkit } from "./tools.ts";

const REJECTIONS = {
  unauthorized: "Only the owning thread can change its work.",
  unknown_item: "No such work item on this thread; call `t3_work_list`.",
  not_active: "That item is not this thread's active item; call `t3_work_list`.",
  not_started: "Call `loop_start` for this item first.",
  wrong_stage: "Check the required step in `t3_work_list` before reporting.",
  loop_exists: "Loop already started. Omit maxRounds to read it.",
  loop_open: "Finish the delivery loop first. Check `t3_work_list`.",
  loop_unreadable: "Cannot read the saved loop. Ask the user to recover it.",
  invalid_max_rounds: "Set maxRounds to a non-negative safe integer.",
  missing_sha: "Provide a nonblank commit SHA.",
  unchanged_sha: "Submit a new commit SHA after fixing the failure.",
  stale_sha: "Use the current head SHA for publication and the SHA on main for CI.",
  missing_pr_url:
    "Report published with prUrl set to the HTTP or HTTPS pull request URL for this head.",
  unexpected_pr_url: "Direct delivery requires published without prUrl.",
  unexpected_merge: "Direct delivery skips merged. Report published after pushing to main.",
  pr_not_published: "Report published with prUrl before reporting merged.",
  unreviewed_sha: "Check the publishable SHA in `t3_work_list`.",
  missing_findings: "Check the required step in `t3_work_list`.",
  missing_evidence: "Completion needs evidence for the acceptance condition.",
  held: "That item is held by the user. Wait for the user to resume it.",
  closed: "That item was cancelled or superseded. Check open items in `t3_work_list`.",
  pending_approval: "Wait for the pending approval to be answered before completing this item.",
  queue_changed: "The queue changed. Reload it and try again.",
  not_delivered: "That item's turn has not been delivered to this thread yet.",
  wrong_run:
    "Complete this item from its delivered turn or a later running turn in the same chat. Check `t3_work_list`.",
  unverified_evidence:
    "You must quote output from this run's successful tool, command or delegate result (at least 8 consecutive characters). For short output, use $ followed by a space and the exact recorded command, then a newline and its complete output, e.g. `$ sh check\nstart\nend`. Do not rerun finished work. For read-only work, pass `readOnly: true` and quote the evidence in your final answer.",
} as const;

// A queued item's body stays opaque until it starts.
const visible = (item: WorkItem) => item.revision > 0 || isDeferredWork(item);

const loopSummary = (loop: DeliveryLoop, step: string = requiredStep(loop)) => ({
  deliveryMode: loop.deliveryMode,
  ...(loop.prUrl && { prUrl: loop.prUrl }),
  publishedSha: loop.publishedSha,
  stage: loop.stage,
  round: loop.round,
  headSha: loop.headSha,
  requiredStep: step,
});

const itemView = (item: WorkItem) => ({
  id: item.id,
  title: visible(item) ? item.title : QUEUED_TITLE,
  status: item.status,
  waitsOn: item.dependency ? dependencyKey(item.dependency) : null,
  ...(item.loop && { loop: loopSummary(item.loop) }),
  ...(item.loopUnreadable && { loop: { unreadable: true as const } }),
});

const compactItem = (item: WorkItem) => ({ ...itemView(item), seq: item.seq });

const openItems = (state: OwnerWorkState) =>
  state.items
    .filter((item) => isOpen(item) || item.status === "stalled")
    .toSorted((a, b) => a.seq - b.seq);

const open = (state: OwnerWorkState) =>
  openItems(state).map((item) => ({
    ...itemView(item),
    nextStep: visible(item) ? item.nextStep : "",
  }));

/** The owner is always the authenticated calling thread, never an ID the model supplies. */
const ownerCall = Effect.fn("ownerCall")(function* <A>(
  handle: (
    loop: OwnerWorkLoop.OwnerWorkLoop["Service"],
    callerThreadId: McpInvocationContext.McpThreadCaller["threadId"],
  ) => Effect.Effect<A, OwnerWorkLoop.OwnerWorkLoopError>,
) {
  const scope = yield* McpInvocationContext.McpInvocationContext;
  const caller = yield* McpInvocationContext.requireThreadScope(scope, "Owner work");
  if (caller.thread.subagent === true) {
    return yield* new OrchestratorMcpFailure({
      code: "invalid_request",
      message: "A delegated task reports through its parent, not owner work.",
    });
  }
  const loop = yield* Effect.serviceOption(OwnerWorkLoop.OwnerWorkLoop);
  if (Option.isNone(loop)) {
    return yield* new OrchestratorMcpFailure({
      code: "orchestration_error",
      message: "Owner work is unavailable here.",
    });
  }
  return yield* handle(loop.value, caller.thread.threadId).pipe(
    Effect.mapError(
      (error) =>
        new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
    ),
  );
});

const rejected = (result: Extract<WorkResult | DeliveryResult, { ok: false }>) => {
  const message =
    "requiredStep" in result && typeof result.requiredStep === "string"
      ? `Delivery loop is not done. Next: ${result.requiredStep}`
      : REJECTIONS[result.reason];
  return Effect.fail(new OrchestratorMcpFailure({ code: "invalid_request", message }));
};

const loopResult = (result: DeliveryResult) =>
  result.ok
    ? Effect.succeed({
        ...loopSummary(result.loop, result.requiredStep),
        fixRounds: result.loop.fixRounds,
        maxRounds: result.loop.maxRounds,
      })
    : rejected(result);

const compactTransition = Effect.fn("compactTransition")(function* (
  result: WorkResult,
  itemId: string | undefined,
) {
  if (!result.ok) return yield* rejected(result);
  const counts = { open: 0, blocked: 0, queued: 0 };
  let changed: WorkItem | undefined;
  let started: WorkItem | undefined;
  for (const item of result.state.items) {
    if (item.id === itemId) changed = item;
    if (item.id === result.next?.itemId) started = item;
    if (isOpen(item)) counts.open++;
    if (item.status === "blocked") counts.blocked++;
    if (item.status === "ready") counts.queued++;
  }
  if (!changed || (result.next && !started)) {
    return yield* rejected({ ok: false, reason: "unknown_item" });
  }
  return {
    changed: compactItem(changed),
    started: started ? compactItem(started) : null,
    duplicate: result.duplicate,
    counts,
  };
});

export const layer = McpToolAccess.toLayer(OwnerWorkToolkit, {
  report_outcome: McpToolAccess.actsAsCaller(({ status, summary }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const sql = yield* Effect.serviceOption(SqlClient.SqlClient);
      if (
        !scope.thread ||
        !scope.outcomeRunId ||
        Option.isNone(sql) ||
        !summary.trim() ||
        summary.length > 600 ||
        /[\r\n\u2028\u2029]/u.test(summary)
      )
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Needs a watched task run and one line of 1–600 characters.",
        });
      yield* saveOutcome(scope.thread.threadId, scope.outcomeRunId, status, summary.trim()).pipe(
        Effect.provideService(SqlClient.SqlClient, sql.value),
        Effect.mapError(
          () =>
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: "Could not save outcome.",
            }),
        ),
      );
      return true;
    }),
  ),
  notice_delivered: McpToolAccess.actsAsCaller(({ noticeId, ts }) =>
    ownerCall((loop, caller) => loop.finishNotice(caller, noticeId, { ts })).pipe(
      Effect.map((recorded) => ({ recorded })),
    ),
  ),
  notice_refused: McpToolAccess.actsAsCaller(({ noticeId, reason }) =>
    ownerCall((loop, caller) => loop.finishNotice(caller, noticeId, { reason })).pipe(
      Effect.map((recorded) => ({ recorded })),
    ),
  ),
  t3_work_list: McpToolAccess.readsAsCaller(({ compact }) =>
    ownerCall((loop, threadId) => loop.list(threadId)).pipe(
      Effect.map((state) => ({ open: compact ? openItems(state).map(compactItem) : open(state) })),
    ),
  ),
  loop_start: McpToolAccess.actsAsCaller((input) =>
    ownerCall((loop, callerThreadId) => loop.startLoop({ ...input, callerThreadId })).pipe(
      Effect.flatMap(loopResult),
    ),
  ),
  loop_report: McpToolAccess.actsAsCaller(({ itemId, event }) =>
    ownerCall((loop, callerThreadId) => loop.reportLoop({ callerThreadId, itemId, event })).pipe(
      Effect.flatMap(loopResult),
    ),
  ),
  task_completed: McpToolAccess.actsAsCaller(({ itemId, evidence, readOnly }) =>
    ownerCall((loop, callerThreadId) =>
      loop.complete({ callerThreadId, itemId, evidence, ...(readOnly === true && { readOnly }) }),
    ).pipe(Effect.flatMap((result) => compactTransition(result, itemId))),
  ),
  task_blocked: McpToolAccess.actsAsCaller(({ itemId, task, dependency }) =>
    ownerCall((loop, callerThreadId) =>
      loop
        .block({
          callerThreadId,
          ...(itemId === undefined ? {} : { itemId }),
          ...(task === undefined ? {} : { task }),
          dependency,
        })
        .pipe(
          Effect.map((result) => ({
            result,
            id:
              result.ok && result.blockedItemId
                ? result.blockedItemId
                : task
                  ? deferredItemId(callerThreadId, task.key)
                  : itemId,
          })),
        ),
    ).pipe(Effect.flatMap(({ result, id }) => compactTransition(result, id))),
  ),
});
