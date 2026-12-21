import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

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
import { OwnerWorkToolkit } from "./tools.ts";

const REJECTIONS = {
  unauthorized: "Only the owning thread can change its work.",
  unknown_item: "No such work item on this thread; call `t3_work_list`.",
  not_active: "That item is not this thread's active item; call `t3_work_list`.",
  loop_open: "Finish the delivery loop first. Check `t3_work_list`.",
  missing_evidence: "Completion needs evidence for the acceptance condition.",
  held: "That item is held by the user.",
  queue_changed: "The queue changed. Reload it and try again.",
  not_delivered: "That item's turn has not been delivered to this thread yet.",
  wrong_run:
    "Only the owning thread can complete this item during its delivered turn or a later run. Please call `t3_work_list`.",
  unverified_evidence:
    "The evidence must quote output from this run's own tool, command or delegate results. For read-only work, pass `readOnly: true` and quote the evidence in your final answer.",
} as const;

// A queued item's body stays opaque until it starts.
const visible = (item: WorkItem) => item.revision > 0 || isDeferredWork(item);

const itemView = (item: WorkItem) => ({
  id: item.id,
  title: visible(item) ? item.title : QUEUED_TITLE,
  status: item.status,
  waitsOn: item.dependency ? dependencyKey(item.dependency) : null,
});

const compactItem = (item: WorkItem) => ({ ...itemView(item), seq: item.seq });

const openItems = (state: OwnerWorkState) =>
  state.items.filter(isOpen).toSorted((a, b) => a.seq - b.seq);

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

const rejected = (reason: keyof typeof REJECTIONS) =>
  Effect.fail(new OrchestratorMcpFailure({ code: "invalid_request", message: REJECTIONS[reason] }));

const compactTransition = Effect.fn("compactTransition")(function* (
  result: WorkResult,
  itemId: string | undefined,
) {
  if (!result.ok) return yield* rejected(result.reason);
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
  if (!changed || (result.next && !started)) return yield* rejected("unknown_item");
  return {
    changed: compactItem(changed),
    started: started ? compactItem(started) : null,
    duplicate: result.duplicate,
    counts,
  };
});

export const layer = McpToolAccess.toLayer(OwnerWorkToolkit, {
  t3_work_list: McpToolAccess.readsAsCaller(({ compact }) =>
    ownerCall((loop, threadId) => loop.list(threadId)).pipe(
      Effect.map((state) => ({ open: compact ? openItems(state).map(compactItem) : open(state) })),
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
            id: task ? deferredItemId(callerThreadId, task.key) : itemId,
          })),
        ),
    ).pipe(Effect.flatMap(({ result, id }) => compactTransition(result, id))),
  ),
});
