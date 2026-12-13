import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const shared = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
};

const ItemId = Schema.String.annotate({ description: "The work item's `id` from `t3_work_list`." });

const WorkItemView = Schema.Struct({
  id: Schema.String,
  title: Schema.String,
  nextStep: Schema.String,
  status: Schema.String,
  waitsOn: Schema.NullOr(Schema.String),
});

const Transition = Schema.Struct({
  duplicate: Schema.Boolean,
  started: Schema.NullOr(Schema.String),
  open: Schema.Array(WorkItemView),
});

const Dependency = Schema.Union([
  Schema.Struct({ kind: Schema.Literal("task"), taskId: Schema.String }),
  Schema.Struct({ kind: Schema.Literal("approval"), requestId: Schema.String }),
  Schema.Struct({
    kind: Schema.Literals(["pull_request", "pull_request_merge"]),
    url: Schema.String,
  }),
]);

export const OwnerWorkToolkit = Toolkit.make(
  Tool.make("t3_work_list", {
    ...shared,
    description: "List this thread's open owner work items, their state and what each waits on.",
    success: Schema.Struct({ open: Schema.Array(WorkItemView) }),
  })
    .annotate(Tool.Readonly, true)
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_completed", {
    ...shared,
    description:
      "Mark this thread's active work item done. `evidence` must quote output from this run's own tool, command or delegate results (merged PR head, passing check, fixture result). For read-only work with no such receipt, set `readOnly` and repeat the evidence verbatim in your final answer: the item completes only when that answer settles. The next ready item's held message is then delivered as its own turn after this one: `started` names it; finish this turn rather than starting it inline. Only the owning thread can call this.",
    parameters: Schema.Struct({
      itemId: ItemId,
      evidence: Schema.String.annotate({
        description: "Text quoted from this run's receipts that proves the acceptance condition.",
      }),
      readOnly: Schema.optional(Schema.Boolean).annotate({
        description: "Read-only work: complete when this run's final answer contains `evidence`.",
      }),
    }),
    success: Transition,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_blocked", {
    ...shared,
    description:
      "Save dependent work until the matching native event. Pass an existing itemId or a new task with a stable key, title and next step. Choose pull_request_merge for a watched PR that must merge, or pull_request for checks settling on its current head or the PR ending. Independent work can continue.",
    parameters: Schema.Struct({
      itemId: Schema.optional(ItemId),
      task: Schema.optional(
        Schema.Struct({
          key: Schema.NonEmptyString,
          title: Schema.NonEmptyString,
          nextStep: Schema.NonEmptyString,
        }),
      ),
      dependency: Dependency,
    }),
    success: Transition,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
);
