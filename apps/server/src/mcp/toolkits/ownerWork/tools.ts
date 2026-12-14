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

const ItemId = Schema.String.annotate({ description: "id from t3_work_list" });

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
  Schema.Struct({ kind: Schema.Literal("pull_request"), url: Schema.String }),
]);

export const OwnerWorkToolkit = Toolkit.make(
  Tool.make("t3_work_list", {
    ...shared,
    description: "List this thread's open items, status and dependencies.",
    success: Schema.Struct({ open: Schema.Array(WorkItemView) }),
  })
    .annotate(Tool.Readonly, true)
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_completed", {
    ...shared,
    description:
      "Only the owner can complete its active item. Quote this run's tool, command or delegate output in evidence. Without a receipt for read-only work, set readOnly and repeat evidence verbatim in the final answer. Completion then waits for that answer. Only completion advances work. End this turn so the next ready item (started) gets its own turn.",
    parameters: Schema.Struct({
      itemId: ItemId,
      evidence: Schema.String.annotate({
        description: "Quote proving acceptance.",
      }),
      readOnly: Schema.optional(Schema.Boolean).annotate({
        description: "Read-only completion via final answer.",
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
      "Pause the active item until its delegate or approval resolves, or its watched PR head finishes checks or the PR closes. No other item starts until this one completes.",
    parameters: Schema.Struct({ itemId: ItemId, dependency: Dependency }),
    success: Transition,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
);
