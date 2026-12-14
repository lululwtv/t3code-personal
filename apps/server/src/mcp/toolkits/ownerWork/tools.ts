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

const ItemId = Schema.String;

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
    description: "List open work.",
    success: Schema.Struct({ open: Schema.Array(WorkItemView) }),
  })
    .annotate(Tool.Readonly, true)
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_completed", {
    ...shared,
    description:
      "Owner only. Quote this run's tool output. If read-only without receipts, set readOnly and repeat evidence verbatim in final answer. End turn for next item.",
    parameters: Schema.Struct({
      itemId: ItemId,
      evidence: Schema.String,
      readOnly: Schema.optional(Schema.Boolean),
    }),
    success: Transition,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_blocked", {
    ...shared,
    description:
      "Pause itemId or task (stable key). Watched PRs: pull_request for checks/closure, pull_request_merge for merge. Other work can proceed.",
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
