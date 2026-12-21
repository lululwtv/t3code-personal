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

const itemFields = {
  id: Schema.String,
  title: Schema.String,
  status: Schema.String,
  waitsOn: Schema.NullOr(Schema.String),
};

const WorkItemView = Schema.Struct({ ...itemFields, nextStep: Schema.String });
const CompactItem = Schema.Struct({ ...itemFields, seq: Schema.Number });

export const Transition = Schema.Struct({
  duplicate: Schema.Boolean,
  started: Schema.NullOr(Schema.String),
  open: Schema.Array(WorkItemView),
});

const CompactTransition = Schema.Struct({
  duplicate: Schema.Boolean,
  changed: CompactItem,
  started: Schema.NullOr(CompactItem),
  counts: Schema.Struct({ open: Schema.Number, blocked: Schema.Number, queued: Schema.Number }),
});

const Dependency = Schema.Union([
  Schema.Struct({ kind: Schema.Literal("task"), taskId: Schema.String }),
  Schema.Struct({ kind: Schema.Literal("approval"), requestId: Schema.String }),
  Schema.Struct({ kind: Schema.Literal("access"), ref: Schema.NonEmptyString }),
  Schema.Struct({
    kind: Schema.Literals(["pull_request", "pull_request_merge"]),
    url: Schema.String,
  }),
]);

export const OwnerWorkToolkit = Toolkit.make(
  Tool.make("t3_work_list", {
    ...shared,
    description: "Full list. compact omits next steps.",
    parameters: Schema.Struct({ compact: Schema.optional(Schema.Boolean) }),
    success: Schema.Struct({ open: Schema.Array(Schema.Union([WorkItemView, CompactItem])) }),
  })
    .annotate(Tool.Readonly, true)
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_completed", {
    ...shared,
    description:
      "Quote own tool output or set readOnly and repeat evidence verbatim in final answer. End turn for next item.",
    parameters: Schema.Struct({
      itemId: ItemId,
      evidence: Schema.String,
      readOnly: Schema.optional(Schema.Boolean),
    }),
    success: CompactTransition,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_blocked", {
    ...shared,
    description: "Park item or task. Use watched PRs or permission IDs.",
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
    success: CompactTransition,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
);
