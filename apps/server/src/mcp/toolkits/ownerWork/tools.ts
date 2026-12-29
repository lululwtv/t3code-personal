import { DeliveryLoopView, DeliveryMode, OrchestratorMcpFailure } from "@t3tools/contracts";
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

const LoopSummary = Schema.Struct({
  deliveryMode: DeliveryMode,
  prUrl: Schema.optionalKey(Schema.String),
  publishedSha: DeliveryLoopView.fields.publishedSha,
  stage: DeliveryLoopView.fields.stage,
  round: DeliveryLoopView.fields.round,
  headSha: DeliveryLoopView.fields.headSha,
  requiredStep: Schema.String,
});

const LoopResult = Schema.Struct({
  ...LoopSummary.fields,
  fixRounds: DeliveryLoopView.fields.fixRounds,
  maxRounds: DeliveryLoopView.fields.maxRounds,
});

const LoopEvent = Schema.Union([
  Schema.Struct({ type: Schema.Literal("code_ready"), sha: Schema.String }),
  Schema.Struct({
    type: Schema.Literal("published"),
    sha: Schema.String,
    prUrl: Schema.optionalKey(Schema.String),
  }),
  Schema.Struct({ type: Schema.Literal("merged"), sha: Schema.String }),
  Schema.Struct({
    type: Schema.Literal("ci"),
    sha: Schema.String,
    status: Schema.Literals(["passed", "failed"]),
    url: Schema.optionalKey(Schema.String),
  }),
]);

const itemFields = {
  id: Schema.String,
  title: Schema.String,
  status: Schema.String,
  waitsOn: Schema.NullOr(Schema.String),
  loop: Schema.optional(
    Schema.Union([LoopSummary, Schema.Struct({ unreadable: Schema.Literal(true) })]),
  ),
};

const WorkItemView = Schema.Struct({ ...itemFields, nextStep: Schema.String });
const CompactItem = Schema.Struct({ ...itemFields, seq: Schema.Number });

const CompactTransition = Schema.Struct({
  duplicate: Schema.Boolean,
  changed: CompactItem,
  started: Schema.NullOr(CompactItem),
  counts: Schema.Struct({ open: Schema.Number, blocked: Schema.Number, queued: Schema.Number }),
});

const Dependency = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("user"),
    reason: Schema.NonEmptyString.check(Schema.isMaxLength(160)),
  }),
  Schema.Struct({ kind: Schema.Literal("task"), taskId: Schema.String }),
  Schema.Struct({ kind: Schema.Literal("approval"), requestId: Schema.String }),
  Schema.Struct({ kind: Schema.Literal("time"), dueAt: Schema.String }),
  Schema.Struct({ kind: Schema.Literal("access"), ref: Schema.NonEmptyString }),
  Schema.Struct({
    kind: Schema.Literals(["pull_request", "pull_request_merge"]),
    url: Schema.String,
  }),
]);

export const OwnerWorkToolkit = Toolkit.make(
  Tool.make("report_outcome", {
    ...shared,
    description: "Last call before answering, once. One line. Use unfinished for unverified work.",
    parameters: Schema.Struct({
      status: Schema.Literals(["done", "unfinished", "blocked", "needs_user", "no_change"]),
      summary: Schema.String,
    }),
    success: Schema.Boolean,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.watchedTaskOnly),
  Tool.make("notice_delivered", {
    ...shared,
    description: "Record verified Slack ts.",
    parameters: Schema.Struct({ noticeId: Schema.Int, ts: Schema.String }),
    success: Schema.Struct({ recorded: Schema.Boolean }),
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("notice_refused", {
    ...shared,
    description: "Refuse unsafe Slack delivery.",
    parameters: Schema.Struct({ noticeId: Schema.Int, reason: Schema.String }),
    success: Schema.Struct({ recorded: Schema.Boolean }),
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("t3_work_list", {
    ...shared,
    description:
      "Stalled: only close with proof, never restart without user resume. compact omits next steps.",
    parameters: Schema.Struct({ compact: Schema.optional(Schema.Boolean) }),
    success: Schema.Struct({ open: Schema.Array(Schema.Union([WorkItemView, CompactItem])) }),
  })
    .annotate(Tool.Readonly, true)
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("loop_start", {
    ...shared,
    description:
      "Start/read loop. Delegates: itemId=taskId. dependsOn replaces dependencies ([] clears).",
    parameters: Schema.Struct({
      itemId: ItemId,
      dependsOn: Schema.optionalKey(Schema.Array(Schema.String)),
      maxRounds: Schema.optionalKey(Schema.Number),
    }),
    success: LoopResult,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("loop_report", {
    ...shared,
    description: "Report code, publication, merge or CI for an exact SHA.",
    parameters: Schema.Struct({ itemId: ItemId, event: LoopEvent }),
    success: LoopResult,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  Tool.make("task_completed", {
    ...shared,
    description:
      "Quote own tool output or repeat readOnly evidence verbatim in final. End turn. Full list: t3_work_list.",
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
    description:
      "Park item/task. time needs future ISO dueAt with offset. Watch PRs first. User steps need itemId.",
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
