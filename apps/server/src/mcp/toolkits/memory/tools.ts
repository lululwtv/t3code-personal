import {
  OrchestratorMcpFailure,
  OrchestratorMemoryEntry,
  OrchestratorMemorySave,
  OrchestratorMemoryStatus,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import { OrchestratorMemoryStore } from "../../../orchestratorMemory/OrchestratorMemoryStore.ts";
import { ServerSettingsService } from "../../../serverSettings.ts";
import * as Invocation from "../../McpInvocationContext.ts";

export const memoryVisible = () =>
  Invocation.hiddenFromOutsideClients() && Invocation.hiddenFromSubagents();
const shared = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    Invocation.McpInvocationContext,
    ThreadManagementService,
    ServerSettingsService,
    OrchestratorMemoryStore,
  ],
};
const fields = OrchestratorMemoryEntry.fields;
const summary = Schema.Struct({ seq: fields.seq, status: fields.status, subject: fields.subject });

export const MemoryToolkit = Toolkit.make(
  Tool.make("t3_memory_save", {
    ...shared,
    description:
      "Orchestrators: track every request (current message unless seq). Record project, recipient, ISO dueAt with offset and condition. Done needs evidence. Dismiss only non-requests. Park discussions by original seq with status parked and a note (goal, decisions, open questions, next step).",
    parameters: OrchestratorMemorySave,
    success: summary,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, memoryVisible),
  Tool.make("t3_memory_list", {
    ...shared,
    description:
      "Search requests and outcomes. Filter by seq, query or parked status for full notes.",
    parameters: Schema.Struct({
      seq: Schema.optionalKey(fields.seq),
      query: Schema.optionalKey(Schema.String),
      status: Schema.optionalKey(OrchestratorMemoryStatus),
    }),
    success: Schema.Struct({
      entries: Schema.Array(
        Schema.Struct({
          ...summary.fields,
          note: fields.note,
          action: fields.action,
          project: fields.project,
          recipient: fields.recipient,
          dueAt: fields.dueAt,
          condition: fields.condition,
          statusReason: fields.statusReason,
          evidence: fields.evidence,
        }),
      ),
    }),
  })
    .annotate(Tool.Readonly, true)
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, memoryVisible),
);
