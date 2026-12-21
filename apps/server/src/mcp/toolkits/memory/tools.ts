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
      "Orchestrators: track every request (current message unless seq). Record project, recipient, ISO dueAt with offset and condition. Done needs evidence. Dismiss only non-requests.",
    parameters: OrchestratorMemorySave,
    success: summary,
  })
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, memoryVisible),
  Tool.make("t3_memory_list", {
    ...shared,
    description: "Search this orchestrator's requests and outcomes.",
    parameters: Schema.Struct({
      query: Schema.optionalKey(Schema.String),
      status: Schema.optionalKey(OrchestratorMemoryStatus),
    }),
    success: Schema.Struct({
      entries: Schema.Array(
        Schema.Struct({
          ...summary.fields,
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
