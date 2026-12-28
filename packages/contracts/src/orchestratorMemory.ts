import * as Schema from "effect/Schema";
import {
  IsoDateTime,
  MessageId,
  PositiveInt,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ScheduledTaskOnceSchedule } from "./scheduledTask.ts";

const short = TrimmedNonEmptyString.check(Schema.isMaxLength(160));
const reason = TrimmedNonEmptyString.check(Schema.isMaxLength(240));
export const OrchestratorMemoryStatus = Schema.Literals([
  "requested",
  "in_progress",
  "done",
  "deferred",
  "parked",
  "superseded",
  "cancelled",
  "dismissed",
]);
export type OrchestratorMemoryStatus = typeof OrchestratorMemoryStatus.Type;
export const OrchestratorMemoryEvidence = Schema.Struct({
  kind: Schema.Literals(["sha", "url", "receipt", "task", "response"]),
  ref: TrimmedNonEmptyString.check(Schema.isMaxLength(200)),
  note: Schema.optionalKey(TrimmedNonEmptyString.check(Schema.isMaxLength(400))),
});
export type OrchestratorMemoryEvidence = typeof OrchestratorMemoryEvidence.Type;
export const OrchestratorMemoryLinks = Schema.Struct({
  workItemId: Schema.optionalKey(TrimmedNonEmptyString),
  taskId: Schema.optionalKey(TrimmedNonEmptyString),
  supersededBySeq: Schema.optionalKey(PositiveInt),
});
const editable = {
  kind: Schema.Literals(["request", "intent", "fact", "decision"]),
  subject: short,
  action: Schema.String.check(Schema.isMaxLength(160)),
  recipient: Schema.NullOr(short),
  project: Schema.NullOr(TrimmedNonEmptyString),
  dueAt: Schema.NullOr(ScheduledTaskOnceSchedule.fields.runAt),
  condition: Schema.NullOr(reason),
};
const state = {
  status: OrchestratorMemoryStatus,
  statusReason: Schema.NullOr(reason),
  evidence: Schema.NullOr(OrchestratorMemoryEvidence),
  links: OrchestratorMemoryLinks,
};
export const OrchestratorMemoryEntry = Schema.Struct({
  id: TrimmedNonEmptyString,
  ownerThreadId: ThreadId,
  seq: PositiveInt,
  ...editable,
  ...state,
  note: Schema.optionalKey(Schema.NullOr(TrimmedNonEmptyString.check(Schema.isMaxLength(2000)))),
  parkedAt: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
  steeredToSeq: Schema.NullOr(PositiveInt),
  steeredAt: Schema.NullOr(IsoDateTime),
  sourceMessageId: Schema.NullOr(MessageId),
  createdBy: Schema.Literals(["user", "agent", "system"]),
  createdAt: IsoDateTime,
  updatedAt: IsoDateTime,
  resolvedAt: Schema.NullOr(IsoDateTime),
});
export type OrchestratorMemoryEntry = typeof OrchestratorMemoryEntry.Type;

const edit = Schema.Struct({
  kind: Schema.optionalKey(editable.kind),
  subject: Schema.optionalKey(editable.subject),
  action: Schema.optionalKey(editable.action),
  recipient: Schema.optionalKey(editable.recipient),
  project: Schema.optionalKey(editable.project),
  dueAt: Schema.optionalKey(editable.dueAt),
  condition: Schema.optionalKey(editable.condition),
});
export const OrchestratorMemorySave = Schema.Struct({
  seq: Schema.optionalKey(PositiveInt),
  ...edit.fields,
  note: OrchestratorMemoryEntry.fields.note,
  status: Schema.optionalKey(state.status),
  statusReason: Schema.optionalKey(state.statusReason),
  evidence: Schema.optionalKey(state.evidence),
  links: Schema.optionalKey(state.links),
});
export type OrchestratorMemorySave = typeof OrchestratorMemorySave.Type;

const memoryClient = { threadId: ThreadId, supportsParked: Schema.optionalKey(Schema.Boolean) };
export const OrchestratorMemorySubscribeInput = Schema.Struct(memoryClient);
export const OrchestratorMemoryEvent = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("snapshot"),
    entries: Schema.Array(OrchestratorMemoryEntry),
  }),
  Schema.Struct({ type: Schema.Literal("upsert"), entry: OrchestratorMemoryEntry }),
]);
export type OrchestratorMemoryEvent = typeof OrchestratorMemoryEvent.Type;
export const OrchestratorMemoryControlInput = Schema.Struct({
  ...memoryClient,
  id: TrimmedNonEmptyString,
  expectedUpdatedAt: IsoDateTime,
  action: Schema.Union([
    Schema.Struct({ type: Schema.Literal("edit"), fields: edit }),
    Schema.Struct({ type: Schema.Literals(["cancel", "reopen"]) }),
    Schema.Struct({ type: Schema.Literal("defer"), reason }),
  ]),
});
export type OrchestratorMemoryControlInput = typeof OrchestratorMemoryControlInput.Type;
export class OrchestratorMemoryError extends Schema.TaggedError<OrchestratorMemoryError>()(
  "OrchestratorMemoryError",
  { message: Schema.String },
) {}
