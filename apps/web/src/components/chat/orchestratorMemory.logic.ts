import type { OrchestratorMemoryControlInput, OrchestratorMemoryEntry } from "@t3tools/contracts";
import { toDateTimeLocalValue } from "../settings/scheduledTasksSettings.logic";

export type MemoryOperation = OrchestratorMemoryControlInput["action"]["type"];

export function memoryDueInput(dueAt: string | null) {
  return dueAt ? toDateTimeLocalValue(new Date(dueAt)) : "";
}

export function memoryControl(
  entry: Pick<OrchestratorMemoryEntry, "ownerThreadId" | "id" | "updatedAt" | "dueAt">,
  operation: MemoryOperation,
  form: FormData,
): OrchestratorMemoryControlInput | null {
  const target = {
    threadId: entry.ownerThreadId,
    id: entry.id,
    expectedUpdatedAt: entry.updatedAt,
  };
  const field = (name: string) => String(form.get(name) ?? "").trim();
  switch (operation) {
    case "reopen":
      return { ...target, action: { type: "reopen" } };
    case "cancel":
      return form.get("confirm") === "cancel" ? { ...target, action: { type: "cancel" } } : null;
    case "defer": {
      const reason = field("reason");
      return reason ? { ...target, action: { type: "defer", reason } } : null;
    }
    case "edit": {
      const subject = field("subject");
      const due = field("dueAt");
      if (!subject || (due && memoryDueInput(due) !== due)) return null;
      // A subject-only edit must preserve seconds, offsets and even an overdue deadline.
      const deadline =
        due === memoryDueInput(entry.dueAt)
          ? {}
          : { dueAt: due ? new Date(due).toISOString() : null };
      return {
        ...target,
        action: {
          type: "edit",
          fields: {
            subject,
            action: field("action"),
            recipient: field("recipient") || null,
            project: field("project") || null,
            condition: field("condition") || null,
            ...deadline,
          },
        },
      };
    }
  }
}
