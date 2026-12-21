import type { OrchestratorMemoryEntry, OrchestratorMemoryEvent } from "@t3tools/contracts";

interface MemoryGroups {
  readonly open: readonly OrchestratorMemoryEntry[];
  readonly closed: readonly OrchestratorMemoryEntry[];
}

export function applyMemoryEvent(
  previous: MemoryGroups | null,
  event: OrchestratorMemoryEvent,
): MemoryGroups {
  const open: OrchestratorMemoryEntry[] = [];
  const closed: OrchestratorMemoryEntry[] = [];
  const entries = event.type === "snapshot" ? event.entries : [event.entry];
  for (const entry of entries) {
    switch (entry.status) {
      case "requested":
      case "in_progress":
      case "deferred":
        open.push(entry);
        break;
      case "done":
      case "cancelled":
      case "superseded":
        closed.push(entry);
        break;
      case "dismissed":
        break;
    }
  }
  if (event.type === "upsert" && previous) {
    for (const entry of previous.open) if (entry.id !== event.entry.id) open.push(entry);
    for (const entry of previous.closed) if (entry.id !== event.entry.id) closed.push(entry);
  }
  const newestFirst = (a: OrchestratorMemoryEntry, b: OrchestratorMemoryEntry) => b.seq - a.seq;
  return { open: open.sort(newestFirst), closed: closed.sort(newestFirst).slice(0, 20) };
}
