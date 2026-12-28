import type { OrchestratorMemoryEntry, OrchestratorMemoryEvent } from "@t3tools/contracts";

interface MemoryGroups {
  readonly parked: readonly OrchestratorMemoryEntry[];
  readonly open: readonly OrchestratorMemoryEntry[];
  readonly closed: readonly OrchestratorMemoryEntry[];
}

export function applyMemoryEvent(
  previous: MemoryGroups | null,
  event: OrchestratorMemoryEvent,
): MemoryGroups {
  const parked: OrchestratorMemoryEntry[] = [];
  const open: OrchestratorMemoryEntry[] = [];
  const closed: OrchestratorMemoryEntry[] = [];
  const entries = event.type === "snapshot" ? event.entries : [event.entry];
  for (const entry of entries) {
    switch (entry.status) {
      case "parked":
        parked.push(entry);
        break;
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
    for (const entry of previous.parked) if (entry.id !== event.entry.id) parked.push(entry);
    for (const entry of previous.open) if (entry.id !== event.entry.id) open.push(entry);
    for (const entry of previous.closed) if (entry.id !== event.entry.id) closed.push(entry);
  }
  const newestFirst = (a: OrchestratorMemoryEntry, b: OrchestratorMemoryEntry) => b.seq - a.seq;
  return {
    parked: parked.sort(
      (a, b) =>
        (b.parkedAt ?? b.updatedAt).localeCompare(a.parkedAt ?? a.updatedAt) || newestFirst(a, b),
    ),
    open: open.sort(newestFirst),
    closed: closed
      .sort((a, b) => (b.resolvedAt ?? "").localeCompare(a.resolvedAt ?? "") || newestFirst(a, b))
      .slice(0, 20),
  };
}
