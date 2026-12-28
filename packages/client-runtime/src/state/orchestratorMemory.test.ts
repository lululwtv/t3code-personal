import { ThreadId, type OrchestratorMemoryEntry } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import { applyMemoryEvent } from "./orchestratorMemory.ts";

function entry(seq: number, status: OrchestratorMemoryEntry["status"]): OrchestratorMemoryEntry {
  return {
    id: String(seq),
    seq,
    status,
    ownerThreadId: ThreadId.make("main"),
    kind: "request",
    subject: "Send the deck",
    action: "",
    recipient: null,
    project: null,
    condition: null,
    dueAt: null,
    statusReason: null,
    evidence: null,
    links: {},
    steeredAt: null,
    steeredToSeq: null,
    sourceMessageId: null,
    createdBy: "user",
    createdAt: "2026-12-21T00:00:00Z",
    updatedAt: "2026-12-21T00:00:00Z",
    resolvedAt: null,
  };
}

it("moves live entries between groups, drops dismissals and replaces the view on reconnect", () => {
  let view = applyMemoryEvent(null, {
    type: "snapshot",
    entries: [
      entry(1, "requested"),
      entry(2, "in_progress"),
      entry(3, "deferred"),
      entry(4, "done"),
      entry(5, "superseded"),
      entry(6, "dismissed"),
    ],
  });
  expect(view.open.map((row) => row.seq)).toEqual([3, 2, 1]);
  expect(view.closed.map((row) => row.seq)).toEqual([5, 4]);
  const update = (row: OrchestratorMemoryEntry) => {
    view = applyMemoryEvent(view, { type: "upsert", entry: row });
  };
  update(entry(2, "parked"));
  expect(view.parked).toEqual([entry(2, "parked")]);
  expect(view.open.map((row) => row.seq)).toEqual([3, 1]);
  update(entry(2, "cancelled"));
  expect(view.parked).toEqual([]);
  update(entry(1, "dismissed"));
  expect(view.open).toEqual([entry(3, "deferred")]);
  expect(view.closed.at(-1)).toEqual(entry(2, "cancelled"));
  update(entry(2, "requested"));
  update({ ...entry(2, "requested"), subject: "Edited" });
  expect(view.open.map((row) => row.subject)).toEqual(["Send the deck", "Edited"]);
  expect(view.closed.map((row) => row.seq)).toEqual([5, 4]);
  for (let seq = 7; seq <= 26; seq++) update(entry(seq, "done"));
  expect(view.closed).toHaveLength(20);
  expect(view.closed.at(-1)?.seq).toBe(7);
  expect(applyMemoryEvent(view, { type: "snapshot", entries: [] })).toEqual({
    parked: [],
    open: [],
    closed: [],
  });
});
