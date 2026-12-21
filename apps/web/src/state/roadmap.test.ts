import { applyRoadmapEvent } from "@t3tools/client-runtime/state/orchestration";
import { EnvironmentId, ProjectId, ThreadId, type RoadmapItem } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import { deliveryProgress, groupRoadmap, roadmapOutcome, roadmapOwnerLink } from "./roadmap";

it("groups by project identity and maps every durable status to a column", () => {
  const project = { id: ProjectId.make("one"), title: "Project" };
  const statuses = [
    "ready",
    "active",
    "blocked",
    "paused",
    "stalled",
    "completed",
    "cancelled",
    "superseded",
  ] as const;
  const items: RoadmapItem[] = statuses.map((status) => ({
    id: status,
    loop: null,
    title: status,
    status,
    project,
    threadId: ThreadId.make("thread"),
    ownerArchived: false,
    waitsOn: null,
    ticket: null,
    createdAt: null,
    updatedAt: null,
  }));
  const first = items[0]!;
  const groups = groupRoadmap([
    ...items,
    { ...first, project: { ...project, id: ProjectId.make("two") } },
    { ...first, project: null },
  ]);
  expect(groups.map((group) => group.project?.id)).toEqual(["one", "two", undefined]);
  expect(groups[0]?.items.map((column) => column.map((item) => item.status))).toEqual([
    ["ready"],
    ["active"],
    ["blocked", "stalled"],
    ["paused"],
    ["completed", "cancelled", "superseded"],
  ]);
  expect(groups[0]?.items[4].map((item) => roadmapOutcome(item.status))).toEqual([
    null,
    "cancelled",
    "superseded",
  ]);
  expect(groupRoadmap([])).toEqual([]);
});

it("replaces one owner's rows in place, removes them on empty upsert and resets on reconnect", () => {
  const ownerThreadId = ThreadId.make("first");
  const a: RoadmapItem = {
    id: "a",
    title: "A",
    status: "active",
    threadId: ownerThreadId,
    ownerArchived: false,
    project: null,
    waitsOn: null,
    ticket: null,
    loop: null,
    createdAt: null,
    updatedAt: null,
  };
  const b = { ...a, id: "b", threadId: ThreadId.make("second") };
  const snapshot = applyRoadmapEvent([], {
    type: "snapshot",
    items: [a, { ...a, id: "removed" }, b],
  });
  const upsert = { type: "upsert", ownerThreadId } as const;
  const paused = { ...a, status: "paused" } as const;
  const next = applyRoadmapEvent(snapshot, { ...upsert, items: [paused] });
  expect(next).toEqual([paused, b]);
  expect(applyRoadmapEvent(next, { ...upsert, items: [] })).toEqual([b]);
  const unlinked = { ...a, threadId: null };
  const reset = applyRoadmapEvent(next, { type: "snapshot", items: [unlinked] });
  expect(reset).toEqual([unlinked]);
  const updated = applyRoadmapEvent(reset, { ...upsert, items: [{ ...unlinked, title: "new" }] });
  expect(updated.map((row) => row.title)).toEqual(["new"]);
  expect(applyRoadmapEvent(updated, { ...upsert, items: [] })).toEqual([]);
});

it("maps legacy stages onto four delivery steps and leaves stopped loops off the scale", () => {
  expect(deliveryProgress("fixing")).toEqual({ current: "coding", index: 0 });
  expect(deliveryProgress("reviewing")).toEqual({ current: "publishing", index: 1 });
  expect(deliveryProgress("ci").index).toBe(2);
  expect(deliveryProgress("done").index).toBe(3);
  expect(deliveryProgress("escalated")).toEqual({ current: "escalated", index: -1 });
  expect(deliveryProgress("cancelled")).toEqual({ current: "cancelled", index: -1 });
});

it("links resolved owners through the active chat or archive and leaves missing owners unlinked", () => {
  const environmentId = EnvironmentId.make("environment");
  const threadId = ThreadId.make("thread");
  expect(roadmapOwnerLink(environmentId, { threadId, ownerArchived: false })).toEqual({
    to: "/$environmentId/$threadId",
    params: { environmentId, threadId },
  });
  expect(roadmapOwnerLink(environmentId, { threadId, ownerArchived: true })).toEqual({
    to: "/settings/archived",
  });
  expect(roadmapOwnerLink(environmentId, { threadId: null, ownerArchived: false })).toBeNull();
});
