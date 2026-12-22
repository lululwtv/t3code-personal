import { applyRoadmapEvent } from "@t3tools/client-runtime/state/orchestration";
import { EnvironmentId, ProjectId, ThreadId, type RoadmapItem } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import {
  deliveryFixRounds,
  deliveryProgress,
  groupRoadmap,
  roadmapOutcome,
  roadmapItemTitle,
  roadmapOwnerLink,
  roadmapOwners,
  threadTokenSummary,
} from "./roadmap";

it("keeps delivery fix rounds within the configured limit", () => {
  expect(deliveryFixRounds({ fixRounds: 0, maxRounds: 0 })).toEqual({ rounds: 0, exceeded: false });
  expect(deliveryFixRounds({ fixRounds: 1, maxRounds: 1 })).toEqual({ rounds: 1, exceeded: false });
  expect(deliveryFixRounds({ fixRounds: 2, maxRounds: 1 })).toEqual({ rounds: 1, exceeded: true });
});

it("uses roadmap item titles and falls back to the id when empty", () => {
  expect(roadmapItemTitle("Task title", "task-id")).toBe("Task title");
  expect(roadmapItemTitle("  ", "task-id")).toBe("task-id");
});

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
    dependsOn: [],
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
  const otherOwners = Array.from({ length: 100 }, (_, i) => ({
    ...first,
    id: String(i),
    threadId: ThreadId.make(String(i)),
    ownerArchived: true,
  }));
  const owners = roadmapOwners(
    groupRoadmap([...items.toReversed(), ...otherOwners, { ...first, threadId: null }]),
  );
  expect(owners.firstItem.get(first.threadId!)).toBe("ready");
  expect(owners.batches.map((batch) => batch.threadIds.length)).toEqual([100, 1]);
  expect(roadmapOwners([]).batches).toEqual([]);
});

it("counts only reported input and output once, keeping partial, missing and zero distinct", () => {
  const row = {
    threadId: ThreadId.make("mixed"),
    completedTurns: 4,
    completeTurns: 1,
    partialTurns: 1,
    inputTokens: 100,
    inputTurns: 1,
    cachedInputTokens: 60,
    cachedInputTurns: 1,
    outputTokens: 34,
    outputTurns: 2,
  };
  expect(threadTokenSummary(row)).toEqual({ reported: 134, missing: 2 });
  const partial = { ...row, completeTurns: 0, inputTokens: null, inputTurns: 0 };
  expect(threadTokenSummary(partial).reported).toBe(34);
  expect(threadTokenSummary({ ...partial, outputTokens: 0 }).reported).toBe(0);
  expect(threadTokenSummary({ ...partial, outputTokens: null }).reported).toBeNull();
});

it("replaces one owner's rows in place, removes them on empty upsert and resets on reconnect", () => {
  const ownerThreadId = ThreadId.make("first");
  const a: RoadmapItem = {
    id: "a",
    title: "A",
    status: "active",
    threadId: ownerThreadId,
    dependsOn: [],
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
