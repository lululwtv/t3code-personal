import { EnvironmentId, ProjectId, ThreadId, type RoadmapItem } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import { groupRoadmap, roadmapOutcome, roadmapOwnerLink } from "./roadmap";

it("groups by project identity and maps every durable status to a column", () => {
  const project = { id: ProjectId.make("one"), title: "Project" };
  const statuses = [
    "ready",
    "active",
    "blocked",
    "paused",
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
    ["blocked"],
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
