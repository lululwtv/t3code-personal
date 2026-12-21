import type { DeliveryLoopView, EnvironmentId, RoadmapItem } from "@t3tools/contracts";

export const deliverySteps = ["coding", "publishing", "ci", "done"] as const;

export function deliveryProgress(stage: DeliveryLoopView["stage"]) {
  const current = stage === "reviewing" ? "publishing" : stage === "fixing" ? "coding" : stage;
  return { current, index: deliverySteps.findIndex((step) => step === current) };
}

const columnByStatus = {
  ready: 0,
  active: 1,
  blocked: 2,
  paused: 3,
  stalled: 2,
  completed: 4,
  cancelled: 4,
  superseded: 4,
} as const satisfies Record<RoadmapItem["status"], number>;

export function roadmapOwnerLink(
  environmentId: EnvironmentId,
  item: Pick<RoadmapItem, "threadId" | "ownerArchived">,
) {
  if (item.threadId === null) return null;
  if (item.ownerArchived) return { to: "/settings/archived" } as const;
  return {
    to: "/$environmentId/$threadId",
    params: { environmentId, threadId: item.threadId },
  } as const;
}

export function roadmapOutcome(status: RoadmapItem["status"]) {
  switch (status) {
    case "cancelled":
      return "cancelled";
    case "superseded":
      return "superseded";
    default:
      return null;
  }
}

export function groupRoadmap(work: readonly RoadmapItem[]) {
  const groups = new Map<
    string | null,
    {
      project: RoadmapItem["project"];
      items: [RoadmapItem[], RoadmapItem[], RoadmapItem[], RoadmapItem[], RoadmapItem[]];
    }
  >();
  for (const item of work) {
    const key = item.project?.id ?? null;
    let group = groups.get(key);
    if (group === undefined) {
      group = { project: item.project, items: [[], [], [], [], []] };
      groups.set(key, group);
    }
    group.items[columnByStatus[item.status]].push(item);
  }
  return [...groups.values()];
}
