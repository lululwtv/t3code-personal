import type { RoadmapItem } from "@t3tools/contracts";

const columnByStatus = {
  ready: 0,
  active: 1,
  blocked: 2,
  paused: 3,
  completed: 4,
  cancelled: 4,
  superseded: 4,
} as const satisfies Record<RoadmapItem["status"], number>;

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
