import type {
  DeliveryLoopView,
  EnvironmentId,
  RoadmapItem,
  ThreadId,
  ThreadUsageTotals,
} from "@t3tools/contracts";
import { chunksOf } from "effect/Array";

export function roadmapDisplayItem(item: RoadmapItem, pending: boolean): RoadmapItem {
  if (pending || item.loop?.stage === "escalated") return { ...item, status: "stalled" };
  if (item.loop?.noCiConfirmed && item.status === "active") return { ...item, status: "completed" };
  return item;
}

export const deliverySteps = ["coding", "publishing", "ci", "done"] as const;

export function deliveryProgress(stage: DeliveryLoopView["stage"]) {
  const current = stage === "reviewing" ? "publishing" : stage === "fixing" ? "coding" : stage;
  return { current, index: deliverySteps.findIndex((step) => step === current) };
}

export function deliveryFixRounds(loop: Pick<DeliveryLoopView, "fixRounds" | "maxRounds">) {
  return {
    rounds: Math.min(loop.fixRounds, loop.maxRounds),
    exceeded: loop.fixRounds > loop.maxRounds,
  };
}

export function roadmapItemTitle(title: string, id: string) {
  return title.trim() || id;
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

export function roadmapOwners(groups: ReturnType<typeof groupRoadmap>) {
  const firstItem = new Map<ThreadId, string>();
  for (const group of groups) {
    for (const column of group.items) {
      for (const { threadId, id } of column) {
        if (threadId !== null && !firstItem.has(threadId)) firstItem.set(threadId, id);
      }
    }
  }
  // Moving a card across columns must not invalidate the owner's usage query.
  const ids = [...firstItem.keys()].filter((id) => id.length <= 512).sort();
  return { firstItem, batches: chunksOf(ids, 100).map((threadIds) => ({ threadIds })) };
}

export function threadTokenSummary(row: ThreadUsageTotals) {
  const { inputTokens, outputTokens, completedTurns, completeTurns, partialTurns } = row;
  return {
    // Input already includes cache reads, and the sums include known partial counters.
    reported:
      inputTokens === null && outputTokens === null
        ? null
        : (inputTokens ?? 0) + (outputTokens ?? 0),
    missing: completedTurns - completeTurns - partialTurns,
  };
}
