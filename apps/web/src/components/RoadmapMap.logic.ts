import type { RoadmapItem } from "@t3tools/contracts";

export function traceRoadmap(start: string, neighbors: ReadonlyMap<string, readonly string[]>) {
  const distances = new Map<string, number>();
  const queue = [start];
  for (let i = 0; i < queue.length; i++) {
    const id = queue[i]!;
    for (const next of neighbors.get(id) ?? []) {
      if (next === start || distances.has(next)) continue;
      distances.set(next, (distances.get(id) ?? 0) + 1);
      queue.push(next);
    }
  }
  return distances;
}

export function roadmapGraph(items: readonly RoadmapItem[], showOlder: boolean, now: number) {
  const all = new Map(items.map((item) => [item.id, item]));
  const parents = new Map(items.map((item) => [item.id, [...new Set(item.dependsOn)]]));
  const children = new Map<string, string[]>();
  for (const item of items) {
    for (const parent of parents.get(item.id) ?? []) {
      const list = children.get(parent) ?? [];
      list.push(item.id);
      children.set(parent, list);
    }
  }
  const completed = items
    .filter((item) => item.status === "completed")
    .toSorted((a, b) =>
      (b.updatedAt ?? b.createdAt ?? "").localeCompare(a.updatedAt ?? a.createdAt ?? ""),
    );
  const recent = new Set(completed.slice(0, 8).map((item) => item.id));
  const visible = new Set(
    items
      .filter(
        (item) =>
          showOlder ||
          item.status !== "completed" ||
          recent.has(item.id) ||
          Date.parse(item.updatedAt ?? item.createdAt ?? "") >= now - 7 * 86400000,
      )
      .map((item) => item.id),
  );
  const queue = [...visible];
  for (let i = 0; i < queue.length; i++) {
    for (const parent of parents.get(queue[i]!) ?? []) {
      if (!all.has(parent) || visible.has(parent)) continue;
      visible.add(parent);
      queue.push(parent);
    }
  }
  const shown = items.filter((item) => visible.has(item.id));
  const remaining = new Map(
    shown.map((item) => [
      item.id,
      (parents.get(item.id) ?? []).filter((id) => visible.has(id)).length,
    ]),
  );
  const ranks = new Map<string, number>();
  const ready = shown.filter((item) => remaining.get(item.id) === 0).map((item) => item.id);
  for (let i = 0; i < ready.length; i++) {
    const id = ready[i]!;
    ranks.set(id, ranks.get(id) ?? 0);
    for (const child of children.get(id) ?? []) {
      if (!visible.has(child)) continue;
      ranks.set(child, Math.max(ranks.get(child) ?? 0, ranks.get(id)! + 1));
      const count = remaining.get(child)! - 1;
      remaining.set(child, count);
      if (count === 0) ready.push(child);
    }
  }
  const cycleColumn = Math.max(0, ...ranks.values()) + 1;
  const rows = new Map<number, number>();
  const nodes = shown.map((item) => {
    const cycle = (remaining.get(item.id) ?? 0) > 0;
    const column = cycle ? cycleColumn : (ranks.get(item.id) ?? 0);
    const row = rows.get(column) ?? 0;
    rows.set(column, row + 1);
    return { item, cycle, column, x: 16 + column * 200, y: 44 + row * 96 };
  });
  return {
    all,
    parents,
    children,
    nodes,
    hidden: items.length - shown.length,
    width: Math.max(690, ...nodes.map((node) => node.x + 192)),
    height: Math.max(304, ...nodes.map((node) => node.y + 92)),
  };
}
