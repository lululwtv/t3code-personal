import { describe, expect, it } from "vite-plus/test";
import type { RoadmapItem } from "@t3tools/contracts";
import { roadmapGraph, traceRoadmap } from "./RoadmapMap.logic";

function item(
  id: string,
  dependsOn: string[] = [],
  status: RoadmapItem["status"] = "ready",
): RoadmapItem {
  return {
    id,
    title: id,
    dependsOn,
    status,
    loop: null,
    waitsOn: null,
    threadId: null,
    ownerArchived: false,
    project: null,
    createdAt: null,
    updatedAt: null,
    ticket: null,
  };
}

describe("roadmap dependency graph", () => {
  it("lays out and traces cycles and missing dependencies without dropping independent work", () => {
    const graph = roadmapGraph(
      [item("a", ["b"]), item("b", ["a"]), item("c", ["missing"]), item("d")],
      false,
      0,
    );
    expect(graph.nodes).toHaveLength(4);
    expect(graph.nodes.filter((node) => node.cycle).map((node) => node.item.id)).toEqual([
      "a",
      "b",
    ]);
    expect([...traceRoadmap("a", graph.parents)]).toEqual([["b", 1]]);
    expect([...traceRoadmap("c", graph.parents)]).toEqual([["missing", 1]]);
    expect(traceRoadmap("d", graph.children).size).toBe(0);
    expect(roadmapGraph([], false, 0).nodes).toEqual([]);
  });

  it("retains recent completed work and every ancestor while allowing older work to be revealed", () => {
    const old = Array.from({ length: 120 }, (_, index) => ({
      ...item(`old-${index}`, [], "completed"),
      updatedAt: "2020-01-01T00:00:00Z" as RoadmapItem["updatedAt"],
    }));
    const recent = {
      ...item("recent", [], "completed"),
      updatedAt: "2026-12-22T00:00:00Z" as RoadmapItem["updatedAt"],
    };
    const items = [...old, recent, item("active", ["old-119"], "active")];
    const graph = roadmapGraph(items, false, Date.parse("2026-12-23"));
    expect(graph.nodes.some((node) => node.item.id === "old-119")).toBe(true);
    expect(graph.nodes.some((node) => node.item.id === "recent")).toBe(true);
    expect(graph.hidden).toBeGreaterThan(100);
    expect(roadmapGraph(items, true, 0).nodes).toHaveLength(122);
    const chain = Array.from({ length: 150 }, (_, index) =>
      item(`${index}`, index ? [`${index - 1}`] : []),
    );
    const large = roadmapGraph(chain, true, 0);
    expect(traceRoadmap("149", large.parents).size).toBe(149);
    expect(large.nodes.at(-1)?.column).toBe(149);
  });
});
