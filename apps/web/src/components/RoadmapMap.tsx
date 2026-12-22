import type { EnvironmentId, RoadmapItem } from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import { useGT } from "gt-react";
import { CheckIcon } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { cn } from "../lib/utils";
import { roadmapItemTitle, roadmapOwnerLink } from "../state/roadmap";
import { Button } from "./ui/button";
import { roadmapGraph, traceRoadmap } from "./RoadmapMap.logic";
import "./RoadmapMap.css";

function MapNode({
  locked,
  item,
  label,
  selected,
  dimmed,
  x,
  y,
  onPick,
}: {
  locked: boolean;
  item: RoadmapItem;
  label: string;
  selected: boolean;
  dimmed: boolean;
  x: number;
  y: number;
  onPick: () => void;
}) {
  const element = useRef<HTMLButtonElement>(null);
  const previous = useRef(item.status);
  const wasLocked = useRef(locked);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- Synchronize the DOM node's one-shot animation with live status transitions.
  useEffect(() => {
    // Animate only a live transition, never a completed item on initial mount.
    if (
      ((wasLocked.current && !locked && item.status !== "completed") ||
        (previous.current !== item.status &&
          (item.status === "completed" ||
            ((previous.current === "blocked" || previous.current === "ready") &&
              item.status === "active")))) &&
      !window.matchMedia("(prefers-reduced-motion: reduce)").matches
    ) {
      element.current?.animate(
        [{ transform: "scale(1)" }, { transform: "scale(1.06)" }, { transform: "scale(1)" }],
        { duration: 600 },
      );
    }
    previous.current = item.status;
    wasLocked.current = locked;
  }, [item.status, locked]);
  return (
    <button
      ref={element}
      type="button"
      onClick={onPick}
      aria-pressed={selected}
      style={{ left: x, top: y }}
      className={cn(
        "absolute grid h-[72px] w-44 grid-cols-[16px_minmax(0,1fr)] gap-2 rounded-lg border bg-card p-2.5 text-left transition-[opacity,border-color] duration-300 hover:border-muted-foreground focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-ring motion-reduce:transition-none",
        selected ? "border-primary ring-1 ring-primary" : "border-border",
        dimmed && "border-border/40 [&>span]:opacity-35",
      )}
    >
      <span
        aria-hidden="true"
        className={cn(
          "mt-0.5 flex size-4 items-center justify-center rounded-full border-2 border-muted-foreground",
          item.status === "completed" && "border-success bg-success text-background",
          item.status === "active" && "border-4 border-primary",
          item.status === "stalled" && "border-4 border-warning",
          (item.status === "blocked" || item.status === "ready") && "border-dashed",
        )}
      >
        {item.status === "completed" && <CheckIcon className="size-3" />}
      </span>
      <span className="min-w-0">
        <span className="line-clamp-2 text-sm leading-tight font-medium">
          {roadmapItemTitle(item.title, item.id)}
        </span>
        <span
          className={cn(
            "mt-1 block truncate text-xs text-muted-foreground",
            item.status === "active" && "text-primary",
            item.status === "stalled" && "text-warning",
          )}
        >
          {label}
        </span>
      </span>
    </button>
  );
}

export function RoadmapMap({
  items,
  environmentId,
}: {
  items: readonly RoadmapItem[];
  environmentId: EnvironmentId;
}) {
  const gt = useGT();
  const [selection, setSelection] = useState<string | null>(null);
  const [showOlder, setShowOlder] = useState(false);
  const [now] = useState(() => Date.now());
  const canvas = useRef<HTMLDivElement>(null);
  const graph = roadmapGraph(items, showOlder, now);
  const selected = graph.nodes.find((node) => node.item.id === selection)?.item;
  const up = selected ? traceRoadmap(selected.id, graph.parents) : new Map<string, number>();
  const down = selected ? traceRoadmap(selected.id, graph.children) : new Map<string, number>();
  const positions = new Map(graph.nodes.map((node) => [node.item.id, node]));
  const status = {
    ready: gt`Ready`,
    active: gt`In progress`,
    blocked: gt`Blocked`,
    paused: gt`Paused`,
    stalled: gt`Needs you`,
    completed: gt`Done`,
    cancelled: gt`Cancelled`,
    superseded: gt`Superseded`,
  };
  const labelFor = (item: RoadmapItem) =>
    item.status === "completed" && item.loop?.noCiConfirmed
      ? gt`Pushed, no CI`
      : status[item.status];
  const attention = items.filter((item) => item.status === "stalled").length;
  const active = graph.nodes.filter((node) => node.item.status === "active");
  const pending = graph.nodes.filter(
    (node) => !["completed", "cancelled", "superseded"].includes(node.item.status),
  );
  const nowX =
    Math.min(
      ...(active.length ? active : pending.length ? pending : graph.nodes).map((node) => node.x),
    ) + 88;
  const ownerLink = selected ? roadmapOwnerLink(environmentId, selected) : null;
  function pick(id: string) {
    setSelection(id);
    if (!positions.has(id)) setShowOlder(true);
    const node = positions.get(id);
    if (node && canvas.current)
      canvas.current.scrollTo({
        left: Math.max(0, node.x - canvas.current.clientWidth / 2 + 88),
        behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches
          ? "instant"
          : "smooth",
      });
  }
  return (
    <section
      aria-label={gt`Dependency map`}
      onKeyDown={(event) => {
        if (event.key === "Escape") {
          setSelection(null);
          event.stopPropagation();
        }
      }}
    >
      <div className="mb-3 flex flex-wrap items-center gap-3">
        <h3 className="text-lg font-semibold">{gt`Map`}</h3>
        <p
          className="flex-1 text-sm text-muted-foreground"
          role="status"
        >{gt`${items.filter((item) => item.status === "completed").length} done, ${items.filter((item) => item.status === "active").length} in progress`}</p>
        {attention > 0 && (
          <span className="text-sm font-medium text-warning">
            {gt`Needs you`} · {attention}
          </span>
        )}
        {(showOlder || graph.hidden > 0) && (
          <Button
            size="sm"
            variant="outline"
            aria-pressed={showOlder}
            onClick={() => setShowOlder(!showOlder)}
          >
            {showOlder ? gt`Hide older completed` : gt`Show older completed`}
          </Button>
        )}
        {selected && (
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setSelection(null)}
          >{gt`Clear selection`}</Button>
        )}
      </div>
      {items.length === 0 ? (
        <p className="text-sm text-muted-foreground">{gt`No work items yet.`}</p>
      ) : (
        <div
          ref={canvas}
          className="max-h-[65vh] overflow-auto overscroll-contain p-1"
          tabIndex={0}
          role="region"
          aria-label={gt`Scrollable dependency map`}
        >
          <div className="relative" style={{ width: graph.width, height: graph.height }}>
            <div
              aria-hidden="true"
              className="pointer-events-none absolute top-0 bottom-0 border-l border-primary/45 transition-[left] duration-700 motion-reduce:transition-none"
              style={{ left: nowX }}
            >
              <span className="absolute -translate-x-1/2 bg-background px-1 text-xs font-semibold whitespace-nowrap text-primary">
                {pending.length ? gt`Now` : gt`Finished`}
              </span>
            </div>
            <svg aria-hidden="true" className="pointer-events-none absolute inset-0 size-full">
              {graph.nodes.flatMap((to) =>
                (graph.parents.get(to.item.id) ?? []).flatMap((id) => {
                  const from = positions.get(id);
                  if (!from) return [];
                  const x1 = from.x + 176,
                    x2 = to.x,
                    y1 = from.y + 36,
                    y2 = to.y + 36;
                  const bend = x2 > x1 ? (x1 + x2) / 2 : x1 + 32;
                  const d = `M${x1} ${y1} C${bend} ${y1} ${bend} ${y2} ${x2} ${y2}`;
                  const inUp = (to.item.id === selected?.id || up.has(to.item.id)) && up.has(id);
                  const inDown = (id === selected?.id || down.has(id)) && down.has(to.item.id);
                  const hit = inUp || inDown;
                  return (
                    <g key={`${id}:${to.item.id}`}>
                      <path
                        d={d}
                        fill="none"
                        strokeWidth="2"
                        className={cn(
                          from.item.status === "completed"
                            ? "stroke-muted-foreground"
                            : "stroke-border",
                          selected && !hit && "opacity-35",
                        )}
                        strokeDasharray={from.item.status === "completed" ? undefined : "4 5"}
                      />
                      {hit && (
                        <path
                          key={selected?.id}
                          d={d}
                          pathLength={1}
                          fill="none"
                          strokeWidth="2.5"
                          strokeDasharray="1"
                          data-roadmap-trace=""
                          className="stroke-primary"
                          style={{
                            animationDelay: `${Math.max(0, (inUp ? up.get(id) : down.get(to.item.id)) ?? 1) * 100 - 100}ms`,
                          }}
                        />
                      )}
                    </g>
                  );
                }),
              )}
            </svg>
            {graph.nodes.map((node) => (
              <MapNode
                locked={(graph.parents.get(node.item.id) ?? []).some(
                  (id) => positions.get(id)?.item.status !== "completed",
                )}
                key={node.item.id}
                {...node}
                label={labelFor(node.item)}
                selected={selected?.id === node.item.id}
                dimmed={
                  !!selected &&
                  node.item.id !== selected.id &&
                  !up.has(node.item.id) &&
                  !down.has(node.item.id)
                }
                onPick={() => setSelection(selected?.id === node.item.id ? null : node.item.id)}
              />
            ))}
          </div>
        </div>
      )}
      <div className="mt-3 border-t pt-3" aria-live="polite">
        {selected ? (
          <>
            <div className="flex flex-wrap items-center gap-3">
              <strong className="text-sm">{roadmapItemTitle(selected.title, selected.id)}</strong>
              <span
                className={
                  selected.status === "stalled"
                    ? "text-sm text-warning"
                    : "text-sm text-muted-foreground"
                }
              >
                {labelFor(selected)}
              </span>
              {ownerLink && (
                <Link {...ownerLink} className="text-sm text-primary underline underline-offset-4">
                  {selected.ownerArchived ? gt`View archived chat` : gt`Open chat`}
                </Link>
              )}
              {selected.childThreadId && (
                <Link
                  to="/$environmentId/$threadId"
                  params={{ environmentId, threadId: selected.childThreadId }}
                  className="text-sm text-primary underline underline-offset-4"
                >{gt`Open coding chat`}</Link>
              )}
            </div>
            {positions.get(selected.id)?.cycle && (
              <p className="mt-2 text-sm text-warning-foreground">{gt`Dependency cycle or a dependency on a cycle.`}</p>
            )}
            <div className="mt-3 grid gap-4 sm:grid-cols-2">
              {[
                { title: gt`Needs first`, ids: graph.parents.get(selected.id) ?? [] },
                { title: gt`Unlocks`, ids: graph.children.get(selected.id) ?? [] },
              ].map(({ title, ids }) => (
                <div key={title}>
                  <p className="mb-1 text-xs text-muted-foreground">{title}</p>
                  {ids.length === 0 && (
                    <p className="text-sm text-muted-foreground">{gt`Nothing`}</p>
                  )}
                  {ids.map((id) => {
                    const item = graph.all.get(id);
                    return item ? (
                      <div key={id}>
                        <Button variant="link" size="sm-multiline" onClick={() => pick(id)}>
                          {roadmapItemTitle(item.title, item.id)} ({labelFor(item)})
                        </Button>
                      </div>
                    ) : (
                      <p
                        key={id}
                        className="text-sm text-muted-foreground"
                      >{gt`Unavailable dependency: ${id}`}</p>
                    );
                  })}
                </div>
              ))}
            </div>
          </>
        ) : (
          <p className="text-sm text-muted-foreground">{gt`Select a step to trace what it needs and what it unlocks. Press Escape to clear.`}</p>
        )}
      </div>
    </section>
  );
}
