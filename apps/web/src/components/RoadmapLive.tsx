import type { DeliveryLoopView, EnvironmentId, RoadmapItem } from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import { useGT } from "gt-react";
import { CheckIcon } from "lucide-react";
import { useId, useState } from "react";

import { useThreadShell } from "../state/entities";
import { deliveryProgress, roadmapItemTitle } from "../state/roadmap";
import { RoadmapFiles } from "./RoadmapFiles";

export function ciActivity(loop: DeliveryLoopView, gt: ReturnType<typeof useGT>) {
  if (loop.ciObservation === "none") return gt`No CI configured`;
  if (loop.ciObservation === "unavailable") return gt`CI status unavailable`;
  return loop.ciObservation === "pending" ? gt`CI running` : gt`CI`;
}

export function RoadmapLive({
  items,
  environmentId,
}: {
  items: readonly RoadmapItem[];
  environmentId: EnvironmentId;
}) {
  const gt = useGT();
  const [expanded, setExpanded] = useState<string | null>(null);
  const [openedAt] = useState(() => Date.now());
  const [showOlder, setShowOlder] = useState(false);
  const recent = new Set(
    items
      .filter(
        (item) =>
          item.status === "completed" && Date.parse(item.updatedAt ?? "") >= openedAt - 86400000,
      )
      .sort((a, b) => (b.updatedAt ?? "").localeCompare(a.updatedAt ?? ""))
      .slice(0, 8)
      .map((item) => item.id),
  );
  const isOlder = (item: RoadmapItem) =>
    !recent.has(item.id) && ["completed", "cancelled", "superseded"].includes(item.status);
  const current = items.filter((item) => !isOlder(item));
  const older = items.filter(isOlder);
  return (
    <section aria-label={gt`Live`} className="min-w-0">
      <h3 className="mb-3 text-lg font-semibold">{gt`Live`}</h3>
      {current.length === 0 && (
        <p className="py-3 text-sm text-muted-foreground">{gt`No active work.`}</p>
      )}
      {current.map((item) => (
        <LiveRow
          key={item.id}
          item={item}
          environmentId={environmentId}
          expanded={expanded === item.id}
          onToggle={() => setExpanded(expanded === item.id ? null : item.id)}
        />
      ))}
      {older.length > 0 && (
        <details className="mt-4" onToggle={(event) => setShowOlder(event.currentTarget.open)}>
          <summary className="cursor-pointer text-sm text-muted-foreground">
            {gt`Older work`} ({older.length})
          </summary>
          <div className="mt-2">
            {showOlder &&
              older.map((item) => (
                <LiveRow
                  key={item.id}
                  item={item}
                  environmentId={environmentId}
                  expanded={expanded === item.id}
                  onToggle={() => setExpanded(expanded === item.id ? null : item.id)}
                />
              ))}
          </div>
        </details>
      )}
    </section>
  );
}

function LiveRow({
  item,
  environmentId,
  expanded,
  onToggle,
}: {
  item: RoadmapItem;
  environmentId: EnvironmentId;
  expanded: boolean;
  onToggle: () => void;
}) {
  const gt = useGT();
  const detailId = useId();
  const threadId = item.childThreadId ?? null;
  const child = useThreadShell(threadId ? { environmentId, threadId } : null);
  const needsYou = item.status === "stalled";
  const noCi = item.status === "completed" && item.loop?.noCiConfirmed;
  const done = item.loop?.stage === "done" || !!noCi;
  const stage = item.loop ? deliveryProgress(item.loop.stage).index : 0;
  const index = noCi ? 3 : stage === 1 && !item.loop?.publishedSha ? 0 : Math.max(0, stage);
  const finished = child?.latestRun?.status === "completed" || item.childStatus === "completed";
  const labels = [gt`Coding`, gt`Pushed`, gt`CI`, gt`Done`];
  let activity = gt`Waiting to start`;
  if (item.status === "active") activity = item.loop ? gt`Coding` : gt`In progress`;
  if (item.status === "blocked") activity = item.waitsOn || gt`Blocked`;
  if (child?.runtime?.status === "running") activity = gt`Coding in progress`;
  if (child?.runtime?.status === "starting" || child?.runtime?.status === "preparing")
    activity = gt`Starting coding agent`;
  if (child?.runtime?.status === "queued") activity = gt`Coding queued`;
  if (child?.runtime?.status === "waiting") activity = gt`Waiting`;
  if (finished && index === 0) activity = gt`Coding finished, not confirmed shipped`;
  if (item.loop?.stage === "reviewing") activity = gt`Reviewing changes`;
  if (item.loop?.stage === "fixing") activity = gt`Fixing changes`;
  if (item.loop?.stage === "publishing") activity = gt`Publishing changes`;
  if (item.loop?.stage === "ci") activity = ciActivity(item.loop, gt);
  if (item.loop?.ci?.status === "failed") activity = gt`CI failed`;
  if (done) activity = noCi ? gt`Pushed, no CI` : gt`Shipped`;
  if (item.status === "completed" && !done) activity = gt`Completed; shipping not confirmed`;
  if (item.status === "paused") activity = gt`Paused`;
  if (item.status === "cancelled" || item.loop?.stage === "cancelled") activity = gt`Cancelled`;
  if (item.status === "superseded") activity = gt`Superseded`;
  if (item.loopUnreadable) activity = gt`Delivery loop unreadable`;
  if (needsYou) activity = gt`Needs you`;
  if (needsYou && child?.hasPendingApprovals) activity = gt`Needs you: approval requested`;
  if (needsYou && child?.hasPendingUserInput) activity = gt`Needs you: question waiting`;
  const color = needsYou ? "text-warning" : done ? "text-success" : "text-muted-foreground";
  return (
    <div className="min-w-0 border-t last:border-b">
      <button
        type="button"
        aria-expanded={expanded}
        aria-controls={detailId}
        onClick={onToggle}
        className="grid w-full cursor-pointer grid-cols-1 items-center gap-3 px-1 py-3.5 text-left -outline-offset-2 focus-visible:outline-2 focus-visible:outline-ring min-[600px]:grid-cols-[minmax(0,1fr)_270px] min-[600px]:gap-5"
      >
        <span className="min-w-0">
          <span className="block truncate font-medium">
            {roadmapItemTitle(item.title, item.id)}
          </span>
          <span className={`block truncate text-sm ${color}`}>
            {activity}
            {done && item.loop?.publishedSha ? ` · ${item.loop.publishedSha.slice(0, 7)}` : ""}
          </span>
        </span>
        <span className="relative block h-10" role="group" aria-label={gt`Delivery stages`}>
          <span className="absolute top-2 right-[12.5%] left-[12.5%] h-0.5 bg-border" />
          <span
            className={`absolute top-2 right-[12.5%] left-[12.5%] h-0.5 origin-left transition-transform duration-700 motion-reduce:transition-none ${needsYou ? "bg-warning" : done ? "bg-success" : "bg-primary"}`}
            style={{ transform: `scaleX(${index / 3})` }}
          />
          <span className="relative grid grid-cols-4">
            {labels.map((label, position) => {
              const skipped = noCi && position === 2;
              const past = !skipped && (position < index || done);
              const active = position === index && !done && !!item.loop && stage >= 0;
              return (
                <span
                  key={label}
                  aria-current={active ? "step" : undefined}
                  className={`flex flex-col items-center gap-1 text-xs ${active ? "font-medium text-foreground" : "text-muted-foreground"}`}
                >
                  <span
                    className={`grid size-[18px] place-items-center rounded-full border-2 bg-background transition-[background-color,border-color,transform] duration-300 motion-reduce:transition-none ${past ? (needsYou ? "border-warning bg-warning" : done ? "border-success bg-success" : "border-primary bg-primary") : active ? (needsYou ? "scale-110 border-4 border-warning" : "scale-110 border-4 border-primary") : "border-border"}`}
                  >
                    {skipped && <span aria-hidden="true">−</span>}
                    {past && (
                      <CheckIcon aria-hidden className="size-2.5 text-background" strokeWidth={3} />
                    )}
                  </span>
                  {label}
                </span>
              );
            })}
          </span>
        </span>
      </button>
      <div id={detailId} hidden={!expanded} className="min-w-0 pb-4">
        {expanded && (
          <>
            {threadId ? (
              <>
                <Link
                  to="/$environmentId/$threadId"
                  params={{ environmentId, threadId }}
                  className="mb-3 inline-block text-sm text-primary hover:underline"
                >{gt`Open coding chat`}</Link>
                <RoadmapFiles environmentId={environmentId} threadId={threadId} />
              </>
            ) : (
              <p className="text-sm text-muted-foreground">{gt`No coding chat linked.`}</p>
            )}
          </>
        )}
      </div>
    </div>
  );
}
