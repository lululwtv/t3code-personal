import {
  AuthDiagnosticsReadScope,
  AuthOrchestrationReadScope,
  type DeliveryLoopView,
  type EnvironmentId,
  type ThreadUsageTotals,
} from "@t3tools/contracts";
import { parseUrl } from "@t3tools/shared/url";
import { formatTokens } from "@t3tools/shared/usageFormat";
import { createFileRoute, Link } from "@tanstack/react-router";
import { T, useGT, useLocale } from "gt-react";
import { ExternalLinkIcon } from "lucide-react";
import { useState } from "react";

import { ciActivity, RoadmapLive } from "../components/RoadmapLive";
import { RoadmapMap } from "../components/RoadmapMap";
import { Button } from "../components/ui/button";
import { SharedTooltipTrigger } from "../components/ui/shared-tooltip";
import { SidebarInset } from "../components/ui/sidebar";
import { orchestrationEnvironment } from "../state/orchestration";
import { useQuietThreadShells } from "../state/entities";
import {
  deliveryFixRounds,
  deliveryProgress,
  deliverySteps,
  groupRoadmap,
  roadmapOutcome,
  roadmapOwnerLink,
  roadmapDisplayItem,
  roadmapOwners,
  roadmapItemTitle,
  threadTokenSummary,
} from "../state/roadmap";
import { useEnvironments } from "../state/environments";
import { useEnvironmentQuery } from "../state/query";
import { useEnvironmentScope } from "../state/session";

export const Route = createFileRoute("/_chat/roadmap")({ component: RoadmapPage });

function RoadmapPage() {
  const { environments, isReady } = useEnvironments();
  return (
    <SidebarInset className="h-dvh min-w-0 overflow-hidden">
      <div className="min-h-0 overflow-x-hidden overflow-y-auto px-4 pb-4 sm:px-6 sm:pb-6">
        <h1 className="bg-background pt-4 pb-4 text-xl font-semibold max-md:sticky max-md:top-0 max-md:z-10 max-md:ps-10 sm:pt-6">
          <T>Roadmap</T>
        </h1>
        {environments.length === 0 && (
          <p className="text-sm text-muted-foreground">
            {isReady ? <T>No environments available.</T> : <T>Loading environments…</T>}
          </p>
        )}
        {environments.map(({ environmentId, label }) => (
          <EnvironmentRoadmap
            key={environmentId}
            environmentId={environmentId}
            label={environments.length > 1 ? label : null}
          />
        ))}
      </div>
    </SidebarInset>
  );
}

function EnvironmentRoadmap({
  environmentId,
  label,
}: {
  environmentId: EnvironmentId;
  label: string | null;
}) {
  const gt = useGT();
  const { data, error } = useEnvironmentQuery(
    orchestrationEnvironment.roadmap({ environmentId, input: {} }),
  );
  const groups = groupRoadmap(data ?? []);
  const shells = useQuietThreadShells();
  const pending = new Set(
    shells
      .filter(
        (thread) =>
          thread.environmentId === environmentId &&
          (thread.hasPendingApprovals || thread.hasPendingUserInput),
      )
      .map((thread) => thread.id),
  );
  const displayItems =
    data?.map((item) =>
      roadmapDisplayItem(item, !!item.childThreadId && pending.has(item.childThreadId)),
    ) ?? [];
  const { firstItem, batches } = roadmapOwners(groups);
  const [showUsage, setShowUsage] = useState(false);
  const diagnostics = useEnvironmentScope(environmentId, AuthDiagnosticsReadScope);
  const orchestration = useEnvironmentScope(environmentId, AuthOrchestrationReadScope);
  const canShow = diagnostics && orchestration && batches.length > 0;
  const usage = useEnvironmentQuery(
    canShow && showUsage
      ? orchestrationEnvironment.roadmapUsage({ environmentId, input: batches })
      : null,
  );
  const totals = new Map(usage.data?.map((row) => [row.threadId, row]));
  const columns = [gt`Scoped / Queued`, gt`In progress`, gt`Blocked`, gt`Paused`, gt`Done`];
  return (
    <div className="mb-6 space-y-4">
      {label && <h2 className="text-sm font-semibold">{label}</h2>}
      {error && (
        <p role="alert" className="text-sm text-destructive">
          {error}
        </p>
      )}
      {!error && !data && (
        <p role="status">
          <T>Loading roadmap…</T>
        </p>
      )}
      {!error && data?.length === 0 && (
        <p className="text-sm text-muted-foreground">
          <T>No work items yet.</T>
        </p>
      )}
      {data && data.length > 0 && (
        <>
          <RoadmapLive environmentId={environmentId} items={displayItems} />
          <RoadmapMap environmentId={environmentId} items={displayItems} />
        </>
      )}
      {canShow && (
        <div className="flex flex-wrap items-center gap-2">
          <Button
            variant="outline"
            size="compact"
            aria-pressed={showUsage}
            onClick={() => setShowUsage(!showUsage)}
          >
            {gt`Thread tokens`}
          </Button>
          {showUsage && (
            <Button
              variant="ghost-muted"
              size="compact"
              disabled={usage.isPending}
              onClick={usage.refresh}
            >
              {usage.isPending ? gt`Loading…` : gt`Refresh`}
            </Button>
          )}
          {usage.error && (
            <span
              role="status"
              className="text-xs text-muted-foreground"
            >{gt`Thread usage unavailable`}</span>
          )}
        </div>
      )}
      {groups.map(({ project, items }) => (
        <section key={project?.id ?? ""} className="space-y-2">
          <h3 className="font-medium">{project?.title ?? gt`No project`}</h3>
          <div className="grid auto-cols-[minmax(11rem,1fr)] grid-flow-col gap-2 overflow-x-auto pb-2">
            {columns.map((title, index) => (
              <div key={title} className="min-w-0 rounded-lg border bg-muted/30 p-2">
                <h4 className="mb-2 text-sm font-medium">{title}</h4>
                <ul className="space-y-2">
                  {items[index]?.map((item) => {
                    const ownerLink = roadmapOwnerLink(environmentId, item);
                    const outcome = roadmapOutcome(item.status);
                    const title = roadmapItemTitle(item.title, item.id);
                    return (
                      <li
                        key={item.id}
                        className="rounded-md border bg-card p-2 text-sm wrap-break-word"
                      >
                        {ownerLink ? (
                          <Link className="hover:underline" {...ownerLink}>
                            {title}
                          </Link>
                        ) : (
                          <span>{title}</span>
                        )}
                        {outcome && (
                          <p className="mt-1 text-xs text-muted-foreground">
                            {outcome === "cancelled" ? <T>Cancelled</T> : <T>Superseded</T>}
                          </p>
                        )}
                        {item.loopUnreadable ? (
                          <p className="mt-1 text-xs text-destructive">
                            <T>Delivery loop unreadable</T>
                          </p>
                        ) : item.loop ? (
                          <DeliveryProgress loop={item.loop} />
                        ) : null}
                        {item.waitsOn && (
                          <p className="mt-1 text-xs text-muted-foreground">
                            <T>Waits on</T> {item.waitsOn}
                          </p>
                        )}
                        {item.ticket && (
                          <p className="mt-1 text-xs text-muted-foreground">{item.ticket.key}</p>
                        )}
                        {usage.isSuccess &&
                          item.threadId &&
                          firstItem.get(item.threadId) === item.id && (
                            <ThreadTokens row={totals.get(item.threadId)} />
                          )}
                      </li>
                    );
                  })}
                </ul>
              </div>
            ))}
          </div>
        </section>
      ))}
    </div>
  );
}

function ThreadTokens({ row }: { row: ThreadUsageTotals | undefined }) {
  const gt = useGT();
  const locale = useLocale();
  if (!row || row.completedTurns === 0) {
    return (
      <p className="mt-1 text-xs text-muted-foreground">
        {row ? <T>No completed turns yet.</T> : gt`Thread usage unavailable`}
      </p>
    );
  }
  const { reported, missing } = threadTokenSummary(row);
  const fields = [
    [gt`Input`, row.inputTokens, row.inputTurns],
    [gt`Cached input`, row.cachedInputTokens, row.cachedInputTurns],
    [gt({ context: "output tokens" })`Output`, row.outputTokens, row.outputTurns],
  ] as const;
  return (
    <details className="mt-2 text-xs text-muted-foreground tabular-nums">
      <summary className="cursor-pointer hover:text-foreground">
        {gt`Thread tokens`}{" "}
        <strong>{reported === null ? gt`Unavailable` : formatTokens(reported)}</strong>
        {row.partialTurns > 0 && (
          <span className="block">
            {gt`Partial turns`} {row.partialTurns}
          </span>
        )}
        {missing > 0 && (
          <span className="block">
            {gt`Missing turns`} {missing}
          </span>
        )}
      </summary>
      <p className="mt-1">
        {gt`Complete turns`} {row.completeTurns}/{row.completedTurns}
      </p>
      <dl>
        {fields.map(([label, value, turns]) => (
          <div key={label} className="flex flex-wrap justify-between gap-x-1">
            <dt>{label}</dt>
            <dd>
              {value?.toLocaleString(locale) ?? gt`Unavailable`}{" "}
              {turns < row.completedTurns && `(${turns}/${row.completedTurns})`}
            </dd>
          </div>
        ))}
      </dl>
    </details>
  );
}

function DeliveryProgress({ loop }: { loop: DeliveryLoopView }) {
  const gt = useGT();
  const { current, index } = deliveryProgress(loop.stage);
  const labels = {
    coding: gt`Coding`,
    publishing: gt`Publish`,
    ci: ciActivity(loop, gt),
    done: gt`Done`,
    escalated: gt`Escalated`,
    cancelled: gt`Cancelled`,
  };
  const url = loop.ci?.url ? parseUrl(loop.ci.url) : null;
  const ci = loop.ci?.status === "passed" ? gt`CI passed` : gt`CI failed`;
  const fixRounds = deliveryFixRounds(loop);
  return (
    <div className="mt-2 space-y-1 text-xs text-muted-foreground">
      <div className="flex flex-wrap items-baseline justify-between gap-x-2">
        <strong className={loop.stage === "escalated" ? "text-destructive" : "text-foreground"}>
          {labels[current]}
        </strong>
        {loop.headSha && (
          <SharedTooltipTrigger render={<code />} label={loop.headSha}>
            {loop.headSha.slice(0, 7)}
          </SharedTooltipTrigger>
        )}
      </div>
      <ol aria-label={gt`Delivery stages`} className="flex gap-1">
        {deliverySteps.map((step, position) => {
          const state = position === index ? "current" : position < index ? "past" : "inactive";
          return (
            <SharedTooltipTrigger
              key={step}
              label={labels[step]}
              render={
                <li
                  aria-current={state === "current" ? "step" : undefined}
                  data-state={state}
                  className="h-1 flex-1 rounded-full bg-muted-foreground/20 data-[state=current]:bg-primary data-[state=past]:bg-primary/50"
                />
              }
            >
              <span className="sr-only">{labels[step]}</span>
            </SharedTooltipTrigger>
          );
        })}
      </ol>
      <p className="tabular-nums">
        <T>CI fix rounds</T> {fixRounds.rounds}/{loop.maxRounds}
      </p>
      {fixRounds.exceeded && (
        <p className="text-destructive">
          <T>CI fix limit exceeded; delivery escalated.</T>
        </p>
      )}
      {loop.ci && (
        <p className={loop.ci.status === "failed" ? "text-destructive" : "text-foreground"}>
          {url && (url.protocol === "https:" || url.protocol === "http:") ? (
            <a
              className="inline-flex items-center gap-1 hover:underline"
              href={url.href}
              target="_blank"
              rel="noreferrer"
            >
              {ci}
              <ExternalLinkIcon aria-hidden className="size-3" />
            </a>
          ) : (
            ci
          )}
        </p>
      )}
    </div>
  );
}
