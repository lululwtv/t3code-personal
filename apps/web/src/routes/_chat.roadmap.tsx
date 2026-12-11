import { createEnvironmentRpcQueryAtomFamily } from "@t3tools/client-runtime/state/runtime";
import { WS_METHODS, type EnvironmentId } from "@t3tools/contracts";
import { createFileRoute, Link } from "@tanstack/react-router";
import { T, useGT } from "gt-react";

import { SidebarInset } from "../components/ui/sidebar";
import { connectionAtomRuntime } from "../connection/runtime";
import { groupRoadmap, roadmapOutcome, roadmapOwnerLink } from "../state/roadmap";
import { useEnvironments } from "../state/environments";
import { useEnvironmentQuery } from "../state/query";

const roadmap = createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
  label: "environment-data:roadmap",
  tag: WS_METHODS.roadmapList,
  refreshIntervalMs: 30_000,
});

export const Route = createFileRoute("/_chat/roadmap")({ component: RoadmapPage });

function RoadmapPage() {
  const { environments, isReady } = useEnvironments();
  return (
    <SidebarInset className="h-dvh min-w-0 overflow-auto">
      <div className="p-4 sm:p-6">
        <h1 className="mb-4 text-xl font-semibold">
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
  const { data, error } = useEnvironmentQuery(roadmap({ environmentId, input: {} }));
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
      {data?.length === 0 && (
        <p className="text-sm text-muted-foreground">
          <T>No work items yet.</T>
        </p>
      )}
      {groupRoadmap(data ?? []).map(({ project, items }) => (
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
                    return (
                      <li
                        key={item.id}
                        className="rounded-md border bg-card p-2 text-sm wrap-break-word"
                      >
                        {ownerLink ? (
                          <Link className="hover:underline" {...ownerLink}>
                            {item.title}
                          </Link>
                        ) : (
                          <span>{item.title}</span>
                        )}
                        {outcome && (
                          <p className="mt-1 text-xs text-muted-foreground">
                            {outcome === "cancelled" ? <T>Cancelled</T> : <T>Superseded</T>}
                          </p>
                        )}
                        {item.waitsOn && (
                          <p className="mt-1 text-xs text-muted-foreground">
                            <T>Waits on</T> {item.waitsOn}
                          </p>
                        )}
                        {item.ticket && (
                          <p className="mt-1 text-xs text-muted-foreground">{item.ticket.key}</p>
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
