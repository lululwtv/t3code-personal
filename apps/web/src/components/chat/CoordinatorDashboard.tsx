import { useAtomValue } from "@effect/atom-react";
import { useNavigate } from "@tanstack/react-router";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { readComposerDraftPrompt, useComposerDraftStore } from "../../composerDraftStore";
import { useProjects, useThreadShells } from "../../state/entities";
import { useState } from "react";
import { useGT } from "gt-react";
import { useEnvironmentShellHasSnapshot, useEnvironmentShellStatus } from "../../state/shell";
import { coordinatorRequestPrompt } from "./coordinatorTasks";
import { useCoordinatorRecords } from "../../state/coordinatorRecords";
import { serverEnvironment } from "../../state/server";
import { CoordinatorTasksPanel } from "./CoordinatorTasksPanel";
import { coordinatorTasks, type CoordinatorBindings } from "./coordinatorTasks";

export function CoordinatorDashboard(props: {
  readonly environmentId: EnvironmentId;
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
}) {
  const settings = useAtomValue(serverEnvironment.settingsValueAtom(props.environmentId));
  const allShells = useThreadShells();
  const projects = useProjects();
  const bootstrapped = useEnvironmentShellHasSnapshot(props.environmentId);
  const shellStatus = useEnvironmentShellStatus(props.environmentId);
  const gt = useGT();
  const [requestError, setRequestError] = useState<{
    environmentId: EnvironmentId;
    threadId: ThreadId;
    text: string;
  } | null>(null);
  const setPrompt = useComposerDraftStore((store) => store.setPrompt);
  const navigate = useNavigate();
  const bindings: CoordinatorBindings = {
    environmentId: props.environmentId,
    globalMainThreadId: settings?.globalMainThreadId ?? null,
    projectMainThreadIds: settings?.projectMainThreadIds ?? {},
  };
  const scope =
    bindings.globalMainThreadId === props.threadId
      ? { kind: "global" as const }
      : { kind: "project" as const, projectId: props.projectId };
  const bound =
    bindings.globalMainThreadId === props.threadId ||
    bindings.projectMainThreadIds[props.projectId] === props.threadId;
  const mainIds = !bound
    ? []
    : scope.kind === "global"
      ? [bindings.globalMainThreadId, ...Object.values(bindings.projectMainThreadIds)].filter(
          (id): id is ThreadId => id !== null,
        )
      : [props.threadId];
  const records = useCoordinatorRecords(props.environmentId, mainIds);
  const shells = new Map(
    allShells
      .filter((shell) => shell.environmentId === props.environmentId)
      .map((shell) => [shell.id, shell.source]),
  );
  for (const shell of records.threads) if (!shells.has(shell.id)) shells.set(shell.id, shell);
  const tasks = coordinatorTasks({
    bindings,
    scope,
    threads: [...shells.values()],
    subagents: records.subagents,
    remoteThreads: allShells,
  });
  if (!bound) return null;
  return (
    <CoordinatorTasksPanel
      key={props.threadId}
      environmentId={props.environmentId}
      bindings={bindings}
      scope={scope}
      tasks={tasks}
      projects={projects
        .filter((project) => project.environmentId === props.environmentId)
        .map((project) => ({ id: project.id, title: project.title }))}
      loading={!bootstrapped || (records.loadedMainCount === 0 && records.pending)}
      partial={records.missingMainCount > 0}
      loadedMainCount={records.loadedMainCount}
      missingMainCount={records.missingMainCount}
      failedMainCount={records.failedMainCount}
      actionError={
        requestError?.environmentId === props.environmentId &&
        requestError.threadId === props.threadId
          ? requestError.text
          : null
      }
      error={
        bootstrapped && shellStatus !== "live"
          ? gt`Task status is unavailable while this environment reconnects.`
          : null
      }
      actions={{
        openThread: (environmentId, threadId) => {
          void navigate({ to: "/$environmentId/$threadId", params: { environmentId, threadId } });
        },
        createChild: ({ environmentId, parentThreadId, role }) => {
          const target = scopeThreadRef(environmentId, parentThreadId);
          const existing = readComposerDraftPrompt(target);
          if (existing === null) {
            setRequestError({
              environmentId,
              threadId: parentThreadId,
              text: gt`The main chat composer is not ready. Try again when it has loaded.`,
            });
            return;
          }
          setRequestError(null);
          const prompt = coordinatorRequestPrompt(existing, role);
          if (prompt !== existing) setPrompt(target, prompt);
          void navigate({
            to: "/$environmentId/$threadId",
            params: { environmentId, threadId: parentThreadId },
          });
        },
      }}
    />
  );
}
