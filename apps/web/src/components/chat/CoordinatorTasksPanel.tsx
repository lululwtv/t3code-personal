import { useState } from "react";
import { T, Var, useGT } from "gt-react";
import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { Button } from "../ui/button";
import type { CoordinatorBindings, CoordinatorScope, CoordinatorTask } from "./coordinatorTasks";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { useLinkedThreadOpener } from "../../state/linkedThreadView";
import { useSideThreadTrigger } from "../../hooks/useSideThreadTrigger";

import { Tooltip, TooltipTrigger, TooltipPopup } from "../ui/tooltip";

function TaskTitle({ title }: { readonly title: string }) {
  return (
    <Tooltip>
      <TooltipTrigger render={<span className="block truncate" />}>{title}</TooltipTrigger>
      <TooltipPopup>{title}</TooltipPopup>
    </Tooltip>
  );
}

function RemoteTaskLink(props: {
  readonly environmentId: EnvironmentId;
  readonly task: CoordinatorTask;
}) {
  const opener = useLinkedThreadOpener(
    scopeThreadRef(props.environmentId, props.task.parentThreadId!),
    props.task.remoteChild,
    props.task.title,
  );
  const trigger = useSideThreadTrigger();
  return (
    <Button
      variant="link"
      className="max-w-full"
      size="compact"
      disabled={!opener}
      {...(opener ? trigger(opener.open, { panel: opener.mode === "linked" }) : {})}
    >
      <TaskTitle title={props.task.title} />
    </Button>
  );
}

/** Actions are supplied by the coordinator service; this UI never creates unlinked chats. */
export interface CoordinatorTasksActions {
  readonly openThread: (environmentId: EnvironmentId, threadId: ThreadId) => void;
  readonly createChild?: (input: {
    readonly environmentId: EnvironmentId;
    readonly parentThreadId: ThreadId;
    readonly role: "implementation" | "review";
  }) => void;
}

export function CoordinatorTasksPanel(props: {
  readonly environmentId: EnvironmentId;
  readonly bindings: CoordinatorBindings | null;
  readonly scope: CoordinatorScope;
  readonly tasks: ReadonlyArray<CoordinatorTask>;
  readonly projects: ReadonlyArray<{ readonly id: ProjectId; readonly title: string }>;
  readonly loading: boolean;
  readonly partial?: boolean;
  readonly loadedMainCount?: number;
  readonly missingMainCount?: number;
  readonly failedMainCount?: number;
  readonly error?: string | null;
  readonly actionError?: string | null;
  readonly actionPending?: boolean;
  readonly actions: CoordinatorTasksActions;
}) {
  const gt = useGT();
  const bindings = props.bindings?.environmentId === props.environmentId ? props.bindings : null;
  const mainId = bindings
    ? props.scope.kind === "global"
      ? bindings.globalMainThreadId
      : bindings.projectMainThreadIds[props.scope.projectId]
    : null;
  const [expanded, setExpanded] = useState(false);
  const active = props.tasks.filter(
    (task) =>
      (task.threadId || task.remoteChild) &&
      ["running", "waiting", "failed", "interrupted", "starting", "preparing"].includes(
        task.status,
      ),
  );
  const visible = expanded ? props.tasks : active;
  const title = props.scope.kind === "global" ? gt`All project tasks` : gt`Now`;
  return (
    <section
      aria-label={title}
      aria-busy={props.loading}
      className="min-w-0 space-y-1 border-b border-border p-3 text-sm"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="font-medium">{title}</h2>
        {mainId && (
          <Button
            variant="ghost"
            size="compact"
            onClick={() => props.actions.openThread(props.environmentId, mainId)}
          >
            <T>Open main chat</T>
          </Button>
        )}
      </div>
      {props.actionError && <p role="alert">{props.actionError}</p>}
      {!!props.failedMainCount && (
        <p role="alert">
          <T>
            Task records could not load for <Var>{props.failedMainCount}</Var> main chats.
          </T>
        </p>
      )}
      {props.error ? (
        <p role="alert">{props.error}</p>
      ) : props.loading ? (
        <p role="status" className="text-muted-foreground">
          <T>Loading tasks…</T>
        </p>
      ) : !mainId ? (
        <p className="text-muted-foreground">
          <T>No main chat is bound to this scope. Configure a coordinator to see its tasks.</T>
        </p>
      ) : (
        <>
          {props.scope.kind === "global" && (
            <nav aria-label={gt`Project main chats`} className="flex flex-wrap gap-2">
              {props.projects.map((project) => {
                const id = bindings?.projectMainThreadIds[project.id];
                return id ? (
                  <Button
                    key={project.id}
                    variant="outline"
                    size="compact"
                    onClick={() => props.actions.openThread(props.environmentId, id)}
                  >
                    {project.title}
                  </Button>
                ) : null;
              })}
            </nav>
          )}
          {visible.length === 0 ? (
            <p className="text-xs text-muted-foreground">
              <T>Nothing running</T>
            </p>
          ) : (
            <ul className="max-h-64 overflow-x-hidden overflow-y-auto">
              {visible.map((task) => (
                <li key={task.key} className="flex items-center gap-2">
                  <div className="min-w-0 flex-1">
                    {task.remoteChild && task.parentThreadId ? (
                      <RemoteTaskLink environmentId={props.environmentId} task={task} />
                    ) : task.threadId ? (
                      <Button
                        variant="link"
                        className="max-w-full"
                        size="compact"
                        onClick={() =>
                          props.actions.openThread(props.environmentId, task.threadId!)
                        }
                      >
                        <TaskTitle title={task.title} />
                      </Button>
                    ) : (
                      <TaskTitle title={task.title} />
                    )}
                    {props.scope.kind === "global" && (
                      <p className="text-xs text-muted-foreground">
                        {props.projects.find((project) => project.id === task.projectId)?.title ??
                          task.projectId}
                      </p>
                    )}
                  </div>
                  <span className="shrink-0 rounded-full bg-muted px-2 py-0.5 text-xs text-muted-foreground">
                    {task.status}
                  </span>
                </li>
              ))}
            </ul>
          )}
          {active.length < props.tasks.length && (
            <Button
              variant="ghost"
              size="compact"
              aria-expanded={expanded}
              onClick={() => setExpanded(!expanded)}
            >
              {expanded ? (
                <T>Show less</T>
              ) : (
                <T>
                  Show all (<Var>{props.tasks.length}</Var>)
                </T>
              )}
            </Button>
          )}
          <div className="flex flex-wrap gap-2">
            <Button
              variant="outline"
              size="compact"
              disabled={!props.actions.createChild || props.actionPending}
              onClick={() =>
                props.actions.createChild?.({
                  environmentId: props.environmentId,
                  parentThreadId: mainId,
                  role: "implementation",
                })
              }
            >
              <T>Draft coding request</T>
            </Button>
            <Button
              variant="outline"
              size="compact"
              disabled={!props.actions.createChild || props.actionPending}
              onClick={() =>
                props.actions.createChild?.({
                  environmentId: props.environmentId,
                  parentThreadId: mainId,
                  role: "review",
                })
              }
            >
              <T>Draft review request</T>
            </Button>
          </div>
          {!props.actions.createChild && (
            <p className="text-xs text-muted-foreground">
              <T>Task creation is not available on this server. Use the main chat.</T>
            </p>
          )}
        </>
      )}
    </section>
  );
}
