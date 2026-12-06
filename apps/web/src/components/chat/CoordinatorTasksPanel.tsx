import { T, Var, useGT } from "gt-react";
import type { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { Button } from "../ui/button";
import type { CoordinatorBindings, CoordinatorScope, CoordinatorTask } from "./coordinatorTasks";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { useLinkedThreadOpener } from "../../state/linkedThreadView";
import { useSideThreadTrigger } from "../../hooks/useSideThreadTrigger";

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
      size="sm"
      disabled={!opener}
      {...(opener ? trigger(opener.open, { panel: opener.mode === "linked" }) : {})}
    >
      {props.task.title}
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
  const completed = props.tasks.filter((task) => task.status === "completed").length;
  const total = props.tasks.length;
  const title = props.scope.kind === "global" ? gt`All project tasks` : gt`Project tasks`;
  return (
    <section
      aria-label={title}
      aria-busy={props.loading}
      className="space-y-3 border-b border-border p-4 text-sm"
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="font-medium">{title}</h2>
        {mainId && (
          <Button
            variant="ghost"
            size="sm"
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
          <div className="flex items-center gap-3">
            <progress
              aria-label={gt`Completed shown tasks`}
              max={Math.max(1, total)}
              value={completed}
              className="h-2 min-w-0 flex-1 accent-primary"
            />
            <span className="text-muted-foreground">
              {props.partial ? (
                <T>
                  <Var>{completed}</Var> of <Var>{total}</Var> shown tasks complete
                </T>
              ) : (
                <T>
                  <Var>{completed}</Var> of <Var>{total}</Var> complete
                </T>
              )}
            </span>
          </div>
          {props.partial && (
            <p className="text-xs text-muted-foreground">
              <T>
                Some main-chat records are still loading or unavailable. Counts include loaded task
                records and visible descendant chats.
              </T>
            </p>
          )}
          {props.loadedMainCount !== undefined && props.missingMainCount !== undefined && (
            <p className="text-xs text-muted-foreground">
              <T>
                Main chat records loaded: <Var>{props.loadedMainCount}</Var>. Still missing:{" "}
                <Var>{props.missingMainCount}</Var>.
              </T>
            </p>
          )}
          {props.scope.kind === "global" && (
            <nav aria-label={gt`Project main chats`} className="flex flex-wrap gap-2">
              {props.projects.map((project) => {
                const id = bindings?.projectMainThreadIds[project.id];
                return id ? (
                  <Button
                    key={project.id}
                    variant="outline"
                    size="sm"
                    onClick={() => props.actions.openThread(props.environmentId, id)}
                  >
                    {project.title}
                  </Button>
                ) : null;
              })}
            </nav>
          )}
          {total === 0 ? (
            <p className="text-muted-foreground">
              {props.partial ? (
                <T>No task records are available yet.</T>
              ) : (
                <T>No tasks yet. Start coding or request a review from the main chat.</T>
              )}
            </p>
          ) : (
            <ul className="max-h-64 space-y-2 overflow-auto">
              {props.tasks.map((task) => (
                <li key={task.key} className="flex items-start justify-between gap-3">
                  <div className="min-w-0">
                    {task.remoteChild && task.parentThreadId ? (
                      <RemoteTaskLink environmentId={props.environmentId} task={task} />
                    ) : task.threadId ? (
                      <Button
                        variant="link"
                        size="sm"
                        onClick={() =>
                          props.actions.openThread(props.environmentId, task.threadId!)
                        }
                      >
                        {task.title}
                      </Button>
                    ) : (
                      <span>{task.title}</span>
                    )}
                    {props.scope.kind === "global" && (
                      <p className="text-xs text-muted-foreground">
                        {props.projects.find((project) => project.id === task.projectId)?.title ??
                          task.projectId}
                      </p>
                    )}
                    {task.progress && (
                      <p className="break-words text-xs text-muted-foreground">{task.progress}</p>
                    )}
                  </div>
                  <span className="shrink-0 text-xs text-muted-foreground">{task.status}</span>
                </li>
              ))}
            </ul>
          )}
          <div className="flex flex-wrap gap-2">
            <Button
              variant="outline"
              size="sm"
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
              size="sm"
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
