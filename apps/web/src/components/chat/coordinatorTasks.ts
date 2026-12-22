import type {
  EnvironmentId,
  OrchestrationV2Subagent,
  OrchestrationV2ThreadShell,
  OrchestrationV2RemoteTaskChild,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts";
import { scopedThreadKey, scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";
import { delegatedChildIsWorking } from "@t3tools/client-runtime/state/models";
import { msg } from "gt-react";
import { m } from "../../i18n/messages";
import * as DateTime from "effect/DateTime";

/** Server-owned, per-environment bindings. Never infer roles from chat titles. */
export interface CoordinatorBindings {
  readonly environmentId: EnvironmentId;
  readonly globalMainThreadId: ThreadId | null;
  readonly projectMainThreadIds: Readonly<Record<string, ThreadId>>;
}

export type CoordinatorScope =
  | { readonly kind: "global" }
  | {
      readonly kind: "project";
      readonly projectId: ProjectId;
    };

export function coordinatorRequestPrompt(
  existing: string,
  role: "implementation" | "review",
): string {
  const request = `Create a linked child task with role "${role}" using the configured ${role === "review" ? "reviewer" : "coder"} provider defaults. Task: `;
  if (existing.includes(request.trimEnd())) return existing;
  return existing ? `${existing}\n\n${request}` : request;
}

export interface CoordinatorTask {
  readonly key: string;
  readonly projectId: ProjectId;
  readonly title: string;
  readonly threadId: ThreadId | null;
  readonly status: OrchestrationV2Subagent["status"] | "preparing" | "starting" | "queued";
  readonly progress?: string | undefined;
  readonly parentThreadId?: ThreadId;
  readonly remoteChild?: OrchestrationV2RemoteTaskChild;
}

export function coordinatorTasks(input: {
  readonly bindings: CoordinatorBindings;
  readonly scope: CoordinatorScope;
  readonly threads: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly subagents: ReadonlyArray<OrchestrationV2Subagent>;
  readonly remoteThreads?: ReadonlyArray<EnvironmentThreadShell>;
}): CoordinatorTask[] {
  const { bindings, scope } = input;
  const mains = new Set(Object.values(bindings.projectMainThreadIds));
  const shells = new Map(input.threads.map((thread) => [thread.id, thread]));
  const belongsToMain = (
    thread: OrchestrationV2ThreadShell,
    mainId: ThreadId | null | undefined,
  ) => {
    if (!mainId) return false;
    let current: OrchestrationV2ThreadShell | undefined = thread;
    const seen = new Set<ThreadId>();
    while (current && !seen.has(current.id)) {
      if (current.id === mainId || current.lineage.rootThreadId === mainId) return true;
      seen.add(current.id);
      current = current.lineage.parentThreadId
        ? shells.get(current.lineage.parentThreadId)
        : undefined;
    }
    return false;
  };
  const inScope = (thread: OrchestrationV2ThreadShell) =>
    scope.kind === "global"
      ? belongsToMain(thread, bindings.globalMainThreadId) ||
        belongsToMain(thread, bindings.projectMainThreadIds[thread.projectId])
      : thread.projectId === scope.projectId &&
        belongsToMain(thread, bindings.projectMainThreadIds[scope.projectId]);
  const localKey = (id: ThreadId) => scopedThreadKey(scopeThreadRef(bindings.environmentId, id));
  const agentKey = (agent: OrchestrationV2Subagent) =>
    agent.remoteChild
      ? scopedThreadKey(scopeThreadRef(agent.remoteChild.environmentId, agent.remoteChild.threadId))
      : agent.childThreadId
        ? localKey(agent.childThreadId)
        : `native:${agent.threadId}:${agent.id}`;
  const rows = new Map<string, CoordinatorTask>();
  for (const thread of input.threads) {
    if (
      thread.deletedAt ||
      thread.archivedAt ||
      !inScope(thread) ||
      thread.id === bindings.globalMainThreadId ||
      mains.has(thread.id)
    )
      continue;
    rows.set(localKey(thread.id), {
      key: localKey(thread.id),
      projectId: thread.projectId,
      title: thread.title,
      threadId: thread.id,
      // A finished run does not complete the chat's task.
      status: thread.pendingRuntimeRequest
        ? "waiting"
        : (thread.activityRunStatus ??
          (thread.status === "completed" || thread.status === "rolled_back"
            ? "idle"
            : thread.status)),
    });
  }
  // Older delegate results must not overwrite a newer run of the same child.
  const latest = new Map<string, OrchestrationV2Subagent>();
  for (const agent of input.subagents) {
    const parent = shells.get(agent.threadId);
    if (!parent || parent.deletedAt || parent.archivedAt || !inScope(parent)) continue;
    const key = agentKey(agent);
    const previous = latest.get(key);
    if (
      !previous ||
      DateTime.toEpochMillis(agent.updatedAt) >= DateTime.toEpochMillis(previous.updatedAt)
    )
      latest.set(key, agent);
  }
  for (const agent of latest.values()) {
    if (
      (agent.childThreadId !== null && agent.childThreadId === bindings.globalMainThreadId) ||
      (agent.childThreadId !== null && mains.has(agent.childThreadId))
    )
      continue;
    const parent = shells.get(agent.threadId);
    const child = agent.childThreadId ? shells.get(agent.childThreadId) : undefined;
    if (
      !parent ||
      parent.deletedAt ||
      parent.archivedAt ||
      !inScope(parent) ||
      child?.deletedAt ||
      child?.archivedAt
    )
      continue;
    const key = agentKey(agent);
    const existing = rows.get(key);
    const remote = agent.remoteChild
      ? input.remoteThreads?.find(
          (thread) =>
            thread.environmentId === agent.remoteChild?.environmentId &&
            thread.id === agent.remoteChild.threadId &&
            thread.connectionPhase === "connected",
        )
      : undefined;
    const activeRemoteStatus =
      remote && delegatedChildIsWorking(remote.source)
        ? (remote.source.activityRunStatus ?? "running")
        : undefined;
    rows.set(key, {
      key,
      projectId: parent.projectId,
      title: agent.title ?? child?.title ?? m(msg("Untitled task")),
      threadId: agent.childThreadId,
      parentThreadId: agent.threadId,
      ...(agent.remoteChild ? { remoteChild: agent.remoteChild } : {}),
      status: remote?.source.pendingRuntimeRequest
        ? "waiting"
        : activeRemoteStatus
          ? activeRemoteStatus
          : existing &&
              [
                "preparing",
                "queued",
                "starting",
                "running",
                "waiting",
                "failed",
                "interrupted",
              ].includes(existing.status)
            ? existing.status
            : agent.status,
      progress: agent.progress,
    });
  }
  return [...rows.values()];
}
