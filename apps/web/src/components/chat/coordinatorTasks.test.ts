import { describe, expect, it } from "vite-plus/test";
import {
  EnvironmentId,
  ProjectId,
  ThreadId,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { coordinatorTasks, coordinatorRequestPrompt } from "./coordinatorTasks";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/models";

const projectId = ProjectId.make("project");
const main = ThreadId.make("main");
const child = ThreadId.make("child");
const bindings = {
  environmentId: EnvironmentId.make("environment"),
  globalMainThreadId: ThreadId.make("global"),
  projectMainThreadIds: { [projectId]: main },
};
function shell(id: ThreadId, overrides = {}): OrchestrationV2ThreadShell {
  return {
    id,
    projectId,
    title: id,
    lineage: { rootThreadId: main },
    status: "idle",
    updatedAt: DateTime.makeUnsafe(1),
    archivedAt: null,
    deletedAt: null,
    ...overrides,
  } as unknown as OrchestrationV2ThreadShell;
}
function agent(status: OrchestrationV2Subagent["status"], time = 1): OrchestrationV2Subagent {
  return {
    id: "agent",
    threadId: main,
    childThreadId: child,
    title: "Code",
    status,
    updatedAt: DateTime.makeUnsafe(time),
  } as OrchestrationV2Subagent;
}
const scope = { kind: "project", projectId } as const;
describe("coordinator task projection", () => {
  it("aggregates two bound project mains and settled delegate children", () => {
    const secondProject = ProjectId.make("second");
    const secondMain = ThreadId.make("second-main");
    const secondChild = ThreadId.make("second-child");
    const allBindings = {
      ...bindings,
      projectMainThreadIds: { ...bindings.projectMainThreadIds, [secondProject]: secondMain },
    };
    const threads = [
      shell(main),
      shell(child, { status: "completed", settledAt: DateTime.makeUnsafe(2) }),
      shell(secondMain, { projectId: secondProject, lineage: { rootThreadId: secondMain } }),
      shell(secondChild, {
        projectId: secondProject,
        lineage: { rootThreadId: secondMain },
        status: "running",
      }),
    ];
    const subagents = [
      agent("completed"),
      {
        ...agent("running"),
        id: "second-agent",
        threadId: secondMain,
        childThreadId: secondChild,
      } as OrchestrationV2Subagent,
    ];
    const tasks = coordinatorTasks({
      bindings: allBindings,
      scope: { kind: "global" },
      threads,
      subagents,
    });
    expect(tasks).toHaveLength(2);
    expect(tasks.map((task) => task.status)).toEqual(["completed", "running"]);
    expect(
      coordinatorTasks({
        bindings: allBindings,
        scope: { kind: "project", projectId: secondProject },
        threads,
        subagents,
      }),
    ).toHaveLength(1);
  });
  it("follows ancestry when a project main is itself under the global root", () => {
    const nestedMain = shell(main, {
      lineage: {
        rootThreadId: bindings.globalMainThreadId,
        parentThreadId: bindings.globalMainThreadId,
      },
    });
    const nestedChild = shell(child, {
      lineage: { rootThreadId: bindings.globalMainThreadId, parentThreadId: main },
    });
    expect(
      coordinatorTasks({ bindings, scope, threads: [nestedMain, nestedChild], subagents: [] }),
    ).toHaveLength(1);
  });
  it("keeps only global and explicitly bound project descendants in global scope", () => {
    const globalChild = shell(ThreadId.make("global-child"), {
      lineage: { rootThreadId: bindings.globalMainThreadId },
    });
    const otherProject = shell(ThreadId.make("unbound"), {
      projectId: ProjectId.make("unbound-project"),
      lineage: { rootThreadId: main },
    });
    expect(
      coordinatorTasks({
        bindings,
        scope: { kind: "global" },
        threads: [shell(main), shell(child), globalChild, otherProject],
        subagents: [],
      }).map((task) => task.threadId),
    ).toEqual([child, globalChild.id]);
  });
  it("deduplicates reopened remote tasks, preserving the remote reference and live status", () => {
    const remoteChild = {
      environmentId: EnvironmentId.make("remote"),
      threadId: child,
      label: "Remote",
    };
    const remote = {
      environmentId: remoteChild.environmentId,
      id: child,
      connectionPhase: "connected",
      source: shell(child, { status: "running", activeRunId: "run" }),
    } as EnvironmentThreadShell;
    const older = { ...agent("completed", 1), childThreadId: null, remoteChild };
    const newer = {
      ...agent("completed", 2),
      id: "new-task",
      childThreadId: null,
      remoteChild,
    } as OrchestrationV2Subagent;
    const tasks = coordinatorTasks({
      bindings,
      scope,
      threads: [shell(main)],
      subagents: [newer, older],
      remoteThreads: [remote],
    });
    expect(tasks).toHaveLength(1);
    expect(tasks[0]).toMatchObject({
      remoteChild,
      parentThreadId: main,
      status: "running",
      threadId: null,
    });
    expect(
      coordinatorTasks({
        bindings,
        scope,
        threads: [shell(main)],
        subagents: [newer, older],
        remoteThreads: [{ ...remote, connectionPhase: undefined }],
      })[0]?.status,
    ).toBe("completed");
  });
  it("does not conflate identical child IDs on different environments or native tasks", () => {
    const remoteChild = {
      environmentId: EnvironmentId.make("remote"),
      threadId: child,
      label: "Remote",
    };
    const remote = { ...agent("completed"), childThreadId: null, remoteChild };
    const native = { ...agent("waiting"), childThreadId: null };
    expect(
      coordinatorTasks({
        bindings,
        scope,
        threads: [shell(main), shell(child)],
        subagents: [agent("completed"), remote, native],
      }),
    ).toHaveLength(3);
  });
  it("preserves existing prompt text and inserts each role request only once", () => {
    const coding = coordinatorRequestPrompt("Keep this draft", "implementation");
    expect(coding).toContain("Keep this draft");
    expect(coordinatorRequestPrompt(coding, "implementation")).toBe(coding);
    const review = coordinatorRequestPrompt(coding, "review");
    expect(review).toContain('role "review"');
    expect(coordinatorRequestPrompt(review, "review")).toBe(review);
    expect(coordinatorRequestPrompt(review.trimEnd(), "review")).toBe(review.trimEnd());
    expect(coordinatorRequestPrompt("", "review")).toContain(
      "configured reviewer provider defaults",
    );
  });
  it("handles empty projects and excludes coordinator chats", () => {
    expect(coordinatorTasks({ bindings, scope, threads: [shell(main)], subagents: [] })).toEqual(
      [],
    );
  });
  it("does not count an idle chat or finished run as a completed task", () => {
    for (const status of ["idle", "completed"] as const) {
      expect(
        coordinatorTasks({ bindings, scope, threads: [shell(child, { status })], subagents: [] })[0]
          ?.status,
      ).toBe("idle");
    }
  });
  it("uses explicit delegate completion and the latest child update regardless of input order", () => {
    const tasks = coordinatorTasks({
      bindings,
      scope,
      threads: [shell(main), shell(child)],
      subagents: [agent("running", 2), agent("completed", 1)],
    });
    expect(tasks).toHaveLength(1);
    expect(tasks[0]?.status).toBe("running");
    expect(
      coordinatorTasks({
        bindings,
        scope,
        threads: [shell(main), shell(child)],
        subagents: [agent("completed")],
      })[0]?.status,
    ).toBe("completed");
  });
  it("does not let a stale completion hide current child activity", () => {
    expect(
      coordinatorTasks({
        bindings,
        scope,
        threads: [shell(main), shell(child, { activityRunStatus: "waiting" })],
        subagents: [agent("completed")],
      })[0]?.status,
    ).toBe("waiting");
  });
  it("keeps project roots separate and excludes archived or deleted work", () => {
    const unrelated = shell(ThreadId.make("other"), {
      lineage: { rootThreadId: ThreadId.make("other-main") },
    });
    const archived = shell(child, { archivedAt: DateTime.makeUnsafe(1) });
    expect(
      coordinatorTasks({ bindings, scope, threads: [unrelated, archived], subagents: [] }),
    ).toEqual([]);
    expect(
      coordinatorTasks({
        bindings,
        scope: { kind: "global" },
        threads: [unrelated, archived],
        subagents: [],
      }),
    ).toHaveLength(0);
  });
});
