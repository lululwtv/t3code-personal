import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import { expect, it, vi } from "vite-plus/test";
import { render } from "../../../test/render";
import { CoordinatorTasksPanel } from "./CoordinatorTasksPanel";

const environmentId = EnvironmentId.make("env");
const main = ThreadId.make("main");
const projectId = ProjectId.make("project");
const bindings = {
  environmentId,
  globalMainThreadId: main,
  projectMainThreadIds: { [projectId]: ThreadId.make("project-main") },
};
const common = {
  environmentId,
  bindings,
  scope: { kind: "global" as const },
  projects: [{ id: projectId, title: "Project" }],
  loading: false,
  tasks: [],
};

it("shows empty state and drafts an explicitly scoped review request", async () => {
  const createChild = vi.fn();
  const openThread = vi.fn();
  await using screen = await render(
    <CoordinatorTasksPanel {...common} partial actions={{ openThread, createChild }} />,
  );
  await expect.element(screen.getByText("Nothing running")).toBeVisible();
  await expect.element(screen.getByRole("progressbar")).not.toBeInTheDocument();
  await screen.getByRole("button", { name: "Draft review request" }).click();
  expect(createChild).toHaveBeenCalledWith({ environmentId, parentThreadId: main, role: "review" });
  await screen.getByRole("button", { name: "Project", exact: true }).click();
  expect(openThread).toHaveBeenCalledWith(environmentId, bindings.projectMainThreadIds[projectId]);
});

it("distinguishes loading, missing bindings, and server errors", async () => {
  const actions = { openThread: vi.fn() };
  await using screen = await render(
    <CoordinatorTasksPanel {...common} loading actions={actions} />,
  );
  await expect.element(screen.getByRole("status")).toHaveTextContent("Loading tasks…");
  await screen.rerender(<CoordinatorTasksPanel {...common} bindings={null} actions={actions} />);
  await expect.element(screen.getByText("No main chat is bound", { exact: false })).toBeVisible();
  await screen.rerender(
    <CoordinatorTasksPanel {...common} error="Disconnected" actions={actions} />,
  );
  await expect.element(screen.getByRole("alert")).toHaveTextContent("Disconnected");
});

it("hides inactive tasks and preserves idle state and child navigation", async () => {
  const openThread = vi.fn();
  const child = ThreadId.make("child");
  await using screen = await render(
    <CoordinatorTasksPanel
      {...common}
      tasks={[
        { key: "idle", projectId, threadId: child, title: "Idle task", status: "idle" },
        { key: "done", projectId, threadId: null, title: "Native task", status: "completed" },
      ]}
      actions={{ openThread }}
    />,
  );
  await expect.element(screen.getByText("Nothing running")).toBeVisible();
  await screen.getByRole("button", { name: "Show all (2)" }).click();
  await expect.element(screen.getByText("idle", { exact: true })).toBeVisible();
  await screen.getByRole("button", { name: "Idle task" }).click();
  expect(openThread).toHaveBeenCalledWith(environmentId, child);
  await screen.getByRole("button", { name: "Show less" }).click();
  await expect.element(screen.getByText("Idle task")).not.toBeInTheDocument();
  await expect.element(screen.getByRole("button", { name: "Draft coding request" })).toBeDisabled();
});
