import {
  EnvironmentId,
  ProjectId,
  ThreadId,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import type {
  EnvironmentThreadShell,
  EnvironmentThreadStructure,
} from "@t3tools/client-runtime/state/shell";
import * as DateTime from "effect/DateTime";
import { expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({
  settingsAtom: {},
  settings: { globalMainThreadId: "global", projectMainThreadIds: { project: "main" } },
  shells: [] as EnvironmentThreadShell[],
  subagents: [] as OrchestrationV2Subagent[],
  prompt: "Existing draft" as string | null,
  hasSnapshot: true,
  live: "live",
}));
const navigate = vi.hoisted(() => vi.fn());
const linkedOpen = vi.hoisted(() => vi.fn());
const setPrompt = vi.hoisted(() =>
  vi.fn((_target: unknown, prompt: string) => {
    state.prompt = prompt;
  }),
);
vi.mock(import("@effect/atom-react"), async (original) => ({
  ...(await original()),
  useAtomValue: ((atom: unknown) =>
    atom === state.settingsAtom
      ? state.settings
      : undefined) as typeof import("@effect/atom-react").useAtomValue,
}));
vi.mock(import("@tanstack/react-router"), async (original) => ({
  ...(await original()),
  useNavigate: () => navigate,
}));
vi.mock(import("../../state/server"), () => ({
  serverEnvironment: {
    settingsValueAtom: () => state.settingsAtom as never,
  } as never,
}));
vi.mock(import("../../state/entities"), () => ({
  useThreadShells: () => state.shells,
  useThreadRelationshipShells: () => [],
  useQuietThreadProjection: () =>
    ({ projection: { subagents: state.subagents } }) as unknown as EnvironmentThreadStructure,
  useProjects: () =>
    [
      { id: "project", environmentId: "env", title: "Project" },
      { id: "project", environmentId: "other", title: "Other environment" },
    ] as never,
}));
vi.mock(import("../../state/shell"), () => ({
  useEnvironmentShellHasSnapshot: () => state.hasSnapshot,
  useEnvironmentShellStatus: () => state.live as "live",
}));
vi.mock(import("../../composerDraftStore"), () => ({
  readComposerDraftPrompt: () => state.prompt,
  useComposerDraftStore: ((selector: (store: unknown) => unknown) =>
    selector({ setPrompt })) as never,
}));
vi.mock(import("../../state/linkedThreadView"), () => ({
  useLinkedThreadOpener: (parent, remote) => ({
    mode: "linked",
    open: (intent) => linkedOpen(parent, remote, intent),
  }),
}));

vi.mock(import("../../state/coordinatorRecords"), () => ({
  useCoordinatorRecords: (_environmentId, mainIds) => ({
    subagents: state.subagents,
    threads: [],
    loadedMainCount: mainIds.length,
    missingMainCount: 0,
    failedMainCount: 0,
    pending: false,
  }),
}));

import { render } from "../../../test/render";
import { CoordinatorDashboard } from "./CoordinatorDashboard";

const env = EnvironmentId.make("env");
const project = ProjectId.make("project");
function dashboard(threadId: string, environmentId = env) {
  return (
    <CoordinatorDashboard
      environmentId={environmentId}
      threadId={ThreadId.make(threadId)}
      projectId={project}
    />
  );
}
function shell(id: string, root: string, environmentId = env): EnvironmentThreadShell {
  const source = {
    id: ThreadId.make(id),
    projectId: project,
    title: id,
    lineage: { rootThreadId: root },
    status: "idle",
    deletedAt: null,
    archivedAt: null,
  } as unknown as OrchestrationV2ThreadShell;
  return { id: source.id, environmentId, source } as EnvironmentThreadShell;
}

it("updates bound global and project dashboards, isolates environments and preserves role drafts", async () => {
  state.shells = [
    shell("global", "global"),
    shell("main", "main"),
    shell("project-task", "main"),
    shell("unrelated", "other-root"),
    shell("elsewhere", "main", EnvironmentId.make("other")),
  ];
  state.subagents = [];
  state.prompt = "Existing draft";
  state.hasSnapshot = true;
  state.live = "live";
  navigate.mockClear();
  setPrompt.mockClear();
  await using screen = await render(dashboard("global"));
  await expect.element(screen.getByText("Nothing running")).toBeVisible();
  await expect
    .element(screen.getByText(/Main chat records loaded: 2. Still missing: 0/))
    .not.toBeInTheDocument();
  await screen.getByRole("button", { name: "Draft coding request" }).click();
  await screen.getByRole("button", { name: "Draft coding request" }).click();
  expect(setPrompt).toHaveBeenCalledTimes(1);
  expect(setPrompt.mock.calls[0]?.[0]).toEqual({ environmentId: env, threadId: "global" });
  expect(state.prompt).toContain("Existing draft");
  expect(state.prompt).toContain('role "implementation"');
  await screen.rerender(dashboard("main"));
  await expect.element(screen.getByRole("region", { name: "Now" })).toBeVisible();
  await expect.element(screen.getByText(/Still missing: 0/)).not.toBeInTheDocument();
  await screen.getByRole("button", { name: "Draft review request" }).click();
  expect(setPrompt.mock.calls.at(-1)?.[0]).toEqual({ environmentId: env, threadId: "main" });
  expect(state.prompt).toContain('role "review"');
  await screen.rerender(dashboard("unbound"));
  await expect.element(screen.getByRole("region", { name: "Now" })).not.toBeInTheDocument();
  await screen.rerender(dashboard("main", EnvironmentId.make("other")));
  await screen.getByRole("button", { name: "Show all (1)" }).click();
  await expect.element(screen.getByRole("button", { name: "elsewhere" })).toBeVisible();
  await expect
    .element(screen.getByRole("button", { name: "project-task" }))
    .not.toBeInTheDocument();
  state.settings = { globalMainThreadId: "global", projectMainThreadIds: { project: "new-main" } };
  await screen.rerender(dashboard("main"));
  await expect.element(screen.getByRole("region", { name: "Now" })).not.toBeInTheDocument();
  state.settings = { globalMainThreadId: "global", projectMainThreadIds: { project: "main" } };
  state.prompt = null;
  await screen.rerender(dashboard("main"));
  const sends = setPrompt.mock.calls.length;
  await screen.getByRole("button", { name: "Draft review request" }).click();
  await expect
    .element(screen.getByRole("alert"))
    .toHaveTextContent("The main chat composer is not ready. Try again when it has loaded.");
  expect(setPrompt).toHaveBeenCalledTimes(sends);
  state.prompt = "";
  await screen.getByRole("button", { name: "Draft review request" }).click();
  expect(setPrompt).toHaveBeenCalledTimes(sends + 1);
  await expect.element(screen.getByRole("alert")).not.toBeInTheDocument();
});

it("opens linked remote children and follows updated task records", async () => {
  state.prompt = "";
  state.shells = [shell("main", "main")];
  state.hasSnapshot = true;
  state.live = "live";
  const remoteChild = {
    environmentId: EnvironmentId.make("remote"),
    threadId: ThreadId.make("remote-child"),
    label: "Remote",
  };
  state.subagents = [
    {
      id: "remote-task",
      threadId: "main",
      childThreadId: null,
      remoteChild,
      title: "Linked task",
      status: "running",
      updatedAt: DateTime.makeUnsafe(1),
    },
  ] as OrchestrationV2Subagent[];
  await using screen = await render(dashboard("main"));
  await screen.getByRole("button", { name: "Linked task" }).click();
  expect(linkedOpen).toHaveBeenCalledWith(
    { environmentId: env, threadId: "main" },
    remoteChild,
    "primary",
  );
  state.subagents = [
    { ...state.subagents[0]!, status: "completed", updatedAt: DateTime.makeUnsafe(2) },
  ];
  await screen.rerender(dashboard("main"));
  await expect.element(screen.getByText("Nothing running")).toBeVisible();
  state.live = "synchronizing";
  await screen.rerender(dashboard("main"));
  await expect
    .element(screen.getByRole("alert"))
    .toHaveTextContent("Task status is unavailable while this environment reconnects.");
});
