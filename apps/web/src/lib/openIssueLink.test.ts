import { EnvironmentId, ProjectId, SourceControlProviderKind, ThreadId } from "@t3tools/contracts";
import { describe, expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({ openIssue: vi.fn(), navigate: vi.fn() }));
const environmentId = EnvironmentId.make("env");

vi.mock("@tanstack/react-router", () => ({ useNavigate: () => state.navigate }));
vi.mock("../components/issue/issueListPreferences", () => ({
  readIssueListPreferences: () => ({}),
}));
vi.mock(import("../rightPanelStore"), async (original) => ({
  ...(await original()),
  useRightPanelStore: { getState: () => ({ openIssue: state.openIssue }) } as never,
}));
vi.mock("../state/entities", () => ({
  useProjects: () => [
    {
      id: ProjectId.make("project"),
      environmentId,
      repositoryIdentity: {
        canonicalKey: "github.com/owner/repo",
        provider: SourceControlProviderKind.make("github"),
        displayName: "owner/repo",
        owner: "owner",
        name: "repo",
      },
    },
  ],
  useServerConfigs: () =>
    new Map([[environmentId, { environment: { capabilities: { issues: true } } }]]),
}));

const { useOpenIssueLink } = await import("./openIssueLink");
const { projectIssuesPanelRef } = await import("../rightPanelStore");

const url = "https://github.com/owner/repo/issues/1";
const threadRef = { environmentId, threadId: ThreadId.make("thread") };

function setup() {
  state.openIssue.mockReset();
  state.navigate.mockReset();
}

function click(modifiers: { altKey?: boolean; shiftKey?: boolean } = {}) {
  return {
    metaKey: false,
    ctrlKey: false,
    ...modifiers,
    preventDefault: vi.fn(),
    stopPropagation: vi.fn(),
  };
}

describe("useOpenIssueLink", () => {
  it("opens a detail link in its project list's tabs and URL history", () => {
    setup();
    const issueProject = [environmentId, ProjectId.make("project")] as const;
    const panelRef = projectIssuesPanelRef(issueProject);
    expect(useOpenIssueLink(undefined, panelRef)(click(), url, environmentId)).toBe(true);
    expect(state.openIssue).toHaveBeenCalledWith(panelRef, expect.objectContaining({ key: "1" }));
    expect(state.navigate).toHaveBeenCalledTimes(1);
    const [destination] = state.navigate.mock.calls[0]!;
    expect(destination.to).toBe("/issues");
    expect(destination.search({ who: "assigned" })).toMatchObject({
      who: "assigned",
      issueProject,
      selectedProjectId: "project",
      key: "1",
    });
  });

  it("opens a plain click on a bound repository's issue beside the thread", () => {
    setup();
    const event = click();
    expect(useOpenIssueLink(threadRef)(event, url)).toBe(true);
    expect(event.preventDefault).toHaveBeenCalled();
    expect(state.openIssue).toHaveBeenCalledWith(
      threadRef,
      expect.objectContaining({ tracker: "github", scope: "owner/repo", key: "1" }),
    );
  });
});
