import { describe, expect, it } from "vite-plus/test";
import { EnvironmentId, ProjectId } from "@t3tools/contracts";

import { issueListTargets, issuesSearchFromUrl } from "./issuesSearch.logic";

describe("issueListTargets", () => {
  it("opens only the bound project in its own environment, even before the project list loads", () => {
    const laptop = EnvironmentId.make("laptop");
    const other = EnvironmentId.make("other");
    const project = ProjectId.make("shared-id");
    const { issueProject } = issuesSearchFromUrl({ issueProject: [laptop, project] });
    const input = { state: "open" } as const;
    expect(issueProject).toEqual([laptop, project]);
    expect(issueListTargets([other, laptop], [], [[laptop, project]], input, issueProject)).toEqual(
      [{ environmentId: laptop, input: { ...input, projectId: project } }],
    );
    expect(issueListTargets([other], [], undefined, input, issueProject)).toEqual([]);
    expect(issuesSearchFromUrl({ issueProject: [laptop] }).issueProject).toBeUndefined();
  });
  it("leaves hidden projects out and skips an environment with every project hidden", () => {
    const laptop = EnvironmentId.make("laptop");
    const vps = EnvironmentId.make("vps");
    const projects = [
      { environmentId: laptop, id: ProjectId.make("web") },
      { environmentId: laptop, id: ProjectId.make("api") },
      { environmentId: vps, id: ProjectId.make("docs") },
    ];
    const input = { state: "open" } as const;
    const hidden = [
      [laptop, ProjectId.make("api")],
      [laptop, ProjectId.make("removed")],
      [vps, ProjectId.make("docs")],
    ] as const;
    expect(issueListTargets([laptop, vps], projects, hidden, input)).toEqual([
      { environmentId: laptop, input: { state: "open", excludeProjectIds: ["api"] } },
    ]);
    // Before the project list loads, the saved choice still leaves its projects out.
    expect(issueListTargets([laptop, vps], [], hidden, input)).toEqual([
      { environmentId: laptop, input: { state: "open", excludeProjectIds: ["api", "removed"] } },
      { environmentId: vps, input: { state: "open", excludeProjectIds: ["docs"] } },
    ]);
    expect(issueListTargets([laptop, vps], projects, undefined, input)).toEqual([
      { environmentId: laptop, input },
      { environmentId: vps, input },
    ]);
  });
});
