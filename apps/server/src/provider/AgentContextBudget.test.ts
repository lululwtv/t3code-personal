import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { type OrchestratorMemoryEntry, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import { memoryDigest } from "../orchestratorMemory/memoryDigest.ts";
import { McpProviderSessions } from "@t3tools/provider-core/server/McpProviderSessions";
import * as ThreadViewers from "../orchestration-v2/ThreadViewers.ts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HandoffTestkit from "../peer/handoff/ThreadHandoff.testkit.ts";
import { McpSchema, McpServer } from "effect/ai";

import { AssetSigner } from "../assets/AssetSigner.ts";
import { ServerSecretStore } from "../auth/ServerSecretStore.ts";
import { ServerConfig } from "../config.ts";
import { DeviceService } from "../device/DeviceService.ts";
import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import { GitManager } from "../git/GitManager.ts";
import { GitWorkflowService } from "../git/GitWorkflowService.ts";
import { HostResources } from "../resourceTelemetry/HostResources.ts";
import { McpSignIn } from "../mcpApps/McpSignIn.ts";
import { TaskFolders } from "../workspace/TaskFolders.ts";
import { WorkspaceFolders } from "../workspace/WorkspaceFolders.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { PreviewAutomationBroker } from "../mcp/PreviewAutomationBroker.ts";
import {
  CLAUDE_PROVIDER,
  makeClaudeQueryOptions,
} from "../orchestration-v2/Adapters/ClaudeAdapterV2.ts";
import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import { ProviderAdapterRegistryV2 } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { ThreadIssueService } from "../orchestration-v2/ThreadIssueService.ts";
import { ThreadLaunchService } from "../orchestration-v2/ThreadLaunchService.ts";
import { ThreadImportService } from "../orchestration-v2/ThreadImportService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { ThreadSearch } from "../orchestration-v2/ThreadSearch.ts";
import { PeerForwarding } from "../peer/PeerForwarding.ts";
import { PeerLinkRequests } from "../peer/PeerLinkRequests.ts";
import { PeerLinks } from "../peer/PeerLinks.ts";
import { RemoteDelegation } from "../peer/RemoteDelegation.ts";
import { TerminalManager } from "../terminal/Manager.ts";
import { ThreadWorktreeRestore } from "../workspace/restoreMissingWorktree.ts";
import { PreviewManager } from "../preview/Manager.ts";
import { Workflows } from "../workflows/Workflows.ts";
import { PreviewBrowser } from "../preview/PreviewBrowser.ts";
import { ManagedProjectFolders } from "../project/ManagedProjectFolders.ts";
import { ProjectCloneTracker } from "../project/ProjectCloneTracker.ts";
import { ProjectService } from "../project/ProjectService.ts";
import { ProjectSetupScriptRunner } from "../project/ProjectSetupScriptRunner.ts";
import { IssueService } from "../issue/IssueService.ts";
import { PullRequestReviewGuideService } from "../pullRequest/PullRequestReviewGuideService.ts";
import { PullRequestService } from "../pullRequest/PullRequestService.ts";
import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import { SecretRequests } from "../secrets/SecretRequests.ts";
import { FeedbackStore } from "../feedback/FeedbackStore.ts";
import { AnalyticsService } from "../telemetry/AnalyticsService.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { SourceControlRepositoryService } from "../sourceControl/SourceControlRepositoryService.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { VcsStatusBroadcaster } from "../vcs/VcsStatusBroadcaster.ts";
import { buildCodexAdditionalContext } from "./CodexDeveloperInstructions.ts";
import { DocumentText } from "./DocumentText.ts";
import { EnvironmentThemeService } from "../environmentTheme.ts";
import { ProviderRegistry } from "./ProviderRegistry.ts";
import budget from "./agentContextBudget.json" with { type: "json" };

// Registration only stores tool definitions, so the handlers' services are never called.
const toolHandlerServices = Layer.mergeAll(
  Layer.mock(AnalyticsService)({}),
  Layer.mock(AssetSigner)({}),
  Layer.mock(TerminalManager)({}),
  Layer.mock(ThreadWorktreeRestore)({}),
  Layer.mock(DeviceService)({}),
  Layer.mock(DocumentText)({}),
  Layer.mock(EnvironmentThemeService)({}),
  Layer.mock(GitVcsDriver)({}),
  Layer.mock(GitWorkflowService)({}),
  Layer.mock(HostResources)({}),
  Layer.mock(McpSignIn)({}),
  Layer.mock(TaskFolders)({}),
  Layer.mock(WorkspaceFolders)({}),
  Layer.mock(IssueService)({}),
  Layer.mock(ManagedProjectFolders)({ namedProjectsRoot: "" }),
  Layer.mock(McpProviderSessions)({}),
  ThreadViewers.layer,
  Layer.mock(OrchestratorV2)({}),
  Layer.mock(PeerForwarding)({}),
  Layer.mock(PeerLinkRequests)({}),
  Layer.mock(PeerLinks)({}),
  Layer.mock(PreviewAutomationBroker)({}),
  Layer.mock(PreviewBrowser)({}),
  Layer.mock(PreviewManager)({}),
  Layer.mock(Workflows)({}),
  Layer.mock(ProjectCloneTracker)({}),
  Layer.mock(ProjectService)({}),
  Layer.mock(ProjectSetupScriptRunner)({}),
  Layer.mock(ProviderAdapterRegistryV2)({}),
  Layer.mock(ProviderRegistry)({}),
  Layer.mock(PullRequestReviewGuideService)({}),
  Layer.mock(PullRequestService)({}),
  Layer.mock(GitManager)({}),
  Layer.mock(RemoteDelegation)({}),
  Layer.mock(ScheduledTaskService)({}),
  Layer.mock(SecretRequests)({}),
  Layer.mock(FeedbackStore)({}),
  NodeSqliteClient.layer({ filename: ":memory:" }),
  ServerConfig.layerTest(process.cwd(), { prefix: "t3-agent-context-budget-" }),
  Layer.mock(ServerEnvironment)({}),
  Layer.mock(ServerSecretStore)({}),
  Layer.mock(ServerSettingsService)({}),
  Layer.mock(SourceControlRepositoryService)({}),
  Layer.mock(ThreadIssueService)({}),
  Layer.mock(ThreadLaunchService)({}),
  Layer.mock(ThreadImportService)({}),
  HandoffTestkit.layerUnused,
  Layer.mock(ThreadManagementService)({}),
  Layer.mock(ThreadSearch)({}),
  Layer.mock(VcsStatusBroadcaster)({}),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const utf8Bytes = (text: string) => Buffer.byteLength(text, "utf8");

const stamp = "2026-12-21T16:30:00.000Z";
const now = Date.parse(stamp);
const memory = (
  seq: number,
  fields: Partial<OrchestratorMemoryEntry> = {},
): OrchestratorMemoryEntry => ({
  id: String(seq),
  ownerThreadId: ThreadId.make("owner"),
  seq,
  subject: "send deck",
  kind: "request",
  action: "",
  recipient: null,
  project: null,
  dueAt: null,
  condition: null,
  status: "requested",
  statusReason: null,
  evidence: null,
  links: {},
  steeredAt: null,
  steeredToSeq: null,
  sourceMessageId: null,
  createdBy: "user",
  createdAt: stamp,
  updatedAt: stamp,
  resolvedAt: null,
  ...fields,
});

it("orders deadlines before newest requests and keeps reasons, conditions and local dates", () => {
  const entries = [
    memory(1, { status: "deferred", statusReason: "pending\napproval" }),
    memory(3, {
      kind: "intent",
      dueAt: "2026-12-22T05:00:00Z",
      recipient: "Aki",
      condition: "unless Cognition replies",
    }),
    memory(4, {
      subject: "change atlantis to do XX",
      statusReason: "not started; steered to #7 on 21 Dec",
    }),
    memory(2, { status: "in_progress", dueAt: "2026-12-22T01:00:00+10:00" }),
    memory(5, { status: "done", resolvedAt: stamp, evidence: { kind: "sha", ref: "abc1234" } }),
    memory(6, { kind: "decision", subject: "keep the pilot" }),
  ];
  expect(memoryDigest(entries, now, "Asia/Singapore").split("\n")).toEqual([
    "#2 in_progress: send deck · due Mon 21 Dec 23:00 +08:00",
    "#3 requested: send deck → Aki · due Tue 22 Dec 13:00 +08:00 · unless Cognition replies",
    "#4 requested (not started; steered to #7 on 21 Dec): change atlantis to do XX",
    "#1 deferred (pending approval): send deck",
    "#5 done 22 Dec: send deck · abc1234",
    "#6 requested decision: keep the pilot",
  ]);
  const steered = memory(8, {
    steeredAt: stamp,
    steeredToSeq: 9,
    statusReason: "steered to #9 on 2026-12-21",
  });
  expect(memoryDigest([steered], now, "Asia/Singapore")).toContain("steered to #9 on 22 Dec");
});

it("limits each group and excludes dismissed, future and older resolutions", () => {
  const cutoff = now - 72 * 3600_000;
  const closed = (seq: number, time: number) =>
    memory(seq, {
      status: "cancelled",
      resolvedAt: DateTime.formatIso(DateTime.makeUnsafe(time)),
    });
  expect(memoryDigest([], now)).toBe("");
  expect(
    memoryDigest(
      [
        memory(1, { status: "dismissed", resolvedAt: stamp }),
        closed(2, cutoff - 1),
        closed(3, now + 1),
      ],
      now,
    ),
  ).toBe("");
  expect(memoryDigest([closed(1, cutoff)], now)).toContain("#1 cancelled");
  const entries = [
    ...Array.from({ length: 14 }, (_, i) => memory(i + 1)),
    ...Array.from({ length: 5 }, (_, i) => closed(i + 15, now - i)),
    ...Array.from({ length: 4 }, (_, i) => memory(i + 20, { kind: i % 2 ? "fact" : "decision" })),
  ];
  const lines = memoryDigest(entries, now).split("\n");
  expect(lines[12]).toBe("+2 more open (t3_memory_list)");
  expect(lines.slice(13).map((line) => line.split(" ")[0])).toEqual([
    "#15",
    "#16",
    "#17",
    "#18",
    "#23",
    "#22",
    "#21",
  ]);
});

it("fits 100 long memories into 2,000 UTF-8 bytes without splitting emoji or losing the overflow count", () => {
  const entries = Array.from({ length: 100 }, (_, i) =>
    memory(i + 1, { subject: "🧭".repeat(80) }),
  );
  const digest = memoryDigest(entries, now);
  const lines = digest.split("\n");
  expect(utf8Bytes(digest)).toBeLessThanOrEqual(2000);
  expect(digest).toContain("🧭…");
  expect(digest.isWellFormed()).toBe(true);
  expect(lines.every((line) => line.length <= 150)).toBe(true);
  expect(lines.at(-1)).toBe(`+${101 - lines.length} more open (t3_memory_list)`);
});

const claudeSystemAppend = () => {
  const { systemPrompt } = makeClaudeQueryOptions({
    modelSelection: {
      instanceId: ProviderInstanceId.make(CLAUDE_PROVIDER),
      model: "claude-opus-5-5",
    },
    nativeThreadId: "context-budget",
    resume: false,
    cwd: null,
    mcpServers: { "t3-code": { type: "http", url: "http://127.0.0.1/mcp" } },
  });
  return typeof systemPrompt === "object" && "append" in systemPrompt ? systemPrompt.append : "";
};

const codexAdditionalContext = () =>
  Object.values(
    buildCodexAdditionalContext(
      { model: "gpt-6.1-sol", modelName: "GPT-6.1 Sol", reasoningEffort: "high" },
      { browser: true, device: true },
    ),
  )
    .map((entry) => entry.value)
    .join("");

const layerAdvertisedTools = McpHttpServer.layerTools.pipe(
  Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
  Layer.provide(toolHandlerServices),
);

// Claude Code loads these tools up front instead of behind ToolSearch, outside this budget.
it.effect(
  "only t3_background_wait, request_secret, and send_to_user ask Claude Code to load them up front",
  () =>
    Effect.gen(function* () {
      const mcp = yield* McpServer.McpServer;
      const alwaysLoad = mcp.tools
        .filter(({ tool }) => tool._meta?.["anthropic/alwaysLoad"] !== undefined)
        .map(({ tool }) => [tool.name, tool._meta]);
      expect(alwaysLoad).toEqual([
        ["t3_background_wait", { "anthropic/alwaysLoad": true }],
        ["request_secret", { "anthropic/alwaysLoad": true }],
        ["send_to_user", { "anthropic/alwaysLoad": true }],
      ]);
    }).pipe(Effect.provide(layerAdvertisedTools)),
);

// CI rejects a PR that raises any value above main's agentContextBudget.json, so growth
// needs the agent-context-increase label. Lower the values when the text shrinks.
it.effect("agent context matches the committed budget", () =>
  Effect.gen(function* () {
    const mcp = yield* McpServer.McpServer;
    const measured = {
      claudeSystemAppendBytes: utf8Bytes(claudeSystemAppend()),
      codexAdditionalContextBytes: utf8Bytes(codexAdditionalContext()),
      // The model sees these fields. outputSchema and annotations are protocol metadata.
      mcpToolListJsonBytes: utf8Bytes(
        JSON.stringify(
          mcp.tools
            // No agent in a thread is offered these, so they cost no agent any context.
            .filter(({ annotations }) => {
              const enabledWhen = Context.getOrUndefined(annotations, McpSchema.EnabledWhen);
              return (
                enabledWhen !== McpInvocationContext.hiddenFromThreads &&
                enabledWhen !== McpInvocationContext.linkedCallersOnly
              );
            })
            .map(({ tool }) => ({
              name: tool.name,
              description: tool.description,
              inputSchema: tool.inputSchema,
            })),
        ),
      ),
    };

    expect(
      measured,
      "Set agentContextBudget.json to the measured values. Before you cut text to fit, run the evals that cover it (evals/README.md).",
    ).toEqual(budget);
  }).pipe(Effect.provide(layerAdvertisedTools)),
);

it("keeps parked titles separate from twelve open requests", () => {
  const digest = memoryDigest(
    [
      ...Array.from({ length: 12 }, (_, i) => memory(i + 1)),
      memory(13, { status: "parked", subject: "Offline exports", note: "Private detail" }),
    ],
    now,
  );
  expect(digest.split("\n")).toHaveLength(13);
  expect(digest).toContain("Parked: #13 Offline exports");
  expect(digest).not.toContain("Private detail");
  expect(utf8Bytes(digest)).toBeLessThanOrEqual(2000);
});
