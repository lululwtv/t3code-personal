import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ProviderAdapters from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Launch from "../orchestration-v2/ThreadLaunchService.ts";
import * as Threads from "../orchestration-v2/ThreadManagementService.ts";
import * as RemoteDelegation from "../peer/RemoteDelegation.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as Projects from "../project/ProjectService.ts";
import * as Providers from "../provider/ProviderRegistry.ts";
import * as Schedules from "../scheduledTasks/ScheduledTaskService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as Secrets from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Git from "../vcs/GitVcsDriver.ts";
import { liveThreadShell, idleThreadProjection } from "./McpToolAccess.testkit.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";
import * as Mcp from "./OrchestratorMcpService.ts";

const dependencies = Layer.mergeAll(
  NodeCrypto.layer,
  NodeServices.layer,
  Sqlite.layerMemory,
  ServerSettings.layerTest(),
  ManagedPolicy.layerTest(),
  Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
    namedProjectsRoot: "/projects",
    isScratchProject: () => Effect.succeed(false),
  }),
  Layer.mock(Projects.ProjectService)({}),
  Layer.mock(Providers.ProviderRegistry)({}),
  Layer.mock(ProviderAdapters.ProviderAdapterRegistryV2)({}),
  Layer.mock(Threads.ThreadManagementService)({}),
  Layer.mock(Launch.ThreadLaunchService)({}),
  Layer.mock(Git.GitVcsDriver)({}),
  Layer.mock(Secrets.SecretRequests)({}),
  Layer.mock(RemoteDelegation.RemoteDelegation)({}),
  Layer.mock(Scheduler.Scheduler)({ register: () => Effect.void }),
);

const client: McpInvocationScope = {
  environmentId: EnvironmentId.make("schedule-test"),
  requestNamespace: "client",
  thread: undefined,
  client: { sessionId: "client", label: "Test", access: "full-access" },
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

const fixture = Effect.gen(function* () {
  const schedules = yield* Schedules.ScheduledTaskService;
  const { task } = yield* schedules.upsert({
    title: "Scheduled review",
    prompt: "Review",
    projectId: ProjectId.make("project"),
    schedule: { type: "interval", everyMs: 60_000 },
    enabled: true,
    workspaceStrategy: { type: "root" },
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test" },
    runtimeMode: "full-access",
    interactionMode: "default",
  });
  return { schedules, id: task.id };
});

const layer = Schedules.layer.pipe(Layer.provideMerge(dependencies));

it.effect("an MCP edit cannot recreate a concurrently deleted schedule", () =>
  Effect.gen(function* () {
    const { schedules, id } = yield* fixture;
    const editing = {
      ...schedules,
      list: () => schedules.list().pipe(Effect.tap(() => schedules.delete({ id }))),
    };
    const result = yield* Mcp.OrchestratorMcpService.pipe(
      Effect.flatMap((mcp) =>
        mcp.updateScheduledTask(client, { scheduledTaskId: id, enabled: false }),
      ),
      Effect.provide(Mcp.layer),
      Effect.provideService(Schedules.ScheduledTaskService, editing),
      Effect.result,
    );
    expect((yield* schedules.list()).tasks).toEqual([]);
    expect(result._tag).toBe("Failure");
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "fires a bound child schedule with the configured model unless explicitly overridden",
  () =>
    Effect.gen(function* () {
      const id = ThreadId.make("thread:delegated-task:review");
      const child = {
        ...liveThreadShell(id),
        lineage: {
          rootThreadId: ThreadId.make("project-main"),
          parentThreadId: ThreadId.make("project-main"),
          relationshipToParent: "subagent" as const,
        },
      };
      const scope = {
        ...client,
        client: undefined,
        thread: {
          threadId: id,
          providerSessionId: "review",
          providerInstanceId: child.providerInstanceId,
          subagent: true,
        },
      };
      const deliveries: Array<{ threadId: ThreadId; modelSelection?: unknown }> = [];
      const standard = {
        instanceId: ProviderInstanceId.make("codex"),
        model: "gpt-6.2-sol",
        options: [{ id: "serviceTier", value: "default" }],
      };
      const fast = {
        ...standard,
        model: "gpt-6.2-astra",
        options: [{ id: "serviceTier", value: "fast" }],
      };
      const services = Layer.mergeAll(
        dependencies,
        ServerSettings.layerTest({ defaultModelSelection: standard }),
        Layer.mock(Projects.ProjectService)({
          getById: (projectId) =>
            Effect.succeedSome({
              id: projectId,
              title: "Fixture",
              workspaceRoot: "/fixture",
              defaultModelSelection: null,
              scripts: [],
              deletedAt: null,
              createdAt: "2026-01-01T00:00:00Z",
              updatedAt: "2026-01-01T00:00:00Z",
            }),
        }),
        Layer.mock(Threads.ThreadManagementService)({
          getThreadRecords: () => Effect.succeed(idleThreadProjection(child)),
          getThreadShell: (threadId) => Effect.succeed(threadId === id ? child : null),
          sendToThread: (input) =>
            Effect.sync(() => {
              deliveries.push(input);
              return {} as Threads.ThreadManagementSendResult;
            }),
        }),
      );
      yield* Effect.gen(function* () {
        const mcp = yield* Mcp.OrchestratorMcpService;
        const schedules = yield* Schedules.ScheduledTaskService;
        const created = yield* mcp.scheduleTask(scope, {
          prompt: "Check",
          schedule: { type: "interval", everyMs: 60000 },
        });
        expect(created.boundThreadId).toBe(id);
        expect((yield* schedules.runNow({ id: created.scheduledTaskId })).threadId).toBe(id);
        expect(deliveries).toMatchObject([{ threadId: id, modelSelection: standard }]);
        const {
          tasks: [task],
        } = yield* schedules.list();
        if (task === undefined) throw new Error("Missing scheduled fixture");
        yield* schedules.upsert({ ...task, boundModelOverride: fast });
        yield* schedules.runNow({ id: task.id });
        expect(deliveries.at(-1)).toMatchObject({ threadId: id, modelSelection: fast });
        yield* mcp.deleteScheduledTask(scope, { scheduledTaskId: created.scheduledTaskId });
        expect((yield* schedules.list()).tasks).toEqual([]);
      }).pipe(
        Effect.provide(
          Mcp.layer.pipe(Layer.provideMerge(Schedules.layer), Layer.provide(services)),
        ),
      );
    }),
);
