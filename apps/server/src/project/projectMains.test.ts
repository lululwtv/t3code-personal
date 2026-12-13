import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  ProjectId,
  ProviderInstanceId,
  ServerSettingsError,
  ThreadId,
  type OrchestrationProjectShell,
} from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import { TestClock } from "effect/testing";
import { toPersistenceSqlError } from "../persistence/Errors.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ensureProjectMain, startProjectMains } from "./projectMains.ts";

const now = "2026-01-01T00:00:00.000Z";
const project = (name: string): OrchestrationProjectShell => ({
  id: ProjectId.make(name),
  title: name,
  workspaceRoot: "/fixture/" + name,
  createdAt: now,
  updatedAt: now,
  defaultModelSelection: null,
  scripts: [],
});
const previous = project("existing"),
  added = project("new"),
  chosen = project("chosen"),
  cleared = project("cleared");
const layer = Layer.mergeAll(
  ServerSettings.layerTest(),
  ApplicationEvents.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
  ProviderReplayHarness.layerWithRegistry(
    { name: "project-mains" },
    ProviderAdapterRegistry.layerFromAdapters([]),
    { runEffectWorker: false },
  ),
  Layer.mock(ProjectStore.ProjectStoreV2)({
    listShells: () => Effect.succeed([previous, chosen, cleared]),
    getShell: (id) => Effect.succeed(id === added.id ? Option.some(added) : Option.none()),
  }),
);

it.effect(
  "provisions empty dedicated mains for upgraded and newly committed projects, respecting retries, choices and clears",
  () =>
    Effect.gen(function* () {
      const settings = yield* ServerSettings.ServerSettingsService;
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const events = yield* ApplicationEvents.OrchestrationEventStore;
      const existingWork = ThreadId.make("existing-work");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-existing-work"),
        threadId: existingWork,
        projectId: previous.id,
        title: "Ongoing work",
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "existing-model" },
        runtimeMode: "approval-required",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const manual = ThreadId.make("manual");
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-manual"),
        threadId: manual,
        projectId: chosen.id,
        title: "Chosen chat",
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "existing-model" },
        runtimeMode: "approval-required",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      yield* settings.updateSettings({
        globalMainThreadId: ThreadId.make("removed"),
        projectMainThreadIds: {
          [chosen.id]: manual,
          [cleared.id]: null,
          [ProjectId.make("stale")]: ThreadId.make("removed"),
        },
      });
      const bound = yield* Deferred.make<void>();
      let newProjectSaves = 0;
      let subscriptions = 0;
      yield* startProjectMains.pipe(
        Effect.provideService(ApplicationEvents.OrchestrationEventStore, {
          ...events,
          streamProjectedApplicationEvents: (input) =>
            ++subscriptions === 1
              ? Stream.fail(toPersistenceSqlError("subscribe")(new Error("fixture interruption")))
              : events.streamProjectedApplicationEvents(input),
        }),
        Effect.provideService(ServerSettings.ServerSettingsService, {
          ...settings,
          updateSettings: (patch) => {
            if (patch.discoverProjectMain?.projectId === added.id && ++newProjectSaves === 1) {
              return Effect.fail(
                new ServerSettingsError({ settingsPath: "fixture", operation: "write-file" }),
              );
            }
            return settings
              .updateSettings(patch)
              .pipe(
                Effect.tap(() =>
                  patch.discoverProjectMain?.projectId === added.id
                    ? Deferred.succeed(bound, undefined)
                    : Effect.void,
                ),
              );
          },
        }),
      );
      const first = (yield* settings.getSettings).projectMainThreadIds;
      assert.equal(first[chosen.id], manual);
      assert.isUndefined(first[cleared.id]);
      assert.isUndefined(first[ProjectId.make("stale")]);
      assert.isNull((yield* settings.getSettings).globalMainThreadId);
      const firstId = first[previous.id]!;
      assert.notEqual(firstId, existingWork);
      assert.equal(
        (yield* orchestrator.getThreadProjection(existingWork)).thread.title,
        "Ongoing work",
      );
      const firstShell = yield* orchestrator.getThreadProjection(firstId);
      assert.equal(firstShell.thread.title, "Project main");
      assert.deepEqual(
        firstShell.thread.modelSelection,
        (yield* settings.getSettings).orchestratorModel,
      );
      assert.deepEqual(firstShell.messages, []);
      assert.deepEqual(firstShell.runs, []);
      // Simulate a lost settings write after the shell receipt was committed.
      yield* ensureProjectMain(previous).pipe(
        Effect.provideService(ServerSettings.ServerSettingsService, {
          ...settings,
          getSettings: Effect.map(settings.getSettings, (s) => ({
            ...s,
            projectMainThreadIds: {},
          })),
        }),
      );
      assert.equal((yield* settings.getSettings).projectMainThreadIds[previous.id], firstId);
      const event = yield* events.appendProjectEvent({
        aggregateKind: "project",
        aggregateId: added.id,
        type: "project.created",
        eventId: EventId.make("event:new"),
        occurredAt: now,
        commandId: CommandId.make("command:new"),
        causationEventId: null,
        correlationId: null,
        metadata: {},
        payload: {
          projectId: added.id,
          title: added.title,
          workspaceRoot: added.workspaceRoot,
          createdAt: now,
          updatedAt: now,
          defaultModelSelection: null,
          scripts: [],
        },
      });
      yield* events.publishCommitted([event]);
      yield* TestClock.adjust("5 seconds");
      yield* Deferred.await(bound);
      assert.equal(subscriptions, 2);
      assert.equal(newProjectSaves, 2);
      const newId = (yield* settings.getSettings).projectMainThreadIds[added.id]!;
      assert.deepEqual((yield* orchestrator.getThreadProjection(newId)).runs, []);
      assert.lengthOf(yield* orchestrator.listActiveShellIndex(), 4);
      yield* settings.updateSettings({ projectMainThreadIds: { [previous.id]: null } });
      yield* ensureProjectMain(previous);
      assert.isUndefined((yield* settings.getSettings).projectMainThreadIds[previous.id]);
    }).pipe(Effect.provide(layer)),
);
