import {
  CommandId,
  DEFAULT_MODEL,
  DEFAULT_PROVIDER_INTERACTION_MODE,
  type OrchestrationProjectShell,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ServerSettings from "../serverSettings.ts";

// Commit only a thread shell. Both IDs are stable so a restart between the
// thread receipt and the settings write resumes the same operation.
export const ensureProjectMain = Effect.fn("ensureProjectMain")(function* (
  project: OrchestrationProjectShell,
) {
  if (project.archivedAt != null) return;
  const settingsService = yield* ServerSettings.ServerSettingsService;
  const settings = yield* settingsService.getSettings;
  if (
    Object.hasOwn(settings.projectMainThreadIds, project.id) ||
    Object.hasOwn(settings.clearedProjectMains, project.id)
  )
    return;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const defaults = resolveProjectSettings(settings, project.id, project).settings;
  const threadId = ThreadId.make(`thread:project-main:${project.id}`);
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make(`command:project-main:${project.id}`),
    threadId,
    projectId: project.id,
    title: "Project main",
    titleRenamed: true,
    modelSelection: defaults.defaultModelSelection ?? {
      instanceId: ProviderInstanceId.make("codex"),
      model: DEFAULT_MODEL,
    },
    runtimeMode: defaults.defaultRuntimeMode,
    interactionMode: DEFAULT_PROVIDER_INTERACTION_MODE,
    branch: null,
    worktreePath: null,
    createdBy: "system",
    creationSource: "server",
  });
  const shell = yield* orchestrator.getThreadShell(threadId);
  if (
    !shell ||
    shell.projectId !== project.id ||
    shell.deletedAt !== null ||
    shell.archivedAt !== null ||
    shell.createdBy !== "system" ||
    shell.creationSource !== "server" ||
    shell.lineage.parentThreadId !== null
  )
    return;
  yield* settingsService.updateSettings({
    discoverProjectMain: { projectId: project.id, threadId },
  });
});

export const startProjectMains = Effect.gen(function* () {
  const store = yield* ProjectStore.ProjectStoreV2;
  const events = yield* ApplicationEvents.OrchestrationEventStore;
  let afterSequence = yield* events.latestApplicationSequence;
  const settingsService = yield* ServerSettings.ServerSettingsService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const reconcileBinding = Effect.fn("reconcileBinding")(function* (threadId: ThreadId) {
    const settings = yield* settingsService.getSettings;
    if (
      (settings.globalMainThreadId !== threadId || settings.telegramMainPinned) &&
      !Object.values(settings.projectMainThreadIds).includes(threadId)
    )
      return;
    const shell = yield* orchestrator.getThreadShell(threadId);
    if (!shell || shell.archivedAt !== null || shell.deletedAt !== null) {
      yield* settingsService.updateSettings({ retireCoordinatorThread: threadId });
    }
  });
  const ensure = (project: OrchestrationProjectShell) =>
    ensureProjectMain(project).pipe(
      Effect.retry({ times: 1 }),
      Effect.catchCause(() =>
        Effect.logWarning("Could not provision project main.", { projectId: project.id }),
      ),
    );
  const settings = yield* settingsService.getSettings;
  const boundThreads = new Set(Object.values(settings.projectMainThreadIds));
  if (settings.globalMainThreadId) boundThreads.add(settings.globalMainThreadId);
  yield* Effect.forEach(boundThreads, reconcileBinding, { discard: true });
  yield* Effect.forEach(yield* store.listShells(), ensure, { discard: true });
  yield* Effect.suspend(() =>
    events
      .streamProjectedApplicationEvents({
        afterSequence,
        filter: (event) =>
          "aggregateKind" in event
            ? event.type !== "project.deleted"
            : event.event.type === "thread.deleted" || event.event.type === "thread.archived",
        project: (event) => ({
          sequence: event.sequence,
          projectId: "aggregateKind" in event ? event.aggregateId : null,
          threadId: "event" in event ? event.event.threadId : null,
        }),
      })
      .pipe(
        Stream.runForEach((change) =>
          Effect.gen(function* () {
            if (change.threadId) yield* reconcileBinding(change.threadId);
            if (change.projectId) {
              const project = yield* store.getShell(change.projectId);
              if (Option.isSome(project)) yield* ensure(project.value);
            }
            afterSequence = change.sequence;
          }),
        ),
      ),
  ).pipe(
    Effect.tapError((cause) =>
      Effect.logWarning("Project coordinator event stream will retry.", { cause }),
    ),
    Effect.retry(Schedule.spaced("5 seconds")),
    Effect.forkScoped,
  );
});
