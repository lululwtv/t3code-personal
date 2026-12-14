/**
 * Task start and verified completion → one tracker ticket per work item, only for projects with an
 * explicit binding. A filed ticket is always reconciled and closed where it was filed.
 * @module issue/TaskTicketLifecycle
 */
import { ProjectId } from "@t3tools/contracts";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import type { TaskTicketRecord } from "../persistence/TaskTickets.ts";
import * as TaskTicketPersistence from "../persistence/TaskTickets.ts";
import * as IssueService from "./IssueService.ts";
import {
  makeTaskTickets,
  TaskTicketError,
  type CompleteTaskTicketResult,
  type TaskTicketBinding,
} from "./TaskTickets.ts";

export interface TaskTicketProjectBinding extends TaskTicketBinding {
  readonly projectId: ProjectId;
  /** Must match exactly one of the project's tracker bindings; never chosen among several. */
  readonly tracker: string;
  readonly host: string;
  readonly scope: string;
}

export interface TaskTicketLifecycleConfig {
  /** Projects with no entry here never get tickets filed or closed. */
  readonly bindings: ReadonlyArray<TaskTicketProjectBinding>;
}

export class TaskTicketLifecycleSettings extends Context.Service<
  TaskTicketLifecycleSettings,
  TaskTicketLifecycleConfig
>()("t3/issue/TaskTicketLifecycle/TaskTicketLifecycleSettings") {}

/**
 * The accepted owner transition #49 records when a work item moves to completed after its owner
 * verified it. Only that accepted record converts into a completion; evidence text, a schedule, a
 * prompt or a tracker's own status never does.
 */
export interface AcceptedCompletionTransition {
  readonly projectId: ProjectId;
  readonly itemId: string;
  /** The durable transition's own id: one completion per transition across replays. */
  readonly transitionId: string;
  readonly to: "completed";
  readonly accepted: true;
  readonly acceptedAt: string;
}

declare const verifiedCompletion: unique symbol;
/** Only `verifiedCompletionFromTransition` produces one. */
export interface VerifiedTaskCompletion {
  readonly [verifiedCompletion]: true;
  readonly projectId: ProjectId;
  readonly itemId: string;
  readonly transitionId: string;
  readonly acceptedAt: string;
}

/** The single hook for #49: re-checks the accepted shape at runtime, since callers may be untyped. */
export const verifiedCompletionFromTransition = (
  transition: AcceptedCompletionTransition,
): Option.Option<VerifiedTaskCompletion> =>
  transition.accepted === true &&
  transition.to === "completed" &&
  transition.itemId.trim() !== "" &&
  transition.transitionId.trim() !== "" &&
  transition.acceptedAt.trim() !== ""
    ? Option.some({
        projectId: transition.projectId,
        itemId: transition.itemId,
        transitionId: transition.transitionId,
        acceptedAt: transition.acceptedAt,
      } as VerifiedTaskCompletion)
    : Option.none();

export interface TaskStartedEvent {
  readonly projectId: ProjectId;
  /** The owner work item's stable ID: one ticket per item across restarts and retries. */
  readonly itemId: string;
  readonly title: string;
  readonly body: string;
  readonly reuse?: { readonly key: string; readonly closeOnCompletion: boolean } | undefined;
}

export type TaskTicketLifecycleResult<A> =
  | { readonly status: "disabled" }
  | { readonly status: "done"; readonly value: A }
  | { readonly status: "failed"; readonly error: TaskTicketError };

export class TaskTicketLifecycle extends Context.Service<
  TaskTicketLifecycle,
  {
    /** Whether exactly one valid binding is configured for the project; nothing is filed otherwise. */
    readonly bound: (projectId: ProjectId) => boolean;
    /** Never fails: a tracker problem is reported, logged and leaves the task running. */
    readonly taskStarted: (
      event: TaskStartedEvent,
    ) => Effect.Effect<TaskTicketLifecycleResult<TaskTicketRecord>>;
    readonly taskCompleted: (
      completion: VerifiedTaskCompletion,
    ) => Effect.Effect<TaskTicketLifecycleResult<CompleteTaskTicketResult>>;
  }
>()("t3/issue/TaskTicketLifecycle") {}

/** One project's items never share a ticket with another project's same-named item. */
export const taskTicketTaskId = (projectId: ProjectId, itemId: string) =>
  JSON.stringify([projectId, itemId]);

const make = Effect.gen(function* () {
  const issues = yield* IssueService.IssueService;
  const settings = yield* TaskTicketLifecycleSettings;
  const repository = yield* TaskTicketPersistence.TaskTicketRepository;

  const missing = (taskId: string, detail: string) =>
    new TaskTicketError({ taskId, reason: "missing-target", detail });

  /** The configured binding for a project: exactly one, or none at all. */
  const bindingFor = (taskId: string, projectId: ProjectId) => {
    const matches = settings.bindings.filter((binding) => binding.projectId === projectId);
    if (matches.length > 1)
      return Effect.fail(
        missing(taskId, "More than one ticket binding is configured; none is chosen."),
      );
    return Effect.succeed(Option.fromNullishOr(matches[0]));
  };

  /** Tickets bound to exactly one destination of the project, through its current account. */
  const ticketsAt = Effect.fn("TaskTicketLifecycle.ticketsAt")(function* (
    taskId: string,
    projectId: ProjectId,
    select: { readonly tracker: string; readonly host: string; readonly scope: string },
  ) {
    // The success move belongs to one destination: a binding moved elsewhere supplies none.
    const success = settings.bindings.find(
      (binding) =>
        binding.projectId === projectId &&
        binding.tracker === select.tracker &&
        binding.host === select.host &&
        binding.scope === select.scope,
    )?.successTransition;
    const { api, target } = yield* issues
      .projectTracker(projectId, select)
      .pipe(
        Effect.mapError(() =>
          missing(taskId, `The project is no longer bound to ${select.tracker} ${select.scope}.`),
        ),
      );
    return yield* makeTaskTickets(api, target, success).pipe(
      Effect.provideService(TaskTicketPersistence.TaskTicketRepository, repository),
    );
  });

  const stored = (taskId: string) =>
    repository
      .get(taskId)
      .pipe(
        Effect.mapError(
          (error) => new TaskTicketError({ taskId, reason: "persistence", detail: String(error) }),
        ),
      );

  const report = <A>(
    operation: string,
    effect: Effect.Effect<Option.Option<A>, TaskTicketError>,
  ): Effect.Effect<TaskTicketLifecycleResult<A>> =>
    effect.pipe(
      Effect.map(
        Option.match({
          onNone: () => ({ status: "disabled" }) as const,
          onSome: (value) => ({ status: "done", value }) as const,
        }),
      ),
      Effect.catch((error) =>
        Effect.logWarning(`Task ticket ${operation} failed`, error).pipe(
          Effect.as({ status: "failed", error } as const),
        ),
      ),
    );

  return TaskTicketLifecycle.of({
    bound: (projectId) =>
      settings.bindings.filter((binding) => binding.projectId === projectId).length === 1,
    taskStarted: Effect.fn("TaskTicketLifecycle.taskStarted")((event) =>
      report(
        "start",
        Effect.gen(function* () {
          const taskId = taskTicketTaskId(event.projectId, event.itemId);
          const binding = yield* bindingFor(taskId, event.projectId);
          if (Option.isNone(binding)) return Option.none();
          // An existing ticket stays where it was filed, even after the binding changed.
          const existing = yield* stored(taskId);
          const tickets = yield* ticketsAt(
            taskId,
            event.projectId,
            Option.isSome(existing) ? existing.value.record : binding.value,
          );
          return Option.some(
            yield* tickets.start({
              taskId,
              binding: binding.value,
              title: event.title,
              body: event.body,
              reuse: event.reuse,
            }),
          );
        }),
      ),
    ),
    taskCompleted: Effect.fn("TaskTicketLifecycle.taskCompleted")((completion) =>
      report(
        "completion",
        Effect.gen(function* () {
          const taskId = taskTicketTaskId(completion.projectId, completion.itemId);
          const existing = yield* stored(taskId);
          const record = () =>
            repository
              .recordCompletion(taskId, {
                transitionId: completion.transitionId,
                acceptedAt: completion.acceptedAt,
              })
              .pipe(
                Effect.mapError(
                  (error) =>
                    new TaskTicketError({ taskId, reason: "persistence", detail: String(error) }),
                ),
              );
          if (Option.isNone(existing)) {
            const binding = yield* bindingFor(taskId, completion.projectId);
            if (Option.isNone(binding)) return Option.none();
          }
          // Durable first: a binding that is gone for now still closes once it is restored, and a
          // start that has not claimed the task yet closes on it once linked.
          yield* record();
          // Re-read after recording: a start may have claimed the task between the first read and
          // the record, and its own post-claim read may have come before the completion landed.
          const current = Option.isSome(existing) ? existing : yield* stored(taskId);
          if (Option.isNone(current))
            return Option.some({
              closed: false,
              reason: "no-ticket",
              record: null,
            } satisfies CompleteTaskTicketResult);
          const tickets = yield* ticketsAt(taskId, completion.projectId, current.value.record);
          return Option.some(
            yield* tickets.complete({
              taskId,
              completion: {
                transitionId: completion.transitionId,
                acceptedAt: completion.acceptedAt,
              },
            }),
          );
        }),
      ),
    ),
  });
});

/** JSON array of `TaskTicketProjectBinding`; unset means no project is bound. */
export const TASK_TICKET_BINDINGS_ENV = "T3CODE_TASK_TICKET_BINDINGS";

const BINDING_TEXT = [
  "projectId",
  "tracker",
  "host",
  "scope",
  "scopeId",
  "assigneeId",
  "priority",
  "priorityLabel",
] as const;
/** Padding is refused, not trimmed: bindings are matched to trackers by exact text. */
const nonEmpty = (value: unknown): value is string =>
  typeof value === "string" && value !== "" && value.trim() === value;

/**
 * Every entry must be complete and each project bound at most once; anything else binds nothing,
 * so a mistyped list never files tickets against a half-understood target.
 */
export const parseTaskTicketBindings = (
  source: string,
): { readonly bindings: ReadonlyArray<TaskTicketProjectBinding> } | { readonly error: string } => {
  let raw: unknown;
  try {
    raw = JSON.parse(source);
  } catch {
    return { error: "is not JSON." };
  }
  if (!Array.isArray(raw)) return { error: "must be a JSON array of bindings." };
  const bindings: Array<TaskTicketProjectBinding> = [];
  const seen = new Set<string>();
  for (const [index, entry] of raw.entries()) {
    if (typeof entry !== "object" || entry === null || Array.isArray(entry))
      return { error: `entry ${index} is not an object.` };
    const record = entry as Record<string, unknown>;
    const blank = BINDING_TEXT.find((key) => !nonEmpty(record[key]));
    if (blank !== undefined)
      return { error: `entry ${index} needs a non-empty, unpadded ${blank}.` };
    const success = record.successTransition;
    if (
      success !== undefined &&
      (typeof success !== "object" ||
        success === null ||
        !nonEmpty((success as Record<string, unknown>).transitionId) ||
        !nonEmpty((success as Record<string, unknown>).statusId))
    )
      return { error: `entry ${index} has an incomplete successTransition.` };
    const projectId = record.projectId as string;
    if (seen.has(projectId)) return { error: `project ${projectId} is bound more than once.` };
    seen.add(projectId);
    bindings.push({
      projectId: ProjectId.make(projectId),
      tracker: record.tracker as string,
      host: record.host as string,
      scope: record.scope as string,
      scopeId: record.scopeId as string,
      assigneeId: record.assigneeId as string,
      priority: record.priority as string,
      priorityLabel: record.priorityLabel as string,
      ...(success === undefined
        ? {}
        : {
            successTransition: {
              transitionId: (success as Record<string, string>).transitionId!,
              statusId: (success as Record<string, string>).statusId!,
            },
          }),
    });
  }
  return { bindings };
};

/** Bindings from `T3CODE_TASK_TICKET_BINDINGS`; unset or invalid stays inert, never half-bound. */
export const layerSettingsFromConfig = Layer.effect(
  TaskTicketLifecycleSettings,
  Effect.gen(function* () {
    const source = yield* Config.String(TASK_TICKET_BINDINGS_ENV).pipe(
      Config.option,
      Effect.orElseSucceed(() => Option.none<string>()),
    );
    if (Option.isNone(source) || source.value.trim() === "") return { bindings: [] };
    const parsed = parseTaskTicketBindings(source.value);
    if ("error" in parsed) {
      yield* Effect.logError(
        `${TASK_TICKET_BINDINGS_ENV} ${parsed.error} Task tickets stay off for every project.`,
      );
      return { bindings: [] };
    }
    return { bindings: parsed.bindings };
  }),
);

export const layer = Layer.effect(TaskTicketLifecycle, make);
