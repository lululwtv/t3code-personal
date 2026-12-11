/**
 * Files or reuses one verified ticket per task and closes it on verified completion. Creates and
 * closes are claimed in storage first; an uncertain write is reconciled by readback, never repeated.
 */
// @effect-diagnostics-next-line nodeBuiltinImport:off -- Keys and attempt ids are derived synchronously.
import * as NodeCrypto from "node:crypto";

import type { IssueTrackerKind } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type {
  IssueScopeTarget,
  IssueTrackerApi,
  IssueTrackerError,
  TrackerIssueDetail,
} from "@t3tools/source-control-core/server/IssueTracker";
import {
  TaskTicketRepository,
  taskTicketDestination,
  type StoredTaskTicket,
  type TaskTicketCompletion,
  type TaskTicketRecord,
} from "../persistence/TaskTickets.ts";

export class TaskTicketError extends Schema.TaggedError<TaskTicketError>()("TaskTicketError", {
  taskId: Schema.String,
  reason: Schema.Literals([
    "missing-target",
    "binding-changed",
    "unverified-assignee",
    "unverified-priority",
    "unverified-scope",
    "unauthorized",
    "unsupported",
    "reuse-rejected",
    "uncertain-write",
    "tracker",
    "persistence",
  ]),
  detail: Schema.String,
}) {
  override get message(): string {
    return `Task ticket for ${this.taskId} (${this.reason}): ${this.detail}`;
  }
}

/** One project's explicit ticket policy; nothing here is defaulted or inferred. */
export interface TaskTicketBinding {
  /** The scope's stable identity as the tracker reports it (Linear team id, Jira project id). */
  readonly scopeId: string;
  /** The assignee's stable account id, as `listCandidates` reports it. */
  readonly assigneeId: string;
  readonly priority: string;
  /** The tracker label that carries `priority`. */
  readonly priorityLabel: string;
  /**
   * The one move that means "done" where closed states do not say so (Jira): its transition id
   * and the stable id of the status it must land on. Absent there, completion stays pending.
   */
  readonly successTransition?: TaskTicketSuccessTransition | undefined;
}

export interface TaskTicketSuccessTransition {
  readonly transitionId: string;
  readonly statusId: string;
}

export interface StartTaskTicketInput {
  readonly taskId: string;
  readonly binding: TaskTicketBinding;
  readonly title: string;
  readonly body: string;
  /** An existing open ticket the task works on, instead of filing a new one. */
  readonly reuse?: { readonly key: string; readonly closeOnCompletion: boolean } | undefined;
}

export interface CompleteTaskTicketInput {
  readonly taskId: string;
  /** Only an accepted, verified owner transition reaches here; see `TaskTicketLifecycle`. */
  readonly completion: TaskTicketCompletion;
}

export type CompleteTaskTicketResult =
  | { readonly closed: true; readonly record: TaskTicketRecord }
  | {
      readonly closed: false;
      readonly reason:
        | "no-ticket"
        | "not-owned"
        | "closed-elsewhere"
        /** The completion is recorded; the create is still being reconciled. */
        | "create-pending"
        /** Another completion holds a live close claim; it re-reads before any further write. */
        | "close-in-progress"
        /** Recorded, but no configured success move is offered now; retried on the next event. */
        | "awaiting-success-transition";
      readonly record: TaskTicketRecord | null;
    };

/** Stable for one task in one destination: the same key on every retry and restart. */
export const taskTicketIdempotencyKey = (taskId: string, destination: string) =>
  `t3tt${NodeCrypto.createHash("sha256").update(`${destination}\n${taskId}`).digest("hex").slice(0, 32)}`;

/** Alphanumeric only, so Markdown, Jira wiki and HTML escaping all read it back unchanged. */
export const taskTicketMarker = (idempotencyKey: string) => idempotencyKey;

/** How long a close claim excludes other completions before one may re-read and take it over. */
export const CLOSE_LEASE_MS = 5 * 60_000;

const LOOKBACK = 20;

const isCompleted = (state: TrackerIssueDetail["state"]) =>
  state.category === "closed" && state.closeReason === "completed";

/** `api` must already be bound to `target`, the one destination this instance reads and writes. */
export const makeTaskTickets = Effect.fn("TaskTickets.make")(function* (
  api: IssueTrackerApi,
  target: IssueScopeTarget,
  /** Required to close where the tracker has `transition` (Jira); never inferred. */
  success?: TaskTicketSuccessTransition,
) {
  const repository = yield* TaskTicketRepository;
  const kind: IssueTrackerKind = api.kind;
  const destination = taskTicketDestination({ tracker: kind, ...target });

  const fail = (taskId: string, reason: TaskTicketError["reason"], detail: string) =>
    Effect.fail(new TaskTicketError({ taskId, reason, detail }));
  const fromTracker = (taskId: string) => (error: IssueTrackerError) =>
    new TaskTicketError({ taskId, reason: "tracker", detail: error.message });
  const fromStorage = (taskId: string) => (error: unknown) =>
    new TaskTicketError({ taskId, reason: "persistence", detail: String(error) });

  const load = (taskId: string) =>
    repository.get(taskId).pipe(Effect.mapError(fromStorage(taskId)));
  const reload = (taskId: string) =>
    load(taskId).pipe(
      Effect.flatMap(
        Option.match({
          onNone: () => fail(taskId, "persistence", "The claimed record disappeared."),
          onSome: Effect.succeed,
        }),
      ),
    );
  const transition = (from: TaskTicketRecord, to: TaskTicketRecord) =>
    repository.transition(from, to).pipe(Effect.mapError(fromStorage(from.taskId)));
  /** A record filed elsewhere is only ever handled by an instance bound to its own destination. */
  const ensureHere = (record: TaskTicketRecord) =>
    record.destination === destination
      ? Effect.void
      : fail(
          record.taskId,
          "binding-changed",
          `This ticket belongs to ${record.tracker} ${record.scope}, not ${target.scope}.`,
        );

  const getIssue = (taskId: string, key: string) =>
    api.getIssue({ ...target, key }).pipe(Effect.mapError(fromTracker(taskId)));

  /** Fails closed: a tracker that cannot report stable identities is never assumed to match. */
  const sameScope = (record: TaskTicketRecord, detail: TrackerIssueDetail) =>
    detail.identity !== undefined && detail.identity.scopeId === record.scopeId;
  const assignedTo = (record: TaskTicketRecord, detail: TrackerIssueDetail) =>
    detail.identity !== undefined && detail.identity.assigneeIds.includes(record.assigneeId);
  const carriesMarker = (record: TaskTicketRecord, detail: TrackerIssueDetail) =>
    detail.body.includes(record.marker);

  /** The ticket as the tracker holds it must carry the record's scope, assignee, priority and, when filed here, its marker. */
  const verifyReadback = (
    record: TaskTicketRecord,
    detail: TrackerIssueDetail,
  ): Effect.Effect<TaskTicketRecord, TaskTicketError> => {
    if (!sameScope(record, detail))
      return fail(
        record.taskId,
        "unverified-scope",
        `${detail.displayKey} is not in ${record.scope}.`,
      );
    if (!assignedTo(record, detail))
      return fail(
        record.taskId,
        "unverified-assignee",
        `${detail.displayKey} is not assigned to account ${record.assigneeId}.`,
      );
    if (!detail.labels.some((label) => label.name === record.priorityLabel))
      return fail(
        record.taskId,
        "unverified-priority",
        `${detail.displayKey} does not carry ${record.priorityLabel}.`,
      );
    if (record.origin === "created" && !carriesMarker(record, detail))
      return fail(
        record.taskId,
        "unverified-scope",
        `${detail.displayKey} does not carry ${record.marker}.`,
      );
    return Effect.succeed(record);
  };

  /**
   * Every ticket in the destination that carries this record's exact marker. A tracker listing is
   * bounded and its search index lags, so an empty result never proves that no write happened.
   */
  const findCreated = Effect.fn("TaskTickets.findCreated")(function* (record: TaskTicketRecord) {
    const searched = api.capabilities.search
      ? yield* api.listIssues({
          ...target,
          involvement: "all",
          state: "all",
          limit: LOOKBACK,
          query: record.marker,
          sort: "created",
        })
      : { items: [] };
    const recent = yield* api.listIssues({
      ...target,
      involvement: "all",
      state: "all",
      limit: LOOKBACK,
      sort: "created",
      refresh: true,
    });
    const seen = new Set<string>();
    const found: Array<TrackerIssueDetail> = [];
    for (const item of [...searched.items, ...recent.items]) {
      if (seen.has(item.key) || item.title.trim() !== record.title.trim()) continue;
      seen.add(item.key);
      const detail = yield* api.getIssue({ ...target, key: item.key });
      if (carriesMarker(record, detail) && sameScope(record, detail)) found.push(detail);
    }
    return found;
  });

  /**
   * Reconciles a create to `open`, or fails `uncertain-write` while it may still land. A linked
   * ticket whose readback does not verify stays `unverified` and fails every time it is replayed.
   */
  const reconcileCreate = Effect.fn("TaskTickets.reconcileCreate")(function* (
    record: TaskTicketRecord,
  ): Effect.fn.Return<TaskTicketRecord, TaskTicketError> {
    if (record.phase === "unverified") return yield* verifyLinked(record);
    if (record.phase !== "creating") return record;
    const found = yield* findCreated(record).pipe(Effect.mapError(fromTracker(record.taskId)));
    if (found.length > 1)
      return yield* fail(
        record.taskId,
        "uncertain-write",
        `${found.map((detail) => detail.displayKey).join(", ")} all carry ${record.marker}; resolve by hand.`,
      );
    const [ticket] = found;
    if (!ticket)
      return yield* fail(
        record.taskId,
        "uncertain-write",
        `A create under ${record.marker} may have reached ${record.scope} but no ticket carries it yet; it stays pending and is never filed again.`,
      );
    return yield* link(record, ticket);
  });

  /** Stores the tracker's ticket as `unverified`, then opens it only once its readback verifies. */
  const link = Effect.fn("TaskTickets.link")(function* (
    record: TaskTicketRecord,
    ticket: { readonly key: string; readonly displayKey: string; readonly url: string },
  ): Effect.fn.Return<TaskTicketRecord, TaskTicketError> {
    const linked: TaskTicketRecord = {
      ...record,
      phase: "unverified",
      key: ticket.key,
      displayKey: ticket.displayKey,
      url: ticket.url,
    };
    if (!(yield* transition(record, linked)))
      return yield* reconcileCreate((yield* reload(record.taskId)).record);
    return yield* verifyLinked(linked);
  });

  /** Opens an `unverified` ticket only when the tracker reads it back exactly as recorded. */
  const verifyLinked = Effect.fn("TaskTickets.verifyLinked")(function* (
    record: TaskTicketRecord,
  ): Effect.fn.Return<TaskTicketRecord, TaskTicketError> {
    if (record.key === null)
      return yield* fail(record.taskId, "persistence", "An unverified ticket has no key.");
    const detail = yield* getIssue(record.taskId, record.key);
    yield* verifyReadback(record, detail);
    const issueId = detail.identity?.issueId;
    if (issueId === undefined)
      return yield* fail(
        record.taskId,
        "unverified-scope",
        `${kind} did not report a stable id for ${detail.displayKey}.`,
      );
    const opened: TaskTicketRecord = { ...record, phase: "open", issueId };
    if (yield* transition(record, opened)) return opened;
    const current = (yield* reload(record.taskId)).record;
    return current.phase === "unverified"
      ? yield* fail(
          record.taskId,
          "uncertain-write",
          "The ticket's verification raced another writer; it is re-read on the next event.",
        )
      : yield* reconcileCreate(current);
  });

  /** Closes the ticket for a recorded completion; safe to call from any number of completions. */
  const close = Effect.fn("TaskTickets.close")(function* (
    stored: StoredTaskTicket,
  ): Effect.fn.Return<CompleteTaskTicketResult, TaskTicketError> {
    const taskId = stored.record.taskId;
    let record = stored.record;
    if (record.phase === "creating" || record.phase === "unverified") {
      const reconciled = yield* Effect.result(reconcileCreate(record));
      if (reconciled._tag === "Failure") {
        if (reconciled.failure.reason !== "uncertain-write") return yield* reconciled.failure;
        return {
          closed: false,
          reason: "create-pending",
          record,
        } satisfies CompleteTaskTicketResult;
      }
      record = reconciled.success;
    }
    if (record.phase === "closed")
      return { closed: true, record } satisfies CompleteTaskTicketResult;
    if (!record.closeOnCompletion || record.key === null)
      return { closed: false, reason: "not-owned", record } satisfies CompleteTaskTicketResult;
    const configured = api.transition !== undefined;
    if (!configured && !api.setState)
      return yield* fail(taskId, "unsupported", `${kind} cannot change state.`);
    // The write itself must re-check the exact issue and scope; a tracker that cannot is refused.
    if (api.verifiesExpected !== true)
      return yield* fail(
        taskId,
        "unsupported",
        `${kind} cannot verify the exact ticket at the moment it closes it.`,
      );
    const issueId = record.issueId ?? null;
    if (issueId === null)
      return yield* fail(taskId, "unverified-scope", "The ticket has no verified stable id.");
    const expected = {
      issueId,
      scopeId: record.scopeId,
      ...(record.origin === "created" ? { marker: record.marker } : {}),
    };
    const key = record.key;
    const pending = {
      closed: false,
      reason: "awaiting-success-transition",
      record,
    } satisfies CompleteTaskTicketResult;
    /** A configured move is proven only by its destination's id, never a category or a name. */
    const reached = (issue: TrackerIssueDetail) =>
      configured
        ? success !== undefined && issue.identity?.stateId === success.statusId
        : isCompleted(issue.state);

    const finish = Effect.fn("TaskTickets.finish")(function* (from: TaskTicketRecord) {
      const closed: TaskTicketRecord = { ...from, phase: "closed", closeAttempt: null };
      if (yield* transition(from, closed)) return { closed: true, record: closed } as const;
      const current = (yield* reload(taskId)).record;
      if (current.phase === "closed") return { closed: true, record: current } as const;
      return { closed: false, reason: "close-in-progress", record: current } as const;
    });

    const detail = yield* getIssue(taskId, key);
    if (
      !sameScope(record, detail) ||
      detail.identity?.issueId !== issueId ||
      (record.origin === "created" && !carriesMarker(record, detail))
    )
      return { closed: false, reason: "not-owned", record } satisfies CompleteTaskTicketResult;
    if (reached(detail)) return yield* finish(record);
    if (detail.state.category === "closed")
      return {
        closed: false,
        reason: "closed-elsewhere",
        record,
      } satisfies CompleteTaskTicketResult;

    const now = yield* Clock.currentTimeMillis;
    if (
      record.phase === "closing" &&
      record.closeAttempt &&
      now - record.closeAttempt.at < CLOSE_LEASE_MS
    )
      return {
        closed: false,
        reason: "close-in-progress",
        record,
      } satisfies CompleteTaskTicketResult;

    // Current authorization, checked right before the write.
    yield* api
      .getViewer({ cwd: target.cwd, host: target.host })
      .pipe(
        Effect.mapError(
          (error) => new TaskTicketError({ taskId, reason: "unauthorized", detail: error.message }),
        ),
      );
    if (!detail.viewerPermissions.setState)
      return yield* fail(taskId, "unauthorized", `Not allowed to close ${detail.displayKey} now.`);
    const offered =
      success !== undefined &&
      (detail.identity?.transitions ?? []).some(
        (move) => move.id === success.transitionId && move.toStateId === success.statusId,
      );
    if (configured && !offered) return pending;
    const done = configured ? undefined : detail.states.find(isCompleted);
    if (!configured && !done)
      return yield* fail(taskId, "unsupported", `${detail.displayKey} has no completed state.`);

    const claimed: TaskTicketRecord = {
      ...record,
      phase: "closing",
      closeAttempt: { id: NodeCrypto.randomUUID(), at: now },
    };
    if (!(yield* transition(record, claimed))) {
      const current = (yield* reload(taskId)).record;
      if (current.phase === "closed") return { closed: true, record: current } as const;
      return { closed: false, reason: "close-in-progress", record: current } as const;
    }
    const write =
      configured && success !== undefined
        ? api.transition!({
            ...target,
            key,
            transitionId: success.transitionId,
            toStateId: success.statusId,
            expected,
          })
        : api.setState!({ ...target, key, state: done!.name, expected });
    yield* write.pipe(
      Effect.mapError(
        (error) =>
          new TaskTicketError({
            taskId,
            reason: "uncertain-write",
            detail: `${error.message}; the close stays claimed and is re-read before any retry.`,
          }),
      ),
    );
    const after = yield* getIssue(taskId, key);
    if (
      after.identity?.issueId !== issueId ||
      !sameScope(record, after) ||
      (record.origin === "created" && !carriesMarker(record, after))
    )
      return yield* fail(
        taskId,
        "uncertain-write",
        `${after.displayKey} no longer reads back as the recorded ticket; it is re-read before any retry.`,
      );
    if (!reached(after))
      return yield* fail(
        taskId,
        "uncertain-write",
        `${after.displayKey} did not read back as completed; it is re-read before any retry.`,
      );
    return yield* finish(claimed);
  });

  /** A start that finds a recorded completion closes too, but its own result stays the ticket. */
  const closeQuietly = (stored: StoredTaskTicket) =>
    close(stored).pipe(
      Effect.catch((error) => Effect.logWarning("Task ticket close after start failed", error)),
      Effect.asVoid,
    );

  /**
   * Before any write: the configured destination must report the binding's exact stable scope id
   * (a renamed or reused name or key never passes), and the assignee must be one account by id.
   */
  const resolveDestination = Effect.fn("TaskTickets.resolveDestination")(function* (
    taskId: string,
    binding: TaskTicketBinding,
  ) {
    if (!api.capabilities.create || !api.capabilities.assignees || !api.capabilities.labels)
      return yield* fail(taskId, "unsupported", `${kind} cannot file assigned, labelled tickets.`);
    if (!api.create || !api.listCandidates)
      return yield* fail(taskId, "unsupported", `${kind} cannot file assigned, labelled tickets.`);
    // Current authorization before any write.
    yield* api
      .getViewer({ cwd: target.cwd, host: target.host })
      .pipe(
        Effect.mapError(
          (error) => new TaskTicketError({ taskId, reason: "unauthorized", detail: error.message }),
        ),
      );
    const candidates = yield* api
      .listCandidates({ ...target })
      .pipe(Effect.mapError(fromTracker(taskId)));
    // By stable account id only: two people may share a login or display name, and a login can
    // be renamed. The write still names them the way this tracker addresses them.
    if (candidates.scopeId === undefined || candidates.scopeId !== binding.scopeId)
      return yield* fail(
        taskId,
        "unverified-scope",
        candidates.scopeId === undefined
          ? `${kind} did not report a stable id for ${target.scope}; nothing is written.`
          : `${target.scope} is ${candidates.scopeId}, not the bound ${binding.scopeId}; nothing is written.`,
      );
    const matches = candidates.assignees.filter(
      (candidate) => candidate.accountId === binding.assigneeId,
    );
    const [match] = matches;
    if (matches.length !== 1 || match === undefined)
      return yield* fail(
        taskId,
        "unverified-assignee",
        `Account ${binding.assigneeId} is not assignable in ${target.scope}.`,
      );
    return { create: api.create, assignee: match.id };
  });

  const start = Effect.fn("TaskTickets.start")(function* (
    input: StartTaskTicketInput,
  ): Effect.fn.Return<TaskTicketRecord, TaskTicketError> {
    const taskId = input.taskId;
    const existing = yield* load(taskId);
    if (Option.isSome(existing)) {
      yield* ensureHere(existing.value.record);
      const record = yield* reconcileCreate(existing.value.record);
      // Re-read after linking: a completion may have been recorded while the ticket was linked.
      const stored = yield* reload(taskId);
      if (stored.completion !== null) yield* closeQuietly(stored);
      return record;
    }

    const binding = input.binding;
    const { create, assignee } = yield* resolveDestination(taskId, binding);
    const idempotencyKey = taskTicketIdempotencyKey(taskId, destination);
    const base = {
      taskId,
      destination,
      tracker: kind,
      cwd: target.cwd,
      host: target.host,
      scope: target.scope,
      scopeId: binding.scopeId,
      idempotencyKey,
      marker: taskTicketMarker(idempotencyKey),
      assigneeId: binding.assigneeId,
      priority: binding.priority,
      priorityLabel: binding.priorityLabel,
      closeAttempt: null,
    };

    if (input.reuse) {
      const detail = yield* getIssue(taskId, input.reuse.key);
      if (detail.state.category !== "open")
        return yield* fail(taskId, "reuse-rejected", `${detail.displayKey} is not open.`);
      const reused: TaskTicketRecord = {
        ...base,
        title: detail.title,
        origin: "reused",
        closeOnCompletion: input.reuse.closeOnCompletion,
        phase: "open",
        key: detail.key,
        issueId: detail.identity?.issueId ?? null,
        displayKey: detail.displayKey,
        url: detail.url,
      };
      if (reused.issueId === null)
        return yield* fail(
          input.taskId,
          "reuse-rejected",
          `${kind} did not report a stable id for ${detail.displayKey}.`,
        );
      // Exact team/project, assignee and priority before binding someone else's ticket.
      yield* verifyReadback(reused, detail).pipe(
        Effect.mapError(
          (error) =>
            new TaskTicketError({ taskId, reason: "reuse-rejected", detail: error.detail }),
        ),
      );
      if (yield* repository.claim(reused).pipe(Effect.mapError(fromStorage(taskId)))) {
        // A verified completion may have been recorded before this claim.
        const stored = yield* reload(taskId);
        if (stored.completion !== null) yield* closeQuietly(stored);
        return reused;
      }
      return yield* start(input);
    }

    const pending: TaskTicketRecord = {
      ...base,
      title: input.title,
      origin: "created",
      closeOnCompletion: true,
      phase: "creating",
      key: null,
      displayKey: null,
      url: null,
    };
    if (!(yield* repository.claim(pending).pipe(Effect.mapError(fromStorage(taskId)))))
      return yield* start(input);
    const created = yield* Effect.result(
      create({
        ...target,
        title: input.title,
        body: `${input.body}\n\nT3 task ticket ${pending.marker}`,
        labels: [binding.priorityLabel],
        assignees: [assignee],
        // Stable ids: the tracker creates against exactly these or fails, never by name.
        scopeId: binding.scopeId,
        assigneeIds: [binding.assigneeId],
        idempotencyKey,
      }),
    );
    // A failed create may still have been accepted: reconcile by the exact marker, never refile.
    const record =
      created._tag === "Failure"
        ? yield* reconcileCreate(pending)
        : yield* link(pending, created.success);
    // A verified completion may have arrived while the create was in flight.
    const stored = yield* reload(taskId);
    if (stored.completion !== null) yield* closeQuietly(stored);
    return record;
  });

  const complete = Effect.fn("TaskTickets.complete")(function* (input: CompleteTaskTicketInput) {
    // Durable before anything else, so a start that has not claimed the task yet still closes on it.
    yield* repository
      .recordCompletion(input.taskId, input.completion)
      .pipe(Effect.mapError(fromStorage(input.taskId)));
    const existing = yield* load(input.taskId);
    if (Option.isNone(existing))
      return {
        closed: false,
        reason: "no-ticket",
        record: null,
      } satisfies CompleteTaskTicketResult;
    yield* ensureHere(existing.value.record);
    return yield* close(yield* reload(input.taskId));
  });

  return { destination, start, complete };
});

export type TaskTickets = Effect.Success<ReturnType<typeof makeTaskTickets>>;
