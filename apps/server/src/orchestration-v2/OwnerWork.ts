import type { OwnerQueueAction, OwnerQueueEntry } from "@t3tools/contracts";
import { reduceDeliveryLoop, requiredStep, type DeliveryLoop } from "./DeliveryLoop.ts";
/**
 * Durable owner work loop (#49): one work item per stable source ID, one current item at a time.
 * Completion, retry exhaustion and explicit user-step waits release the next queued item.
 * User pauses and cancellations leave the queue parked.
 */

export type WorkActor =
  /** A trusted, authenticated instruction from the owning user (composer or paired bridge). */
  | { readonly kind: "user" }
  /** The owning chat's own run reporting on its current item. */
  | { readonly kind: "owner" }
  /** Another agent or thread. It can add work but cannot advance, hold or cancel it. */
  | { readonly kind: "peer"; readonly threadId: string }
  /** Server-observed events such as a finished delegate task or an answered approval. */
  | { readonly kind: "system" };

export type WorkDependency =
  | { readonly kind: "pull_request"; readonly url: string; readonly headSha: string }
  | { readonly kind: "pull_request_merge"; readonly url: string }
  | { readonly kind: "task"; readonly taskId: string }
  | { readonly kind: "approval"; readonly requestId: string }
  | { readonly kind: "user"; readonly reason: string }
  | { readonly kind: "time"; readonly dueAt: string }
  | { readonly kind: "access"; readonly ref: string };

export type WorkItemStatus =
  | "ready"
  | "active"
  | "blocked"
  | "paused"
  | "stalled"
  | "completed"
  | "cancelled"
  | "superseded";

/** The message that admitted an item, kept so its first delivery can be replayed exactly. */
export interface WorkSource {
  readonly slack?: {
    readonly workspace: string;
    readonly channel: string;
    readonly threadTs: string;
  };
  readonly commandId: string;
  readonly messageId: string;
  /** `user` or the sending peer thread. */
  readonly sender: "user" | { readonly threadId: string };
  /**
   * The authenticated dispatch exactly as admitted (JSON): the user's `message.dispatch` command
   * or the peer's send input, with attachments, model selection and handover context. Replay
   * sends it unchanged, so its command ID and authority never change.
   */
  readonly envelope: string;
}

export interface WorkItem {
  readonly id: string;
  readonly loop?: DeliveryLoop;
  readonly loopUnreadable?: true;
  readonly ownerThreadId: string;
  readonly sourceId: string;
  readonly seq: number;
  readonly title: string;
  readonly nextStep: string;
  readonly status: WorkItemStatus;
  /** Status to restore when a paused item resumes. */
  readonly blockedSince?: string;
  readonly heldStatus: WorkItemStatus | null;
  readonly dependency: WorkDependency | null;
  /** Accepted evidence, or while `pendingRunId` is set, the read-only claim awaiting its answer. */
  readonly evidence: string | null;
  /** The live owner run whose `task_completed` was accepted. */
  readonly completedRunId: string | null;
  /** `receipt`: matched a trusted tool or command receipt. `response`: the run's settled answer. */
  readonly completionProof: CompletionProof | null;
  /** A read-only completion claimed by this run, closed when that run completes with an answer. */
  readonly pendingRunId: string | null;
  /** Bumped each time the item (re)starts; 0 means it never started. */
  readonly revision: number;
  readonly source: WorkSource | null;
}

export interface WorkDispatch {
  /** `${itemId}#${revision}`: two wakes for the same step reserve the same dispatch. */
  readonly id: string;
  readonly ownerThreadId: string;
  readonly itemId: string;
  readonly revision: number;
  /**
   * `source`: the admitting message, held until now, is delivered as first sent. `prompt`: the
   * server sends a resume prompt.
   */
  readonly kind: "task" | "source" | "prompt" | "review" | "escalate";
  /** The settled run and its reserved wake are committed together. */
  readonly endedRunId?: string;
  readonly reviewer?: string;
  readonly followUp?: WorkSource;
  /** `withdrawn`: the admitting send failed, so a replay of it is an ordinary send again. */
  /**
   * `claimed`: the dispatcher committed to sending it, serialized with the user's holds in one
   * store transaction. A hold committed first cancels a pending reservation, so it never sends; a
   * claim committed first is sent (idempotently, also by recovery) and Stop handles its run.
   */
  readonly status: "pending" | "claimed" | "sent" | "cancelled" | "withdrawn";
  /**
   * Reserved by the admitting send itself (the item was the only open work), not by a preceding
   * item's completion. Only this reservation may be retried by the same send.
   */
  readonly initial?: boolean;
}

export interface OwnerWorkState {
  readonly items: ReadonlyArray<WorkItem>;
  readonly dispatches: ReadonlyArray<WorkDispatch>;
}

export type CompletionProof = "receipt" | "response";

/** The caller's live run as the server observed it, never as the model described it. */
export interface CompletionRun {
  readonly runId: string;
  /** The live message, or a delivery verified to precede this run in its thread. */
  readonly userMessageId: string;
  readonly delegateTaskId?: string;
}

export type WorkRejection =
  | "unauthorized"
  | "wrong_run"
  | "unverified_evidence"
  | "unknown_item"
  | "not_active"
  | "closed"
  | "pending_approval"
  | "loop_open"
  | "missing_evidence"
  | "not_delivered"
  | "held"
  | "queue_changed";

export type WorkResult =
  | {
      readonly ok: true;
      readonly state: OwnerWorkState;
      /** True when the input was a replay and nothing changed. */
      readonly duplicate: boolean;
      readonly blockedItemId?: string;
      readonly cleared?: ReadonlyArray<WorkItem>;
      readonly startedAfterEscalation?: WorkDispatch | null;
      /** The dispatch this transition reserved, if any. */
      readonly next: WorkDispatch | null;
    }
  | { readonly ok: false; readonly reason: Exclude<WorkRejection, "loop_open"> }
  | { readonly ok: false; readonly reason: "loop_open"; readonly requiredStep: string };

function loopCompletionBlocker(item: WorkItem): string | null {
  if (item.loopUnreadable)
    return "Delivery loop unreadable. Restore it before completing this item.";
  const loop = item.loop;
  return loop && loop.stage !== "done" && loop.stage !== "cancelled" ? requiredStep(loop) : null;
}

export const workItemId = (ownerThreadId: string, sourceId: string) =>
  `work:${ownerThreadId}:${sourceId}`;

const deferredSourceId = (key: string) => `deferred:${key}`;

export const deferredItemId = (ownerThreadId: string, key: string) =>
  workItemId(ownerThreadId, deferredSourceId(key));

export const dependencyKey = (dependency: WorkDependency): string => {
  switch (dependency.kind) {
    case "pull_request":
      return `pr:${dependency.url}@${dependency.headSha}`;
    case "pull_request_merge":
      return `pr-merge:${dependency.url}`;
    case "task":
      return `task:${dependency.taskId}`;
    case "approval":
      return `approval:${dependency.requestId}`;
    case "user":
      return `user:${dependency.reason}`;
    case "time":
      return `time:${dependency.dueAt}`;
    case "access":
      return `access:${dependency.ref}`;
  }
};

const OPEN: ReadonlySet<WorkItemStatus> = new Set(["ready", "active", "blocked", "paused"]);
export const isOpen = (item: WorkItem) => OPEN.has(item.status);

const bySeq = (a: WorkItem, b: WorkItem) => a.seq - b.seq;

export const isDeferredWork = (item: WorkItem): boolean =>
  item.source === null && item.sourceId.startsWith("deferred:");

/** Deferred registrations run independently of the admission queue. */
export const currentItem = (state: OwnerWorkState): WorkItem | undefined =>
  state.items
    .filter((item) => item.status === "active" && !isDeferredWork(item))
    .toSorted(bySeq)[0];

const replace = (state: OwnerWorkState, next: WorkItem): OwnerWorkState => ({
  ...state,
  items: state.items.map((item) => (item.id === next.id ? next : item)),
});

const unchanged = (state: OwnerWorkState): WorkResult => ({
  ok: true,
  state,
  duplicate: true,
  next: null,
});

const changed = (state: OwnerWorkState, next: WorkDispatch | null = null) => ({
  ok: true as const,
  state,
  duplicate: false,
  next,
});

const cancelDispatches = (
  dispatches: ReadonlyArray<WorkDispatch>,
  itemIds: ReadonlySet<string>,
): ReadonlyArray<WorkDispatch> =>
  dispatches.map((dispatch) =>
    itemIds.has(dispatch.itemId) && dispatch.status === "pending"
      ? { ...dispatch, status: "cancelled" as const }
      : dispatch,
  );

/** Whether the item's admitted message reached its owner: only a sent source dispatch counts. */
export const sourceDelivered = (state: OwnerWorkState, itemId: string): boolean =>
  state.dispatches.some(
    (dispatch) =>
      dispatch.itemId === itemId && dispatch.kind === "source" && dispatch.status === "sent",
  );

/**
 * The item's own admission-time reservation, still unsent: its admitting send was interrupted
 * before acknowledgement, so no run exists to deliver it and a retry of that send may.
 */
export const pendingInitialReservation = (
  state: OwnerWorkState,
  itemId: string,
): WorkDispatch | undefined =>
  state.dispatches.find(
    (dispatch) =>
      dispatch.itemId === itemId &&
      dispatch.initial === true &&
      dispatch.kind === "source" &&
      (dispatch.status === "pending" || dispatch.status === "claimed"),
  );

/** (Re)start one item under a new revision and reserve how it is delivered. */
function start(
  state: OwnerWorkState,
  item: WorkItem,
  kind: WorkDispatch["kind"],
  initial = false,
  recovery?: Pick<WorkDispatch, "endedRunId" | "followUp">,
): { state: OwnerWorkState; next: WorkDispatch } {
  const active: WorkItem = {
    ...item,
    status: "active",
    heldStatus: null,
    dependency: null,
    pendingRunId: null,
    // A rejected follow-up returns to its review. Never reuse its command's reservation.
    revision:
      state.dispatches.reduce(
        (max, entry) => (entry.itemId === item.id ? Math.max(max, entry.revision) : max),
        item.revision,
      ) + 1,
  };
  // Until its admitted message is actually delivered, the item still holds it: a restart (for
  // example a resume after pausing an unsent reservation) delivers that, not a prompt.
  const deliveredAs = item.source !== null && !sourceDelivered(state, item.id) ? "source" : kind;
  const id = `${active.id}#${active.revision}`;
  const existing = state.dispatches.find((dispatch) => dispatch.id === id);
  const dispatch: WorkDispatch = existing ?? {
    id,
    ownerThreadId: active.ownerThreadId,
    itemId: active.id,
    revision: active.revision,
    kind: deliveredAs,
    status: "pending",
    ...(initial && { initial: true }),
    ...recovery,
  };
  return {
    state: {
      items: replace(state, active).items,
      dispatches: existing ? state.dispatches : [...state.dispatches, dispatch],
    },
    next: dispatch,
  };
}

const findItem = (state: OwnerWorkState, itemId: string) =>
  state.items.find((entry) => entry.id === itemId);

function controlLoop(item: WorkItem, type: "cancel" | "resume", now?: string): WorkItem {
  if (!item.loop || item.loopUnreadable) return item;
  const result = reduceDeliveryLoop(item.loop, { type }, now ?? item.loop.updatedAt);
  return result.ok && !result.duplicate
    ? { ...item, loop: result.loop, nextStep: result.requiredStep }
    : item;
}

const retire = (item: WorkItem, status: "cancelled" | "superseded", now?: string): WorkItem => ({
  ...controlLoop(item, "cancel", now),
  status,
  heldStatus: null,
});

export function recordRequest(
  state: OwnerWorkState,
  input: {
    readonly ownerThreadId: string;
    readonly sourceId: string;
    readonly actor: WorkActor;
    readonly title: string;
    readonly nextStep: string;
    readonly source?: WorkSource;
    readonly dependency?: WorkDependency;
    /** Item IDs this request explicitly replaces. Only the user can supersede. */
    readonly supersedes?: ReadonlyArray<string>;
    readonly recoverOrphan?: boolean;
  },
): WorkResult {
  const deferred = input.actor.kind === "owner" && input.dependency !== undefined;
  const id = deferred
    ? deferredItemId(input.ownerThreadId, input.sourceId)
    : workItemId(input.ownerThreadId, input.sourceId);
  if (state.items.some((item) => item.id === id)) return unchanged(state);
  if (input.actor.kind !== "user" && input.actor.kind !== "peer" && !deferred) {
    return { ok: false, reason: "unauthorized" };
  }
  if (deferred && input.dependency) {
    const active = currentItem(state);
    const existing = state.items.find(
      (entry) =>
        entry.status === "blocked" &&
        entry.dependency &&
        dependencyKey(entry.dependency) === dependencyKey(input.dependency!),
    );
    const target = existing ?? active;
    if (target) {
      const result = blockTask(
        existing ? state : replace(state, { ...target, nextStep: input.nextStep }),
        {
          itemId: target.id,
          actor: input.actor,
          dependency: input.dependency,
        },
      );
      return result.ok ? { ...result, blockedItemId: target.id } : result;
    }
  }
  const supersedes = input.supersedes ?? [];
  if (supersedes.length > 0 && input.actor.kind !== "user") {
    return { ok: false, reason: "unauthorized" };
  }
  const current = currentItem(state);
  const orphan =
    input.recoverOrphan === true &&
    input.actor.kind === "user" &&
    current?.status === "active" &&
    current.pendingRunId === null &&
    state.dispatches.some(
      (dispatch) => dispatch.itemId === current.id && dispatch.status === "sent",
    ) &&
    !state.dispatches.some(
      (dispatch) =>
        dispatch.itemId === current.id &&
        (dispatch.status === "pending" || dispatch.status === "claimed"),
    )
      ? current
      : undefined;
  const startNewWork =
    input.recoverOrphan === true &&
    input.actor.kind === "user" &&
    (orphan !== undefined ||
      (current === undefined && state.items.some((entry) => entry.status === "stalled")));

  const seq = state.items.reduce((max, item) => Math.max(max, item.seq), 0) + 1;
  const item: WorkItem = {
    id,
    ownerThreadId: input.ownerThreadId,
    sourceId: deferred ? deferredSourceId(input.sourceId) : input.sourceId,
    seq,
    title: input.title,
    nextStep: input.nextStep,
    status: deferred ? "blocked" : "ready",
    heldStatus: null,
    dependency: deferred ? input.dependency! : null,
    evidence: null,
    completedRunId: null,
    completionProof: null,
    pendingRunId: null,
    revision: 0,
    source: input.source ?? null,
  };
  const replaced = new Set(supersedes);
  const items = state.items
    .map((existing) =>
      replaced.has(existing.id) && (isOpen(existing) || existing.status === "stalled")
        ? retire(existing, "superseded")
        : existing.id === orphan?.id
          ? { ...existing, status: "stalled" as const }
          : existing,
    )
    .concat(item);
  const next: OwnerWorkState = { items, dispatches: cancelDispatches(state.dispatches, replaced) };
  if (!deferred && (startNewWork || currentItem(next) === undefined)) {
    const started = start(next, item, input.source ? "source" : "prompt", true);
    return changed(started.state, started.next);
  }
  return changed(next);
}

/** A send that failed after admission was never delivered; drop its item. */
export function withdrawRequest(state: OwnerWorkState, itemId: string): WorkResult {
  const item = findItem(state, itemId);
  if (!item || !isOpen(item) || item.revision > 1) return unchanged(state);
  return changed({
    items: replace(state, retire(item, "cancelled")).items,
    dispatches: state.dispatches.map((dispatch) =>
      dispatch.itemId === item.id &&
      (dispatch.status === "pending" || dispatch.status === "claimed")
        ? { ...dispatch, status: "withdrawn" as const }
        : dispatch,
    ),
  });
}

/** An item dropped by `withdrawRequest` because its admitting send failed. */
export const isWithdrawn = (state: OwnerWorkState, item: WorkItem): boolean =>
  item.status === "cancelled" &&
  state.dispatches.some(
    (dispatch) => dispatch.itemId === item.id && dispatch.status === "withdrawn",
  );

/** The message a dispatch delivers: the held source as first sent, or the server's prompt. */
const deliveredMessageId = (item: WorkItem, dispatch: WorkDispatch): string =>
  dispatch.kind === "source" && item.source !== null
    ? item.source.messageId
    : (dispatch.followUp?.messageId ?? `owner-work-message:${dispatch.id}`);

/** Messages acknowledged as delivered across the item's revisions, continuations included. */
export const deliveredMessages = (
  state: OwnerWorkState,
  item: WorkItem,
  scope: "current" | "all" = "current",
): ReadonlySet<string> => {
  return new Set(
    state.dispatches
      .filter(
        (dispatch) =>
          dispatch.status === "sent" &&
          dispatch.kind !== "review" &&
          dispatch.kind !== "escalate" &&
          dispatch.itemId === item.id &&
          dispatch.kind !== "task" &&
          (scope === "all" || dispatch.revision === item.revision),
      )
      .map((dispatch) => deliveredMessageId(item, dispatch)),
  );
};

const MAX_RESUMES = 2;

/** Only the last delivery in this revision owns the next decision, including a review retry. */
const latestDelivery = (state: OwnerWorkState, item: WorkItem) =>
  state.dispatches.findLast(
    (entry) => entry.itemId === item.id && entry.revision === item.revision,
  );

function reserveWake(state: OwnerWorkState, item: WorkItem, stalled: boolean, runId?: string) {
  const sender = item.source?.sender;
  const reviewer = sender && sender !== "user" ? sender.threadId : undefined;
  if (runId !== undefined && !stalled && reviewer === undefined) {
    const started = start(state, item, "prompt", false, { endedRunId: runId });
    return changed(started.state, started.next);
  }
  const next: WorkDispatch = {
    id: `${item.id}#${item.revision}@${runId === undefined ? "loop" : `end:${runId}`}`,
    ownerThreadId: item.ownerThreadId,
    itemId: item.id,
    revision: item.revision,
    kind: stalled ? "escalate" : "review",
    status: "pending",
    ...(runId !== undefined && { endedRunId: runId }),
    ...(reviewer !== undefined && { reviewer }),
  };
  const dispatches = stalled
    ? cancelDispatches(state.dispatches, new Set([item.id]))
    : state.dispatches;
  const reserved = {
    items: replace(state, stalled ? { ...item, status: "stalled" } : item).items,
    dispatches: [...dispatches, next],
  };
  if (stalled && currentItem(state)?.id === item.id) {
    const advanced = advanceQueue(reserved);
    return { ...changed(advanced.state, next), startedAfterEscalation: advanced.next };
  }
  return changed(reserved, next);
}

/** Only a non-duplicate report reaches here. The current delivery owns this progress. */
export function applyLoopTransition(state: OwnerWorkState, item: WorkItem, loop: DeliveryLoop) {
  const next: WorkItem = {
    ...item,
    loop: { ...loop, ownerProgress: { revision: item.revision, idleRuns: 0 } },
    nextStep: requiredStep(loop),
    pendingRunId: null,
    evidence: null,
  };
  return loop.stage === "escalated"
    ? reserveWake(state, next, true)
    : changed(replace(state, next));
}

export function recoverUndispatched(state: OwnerWorkState, itemId: string): WorkResult {
  const item = currentItem(state);
  if (
    !item ||
    item.id !== itemId ||
    item.dependency ||
    item.pendingRunId !== null ||
    latestDelivery(state, item)
  )
    return unchanged(state);
  const progress = item.loop?.ownerProgress;
  if (progress && progress.idleRuns >= MAX_RESUMES) return reserveWake(state, item, true);
  const started = start(state, item, "prompt");
  return changed(started.state, started.next);
}

export function runEnded(
  state: OwnerWorkState,
  input: {
    readonly dispatchId: string;
    readonly runId: string;
    readonly userMessageId: string;
    readonly interruptedByAgent?: boolean;
  },
): WorkResult {
  const delivery = state.dispatches.find((entry) => entry.id === input.dispatchId);
  const item = delivery && findItem(state, delivery.itemId);
  // A projected terminal run proves delivery even when it outran the sender's acknowledgement.
  if (
    delivery?.status === "claimed" &&
    item?.status === "active" &&
    item.dependency === null &&
    latestDelivery(state, item) === delivery &&
    deliveredMessageId(item, delivery) === input.userMessageId
  ) {
    const acknowledged = dispatchSent(state, delivery.id);
    if (acknowledged.ok && !acknowledged.duplicate) return runEnded(acknowledged.state, input);
  }
  if (
    !delivery ||
    !item ||
    item.status !== "active" ||
    item.dependency !== null ||
    delivery.status !== "sent" ||
    latestDelivery(state, item) !== delivery ||
    (item.pendingRunId !== null &&
      !(input.interruptedByAgent && item.pendingRunId === input.runId)) ||
    deliveredMessageId(item, delivery) !== input.userMessageId ||
    (!isDeferredWork(item) && currentItem(state)?.id !== item.id)
  )
    return unchanged(state);
  const history = state.dispatches.filter((entry) => entry.itemId === item.id);
  if (history.some((entry) => entry.endedRunId === input.runId)) return unchanged(state);
  if (input.interruptedByAgent) {
    if (isDeferredWork(item)) return unchanged(state);
    return advanceQueue({
      items: replace(state, { ...item, status: "paused", heldStatus: "active", pendingRunId: null })
        .items,
      dispatches: cancelDispatches(state.dispatches, new Set([item.id])),
    });
  }
  if (item.loop && delivery.kind !== "review") {
    const { stage, publishedSha, headSha, deliveryMode, ci, prUrl } = item.loop;
    if (
      !item.loopUnreadable &&
      stage === "done" &&
      publishedSha?.trim() &&
      headSha?.trim() &&
      (deliveryMode === "direct"
        ? publishedSha === headSha && (!ci || ci.status === "passed")
        : prUrl && ci?.status === "passed")
    ) {
      return finish(state, item, {
        runId: input.runId,
        proof: "receipt",
        evidence: [
          prUrl,
          deliveryMode === "direct" ? "Pushed" : "Merged",
          publishedSha,
          ci && "CI passed",
          ci?.url,
        ]
          .filter(Boolean)
          .join(" "),
      });
    }
    const progress = item.loop.ownerProgress ?? { revision: 0, idleRuns: 0 };
    const idleRuns = progress.revision === item.revision ? 0 : progress.idleRuns + 1;
    const loop = { ...item.loop, ownerProgress: { ...progress, idleRuns } };
    return reserveWake(state, { ...item, loop }, idleRuns >= MAX_RESUMES, input.runId);
  }
  // A user resume of a stalled item starts a fresh retry budget after its escalation.
  const attempts = history
    .slice(history.findLastIndex((entry) => entry.kind === "escalate") + 1)
    .filter((entry) =>
      delivery.kind === "review"
        ? entry.revision === item.revision && entry.kind === "review"
        : (entry.followUp !== undefined && entry.status === "sent") ||
          (entry.kind === "prompt" && entry.endedRunId !== undefined),
    ).length;
  return reserveWake(state, item, attempts >= MAX_RESUMES, input.runId);
}

/** A normal, authorized peer send can answer only its own outstanding review. */
export function continueReviewedWork(
  state: OwnerWorkState,
  wakeRunId: string,
  source: WorkSource,
): WorkResult {
  const sender = source.sender;
  const item = currentItem(state);
  if (
    !item ||
    item.status !== "active" ||
    item.dependency ||
    item.pendingRunId !== null ||
    sender === "user"
  )
    return unchanged(state);
  const review = latestDelivery(state, item);
  if (
    review?.kind !== "review" ||
    review.status !== "sent" ||
    review.reviewer !== sender.threadId ||
    wakeRunId !== review.endedRunId
  ) {
    return unchanged(state);
  }
  const started = start(state, item, "prompt", false, { followUp: source });
  return changed(started.state, started.next);
}

/** No caller authorization survives rejection. Restore only the review this claim answered. */
export function rejectFollowUp(state: OwnerWorkState, dispatchId: string): WorkResult {
  const dispatch = state.dispatches.find((entry) => entry.id === dispatchId);
  if (!dispatch?.followUp || (dispatch.status !== "claimed" && dispatch.status !== "pending")) {
    return unchanged(state);
  }
  const item = findItem(state, dispatch.itemId);
  const review = state.dispatches.findLast(
    (entry) =>
      entry.itemId === dispatch.itemId &&
      entry.revision < dispatch.revision &&
      entry.kind === "review" &&
      entry.status === "sent",
  );
  const restore = item?.status === "active" && latestDelivery(state, item) === dispatch && review;
  return changed({
    items:
      item && restore ? replace(state, { ...item, revision: restore.revision }).items : state.items,
    dispatches: state.dispatches.map((entry) =>
      entry === dispatch ? { ...entry, status: "withdrawn" } : entry,
    ),
  });
}

const finish = (
  state: OwnerWorkState,
  item: WorkItem,
  completion: {
    readonly evidence: string;
    readonly runId: string;
    readonly proof: CompletionProof;
  },
): WorkResult => {
  const completed = {
    items: replace(state, {
      ...item,
      status: "completed",
      dependency: null,
      evidence: completion.evidence,
      completedRunId: completion.runId,
      completionProof: completion.proof,
      pendingRunId: null,
    }).items,
    dispatches: cancelDispatches(state.dispatches, new Set([item.id])),
  };
  if (item.status === "stalled" || isDeferredWork(item) || hasParkedQueue(completed))
    return changed(completed);
  return advanceQueue(completed);
};

const hasParkedQueue = (state: OwnerWorkState) =>
  state.items.some(
    (item) =>
      item.status === "stalled" &&
      !item.dependency &&
      latestDelivery(state, item)?.kind !== "escalate",
  );

function advanceQueue(completed: OwnerWorkState) {
  const ready = completed.items.filter((entry) => entry.status === "ready").toSorted(bySeq)[0];
  if (!ready || currentItem(completed)) return changed(completed);
  if (
    completed.dispatches.some(
      (d) => d.itemId === ready.id && d.revision === ready.revision && d.kind === "task",
    )
  )
    return changed(replace(completed, { ...ready, status: "active" }));
  // The next item's held message is delivered now, once, from its preserved envelope; it was
  // never sent while the previous item was open.
  const started = start(completed, ready, "prompt");
  return changed(started.state, started.next);
}

const canComplete = (state: OwnerWorkState, item: WorkItem) =>
  ((item.status === "blocked" || item.status === "stalled") &&
    item.dependency?.kind !== "approval") ||
  (item.status === "active" && (isDeferredWork(item) || currentItem(state)?.id === item.id));

/** Shortest claim matched against a receipt or answer; shorter text matches too easily. */
export const MIN_EVIDENCE_LENGTH = 8;

/**
 * The only transition to a different item: success, then the oldest ready item starts.
 * `run` is the caller's live run resolved by the server; it must be at or after this delivered
 * revision. `receipt` says whether the server found the evidence in that run's trusted receipts.
 * Without one, a `readOnly` claim waits for the run to complete (`responseSettled`).
 */
export function taskCompleted(
  state: OwnerWorkState,
  input: {
    readonly itemId: string;
    readonly actor: WorkActor;
    readonly evidence: string;
    readonly run: CompletionRun | null;
    readonly receipt: boolean;
    readonly readOnly?: boolean;
  },
): WorkResult {
  if (input.actor.kind !== "owner") return { ok: false, reason: "unauthorized" };
  const item = findItem(state, input.itemId);
  if (!item) return { ok: false, reason: "unknown_item" };
  if (item.status === "completed") return unchanged(state);
  if (item.status === "paused") return { ok: false, reason: "held" };
  if (item.status === "cancelled" || item.status === "superseded")
    return { ok: false, reason: "closed" };
  if (
    (item.status === "blocked" || item.status === "stalled") &&
    item.dependency?.kind === "approval"
  )
    return { ok: false, reason: "pending_approval" };
  if (!canComplete(state, item)) return { ok: false, reason: "not_active" };
  const blocker = loopCompletionBlocker(item);
  if (blocker) return { ok: false, reason: "loop_open", requiredStep: blocker };
  // The server verifies run ordering. Recheck the delivery inside the transaction.
  const delivered = deliveredMessages(state, item, "all");
  const notice = input.run?.delegateTaskId;
  const verifiedNotice = notice !== undefined && taskNotices(state, item).includes(notice);
  if (!verifiedNotice && delivered.size === 0) return { ok: false, reason: "not_delivered" };
  if (input.run === null || (!verifiedNotice && !delivered.has(input.run.userMessageId))) {
    return { ok: false, reason: "wrong_run" };
  }
  const evidence = input.evidence.trim();
  if (evidence.length === 0) return { ok: false, reason: "missing_evidence" };
  if (input.receipt) {
    return finish(state, item, { evidence, runId: input.run.runId, proof: "receipt" });
  }
  if (input.readOnly !== true || evidence.length < MIN_EVIDENCE_LENGTH) {
    return { ok: false, reason: "unverified_evidence" };
  }
  if (item.pendingRunId === input.run.runId && item.evidence === evidence) return unchanged(state);
  // Waiting, not done: the item keeps its status until the run's answer settles.
  return changed(replace(state, { ...item, evidence, pendingRunId: input.run.runId }));
}

/**
 * The run that claimed a read-only completion ended. A settled final answer means it completed
 * normally, so the accepted claim closes the item; an interrupted or failed run (no answer) drops
 * the claim and the item keeps its status.
 */
export function responseSettled(
  state: OwnerWorkState,
  input: { readonly actor: WorkActor; readonly runId: string; readonly finalAnswer: string | null },
): WorkResult {
  if (input.actor.kind !== "system") return { ok: false, reason: "unauthorized" };
  let settled = state;
  let next: WorkDispatch | null = null;
  for (const item of state.items) {
    if (item.pendingRunId !== input.runId || !canComplete(state, item)) continue;
    const claim = item.evidence ?? "";
    if (
      !loopCompletionBlocker(item) &&
      claim.length >= MIN_EVIDENCE_LENGTH &&
      input.finalAnswer !== null
    ) {
      const done = finish(settled, item, {
        evidence: claim,
        runId: input.runId,
        proof: "response",
      });
      if (!done.ok) return done;
      settled = done.state;
      next = done.next ?? next;
    } else {
      settled = replace(settled, { ...item, evidence: null, pendingRunId: null });
    }
  }
  return settled === state ? unchanged(state) : changed(settled, next);
}

/**
 * The accepted completion of one item, bound to the revision and dispatch that delivered it.
 * A narrow read for downstream consumers (for example completion reporting); null unless the
 * item completed through `taskCompleted`.
 */
export function acceptedCompletion(
  state: OwnerWorkState,
  itemId: string,
): {
  readonly itemId: string;
  readonly revision: number;
  readonly dispatchId: string;
  readonly evidence: string;
  readonly runId: string;
  readonly proof: CompletionProof;
} | null {
  const item = findItem(state, itemId);
  if (
    !item ||
    item.status !== "completed" ||
    item.evidence === null ||
    item.completedRunId === null ||
    item.completionProof === null
  )
    return null;
  const dispatchId = `${item.id}#${item.revision}`;
  const delivered = state.dispatches.find((dispatch) => dispatch.id === dispatchId);
  if (delivered?.status !== "sent") return null;
  return {
    itemId: item.id,
    revision: item.revision,
    dispatchId,
    evidence: item.evidence,
    runId: item.completedRunId,
    proof: item.completionProof,
  };
}

/** The owner parks its current item on an exact external event. Nothing else starts. */
export function blockTask(
  state: OwnerWorkState,
  input: {
    readonly itemId: string;
    readonly actor: WorkActor;
    readonly dependency: WorkDependency;
  },
): WorkResult {
  if (input.actor.kind !== "owner") return { ok: false, reason: "unauthorized" };
  const item = findItem(state, input.itemId);
  if (!item) return { ok: false, reason: "unknown_item" };
  if (
    item.status === "blocked" &&
    item.dependency &&
    dependencyKey(item.dependency) === dependencyKey(input.dependency)
  ) {
    return unchanged(state);
  }
  if (item.status === "paused") return { ok: false, reason: "held" };
  if (item.status !== "active") return { ok: false, reason: "not_active" };
  const blocked = {
    items: replace(state, {
      ...item,
      status: "blocked",
      dependency: input.dependency,
      pendingRunId: null,
    }).items,
    dispatches: cancelDispatches(state.dispatches, new Set([item.id])),
  };
  return (input.dependency.kind === "user" || input.dependency.kind === "time") &&
    currentItem(state)?.id === item.id
    ? advanceQueue(blocked)
    : changed(blocked);
}

export function expireBlocked(state: OwnerWorkState, now: number): WorkResult {
  const items = state.items.map((item) =>
    item.status === "blocked" &&
    item.dependency?.kind !== "user" &&
    item.dependency?.kind !== "time" &&
    item.blockedSince &&
    now - Date.parse(item.blockedSince) > 72 * 3600_000
      ? { ...item, status: "stalled" as const }
      : item,
  );
  if (!items.some((item, index) => item !== state.items[index])) return unchanged(state);
  const next = { ...state, items };
  const ready = items.filter((item) => item.status === "ready").toSorted(bySeq)[0];
  if (!ready || currentItem(next) || hasParkedQueue(next)) return changed(next);
  const started = start(next, ready, "prompt");
  return changed(started.state, started.next);
}

/**
 * A server-observed event resumes the current item when it waits on exactly this dependency.
 * It is not completed and does not count as progress. A paused item stays paused and resumes
 * as active when the user releases it.
 */
export function dependencyResolved(
  state: OwnerWorkState,
  input: {
    readonly actor: WorkActor;
    readonly dependency: WorkDependency;
    readonly itemId?: string;
  },
): WorkResult {
  if (input.actor.kind !== "system") return { ok: false, reason: "unauthorized" };
  const key = dependencyKey(input.dependency);
  const waits = (item: WorkItem) =>
    item.dependency !== null && dependencyKey(item.dependency) === key;
  const item = state.items.find(
    (entry) =>
      (input.itemId === undefined || entry.id === input.itemId) &&
      waits(entry) &&
      (entry.status === "blocked" || (entry.status === "paused" && entry.heldStatus === "blocked")),
  );
  if (!item) return unchanged(state);
  if (item.status === "paused") {
    return changed(replace(state, { ...item, heldStatus: "active", dependency: null }));
  }
  const busy = currentItem(state) !== undefined;
  if (input.dependency.kind === "task") {
    // The server's delegate notice owns this wake. Keep its task identity across restarts.
    const revision = item.revision + 1;
    const notice: WorkDispatch = {
      id: `${item.id}#${revision}@task:${input.dependency.taskId}`,
      itemId: item.id,
      ownerThreadId: item.ownerThreadId,
      revision,
      kind: "task",
      status: "sent",
    };
    return changed({
      ...replace(state, {
        ...item,
        revision,
        status: busy ? "ready" : "active",
        dependency: null,
        pendingRunId: null,
      }),
      dispatches: [...state.dispatches, notice],
    });
  }
  if (busy)
    return changed(
      replace(state, { ...item, status: "ready", dependency: null, pendingRunId: null }),
    );
  const started = start(state, item, "prompt");
  return changed(started.state, started.next);
}

export const taskNotices = (state: OwnerWorkState, item: WorkItem) =>
  state.dispatches
    .filter((d) => d.itemId === item.id && d.kind === "task")
    .map((d) => d.id.slice(`${item.id}#${d.revision}@task:`.length));

/** Pause, cancel or resume. Only the user can hold work; the model cannot. */
export function holdTask(
  state: OwnerWorkState,
  input: {
    readonly itemId: string;
    readonly actor: WorkActor;
    readonly action: "pause" | "cancel" | "resume";
    readonly now?: string;
  },
): WorkResult {
  if (input.actor.kind !== "user") return { ok: false, reason: "unauthorized" };
  const item = findItem(state, input.itemId);
  if (!item) return { ok: false, reason: "unknown_item" };
  const ids = new Set([item.id]);
  switch (input.action) {
    case "cancel": {
      if (item.status === "cancelled") return unchanged(state);
      if (!isOpen(item) && item.status !== "stalled") return { ok: false, reason: "not_active" };
      // Cancelling the current item parks the list; it never advances it.
      return changed({
        items: replace(state, retire(item, "cancelled", input.now)).items,
        dispatches: cancelDispatches(state.dispatches, ids),
      });
    }
    case "pause": {
      if (item.status === "paused") return unchanged(state);
      if (!isOpen(item)) return { ok: false, reason: "not_active" };
      return changed({
        items: replace(state, { ...item, status: "paused", heldStatus: item.status }).items,
        dispatches: cancelDispatches(state.dispatches, ids),
      });
    }
    case "resume": {
      if (
        currentItem(state) &&
        (item.status === "blocked" || (item.status === "paused" && item.heldStatus === "active"))
      )
        return changed(
          replace(state, { ...item, status: "ready", heldStatus: null, dependency: null }),
        );
      if (item.status === "blocked") {
        const started = start(state, item, "prompt");
        return changed(started.state, started.next);
      }
      if (item.status === "stalled" && currentItem(state) === undefined) {
        const resumed = controlLoop(item, "resume", input.now);
        if (resumed.loop?.stage === "escalated") return { ok: false, reason: "held" };
        const loop = resumed.loop;
        const started = start(
          { ...state, dispatches: cancelDispatches(state.dispatches, ids) },
          loop
            ? {
                ...resumed,
                loop: { ...loop, ownerProgress: { revision: item.revision, idleRuns: 0 } },
              }
            : resumed,
          "prompt",
        );
        return changed(started.state, started.next);
      }
      if (item.status === "paused") {
        const restored = item.heldStatus ?? "ready";
        if (restored === "active") {
          const started = start(state, item, "prompt");
          return changed(started.state, started.next);
        }
        const released = { ...item, status: restored, heldStatus: null };
        const next = replace(state, released);
        if (restored === "ready" && currentItem(next) === undefined) {
          const started = start(next, released, "prompt");
          return changed(started.state, started.next);
        }
        return changed(next);
      }
      // With no current item (its predecessor was cancelled), the user restarts the list here.
      if (item.status === "ready" && currentItem(state) === undefined) {
        const started = start(state, item, "prompt");
        return changed(started.state, started.next);
      }
      return unchanged(state);
    }
  }
}

function otherChat(item: WorkItem) {
  const sender = item.source?.sender;
  return sender && sender !== "user" && sender.threadId !== item.ownerThreadId
    ? sender.threadId
    : undefined;
}

/** Expose only operator-facing summaries, never the stored message envelope. */
export function ownerQueueEntries(state: OwnerWorkState): ReadonlyArray<OwnerQueueEntry> {
  const current = currentItem(state);
  return state.items.toSorted(bySeq).flatMap((item) => {
    if (item.status === "completed" || item.status === "cancelled" || item.status === "superseded")
      return [];
    const claimed = state.dispatches.some(
      (dispatch) => dispatch.itemId === item.id && dispatch.status === "claimed",
    );
    return [
      {
        id: item.id,
        seq: item.seq,
        revision: item.revision,
        title: item.title,
        status: item.status,
        waitsOn:
          item.status === "stalled" && latestDelivery(state, item)?.kind === "escalate"
            ? "Automatic retries exhausted. Check the last result before resuming."
            : item.dependency === null
              ? null
              : dependencyKey(item.dependency),
        canCancel: !claimed,
        fromOtherChat: otherChat(item) !== undefined,
        canResume:
          !claimed &&
          (item.status === "paused"
            ? item.heldStatus !== "active" || current?.id === item.id
            : item.status === "blocked" ||
              ((item.status === "ready" || item.status === "stalled") && current === undefined)),
      },
    ];
  });
}

export function controlOwnerQueue(
  state: OwnerWorkState,
  action: OwnerQueueAction,
  now?: string,
): WorkResult {
  const entries = ownerQueueEntries(state);
  const actor = { kind: "user" } as const;
  if (action.type === "clear") {
    const ready = entries.filter((entry) => entry.status === "ready" && entry.canCancel);
    const ids = new Set(action.ids);
    if (
      ids.size !== ready.length ||
      action.ids.length !== ids.size ||
      ready.some((entry) => !ids.has(entry.id))
    ) {
      return { ok: false, reason: "queue_changed" };
    }
    if (ids.size === 0) return unchanged(state);
    return {
      ...changed({
        items: state.items.map((item) =>
          ids.has(item.id) ? retire(item, "cancelled", now) : item,
        ),
        dispatches: cancelDispatches(state.dispatches, ids),
      }),
      cleared: state.items.filter((item) => ids.has(item.id) && otherChat(item) !== undefined),
    };
  }
  const entry = entries.find((item) => item.id === action.id);
  if (
    entry?.status !== action.status ||
    entry.revision !== action.revision ||
    entry.waitsOn !== action.waitsOn ||
    !(action.type === "cancel" ? entry.canCancel : entry.canResume)
  ) {
    return { ok: false, reason: "queue_changed" };
  }
  return holdTask(state, { itemId: entry.id, actor, action: action.type, ...(now && { now }) });
}

/** The dispatcher acknowledges a reservation once its turn input is durably queued. */
export function dispatchSent(state: OwnerWorkState, dispatchId: string): WorkResult {
  const dispatch = state.dispatches.find((entry) => entry.id === dispatchId);
  if (!dispatch || (dispatch.status !== "pending" && dispatch.status !== "claimed")) {
    return unchanged(state);
  }
  return changed({
    ...state,
    dispatches: state.dispatches.map((entry) =>
      entry.id === dispatchId ? { ...entry, status: "sent" as const } : entry,
    ),
  });
}

/**
 * The dispatcher's commit point, applied right before it sends. Only a still-pending reservation
 * can be claimed; one a hold already cancelled or withdrew is refused, so it never starts. A
 * claim already held (a retry or recovery of the same reservation) is claimed again.
 */
export function claimDispatch(state: OwnerWorkState, dispatchId: string): WorkResult {
  const dispatch = state.dispatches.find((entry) => entry.id === dispatchId);
  // Recovery must drop obsolete prompts, including turn-end reminders from older servers.
  const item = dispatch && findItem(state, dispatch.itemId);
  if (
    dispatch &&
    (dispatch.status === "pending" || dispatch.status === "claimed") &&
    dispatch.kind !== "source" &&
    (item?.status !== (dispatch.kind === "escalate" ? "stalled" : "active") ||
      item.revision !== dispatch.revision ||
      (dispatch.kind !== "escalate" && item.dependency !== null) ||
      (dispatch.kind !== "escalate" &&
        !isDeferredWork(item) &&
        currentItem(state)?.id !== item.id) ||
      (dispatch.kind === "prompt" &&
        dispatch.id.startsWith(`${dispatch.itemId}#${dispatch.revision}@`)))
  ) {
    return changed({
      ...state,
      dispatches: state.dispatches.map((entry) =>
        entry === dispatch ? { ...entry, status: "cancelled" } : entry,
      ),
    });
  }
  if (dispatch?.status === "claimed") return { ok: true, state, duplicate: true, next: dispatch };
  if (dispatch?.status !== "pending") return { ok: false, reason: "held" };
  const claimed = { ...dispatch, status: "claimed" as const };
  return changed(
    {
      ...state,
      dispatches: state.dispatches.map((entry) => (entry.id === dispatchId ? claimed : entry)),
    },
    claimed,
  );
}

/**
 * A claimed send that failed before applying: it returns to pending for its next wake while its
 * item still runs that revision, and is cancelled once a hold superseded it.
 */
export function releaseClaim(state: OwnerWorkState, dispatchId: string): WorkResult {
  const dispatch = state.dispatches.find((entry) => entry.id === dispatchId);
  if (dispatch?.status !== "claimed") return unchanged(state);
  const item = findItem(state, dispatch.itemId);
  const live =
    item?.status === (dispatch.kind === "escalate" ? "stalled" : "active") &&
    item.revision === dispatch.revision;
  const status = live ? ("pending" as const) : ("cancelled" as const);
  return changed({
    ...state,
    dispatches: state.dispatches.map((entry) =>
      entry.id === dispatchId ? { ...entry, status } : entry,
    ),
  });
}

/** Resolve a user's `#seq` or full item ID on this owner's list. */
export const resolveItemRef = (state: OwnerWorkState, ref: string): WorkItem | undefined => {
  const seq = /^#?(\d+)$/.exec(ref);
  return seq
    ? state.items.find((item) => item.seq === Number(seq[1]))
    : state.items.find((item) => item.id === ref);
};

/** Shown in place of a queued item's title: its body is not the current turn's to read. */
export const QUEUED_TITLE = "(queued; its message is delivered when it starts)";

/** Text projected into each turn so a fresh, resumed or compacted session recovers its work. */

export function ownerWorkCheckpoint(state: OwnerWorkState): string {
  const open = state.items.filter(isOpen).toSorted(bySeq);
  const stalled = state.items.filter((item) => item.status === "stalled");
  if (open.length === 0 && stalled.length === 0) return "";
  const current = currentItem(state);
  return [
    "Durable open work for this chat (owner work loop). Only `task_completed` with evidence finishes an item; `task_blocked` parks it on an exact dependency. Only the user can pause, cancel or resume.",
    ...(stalled.length > 0
      ? [
          "Stalled work may only be closed with proof of work already done. Do not continue or repeat it unless the user explicitly resumes it.",
        ]
      : []),
    ...open.map((item) =>
      [
        // A queued item's body stays opaque until it starts; only its place in line shows.
        `- #${item.seq} [${item.status}${item.id === current?.id ? ", current" : ""}] ${item.id}: ${item.revision > 0 || isDeferredWork(item) ? item.title : QUEUED_TITLE}`,
        ...(item.id === current?.id || isDeferredWork(item)
          ? [`  next: ${item.nextStep.slice(0, 500)}`]
          : []),
        ...(item.dependency ? [`  waits on: ${dependencyKey(item.dependency)}`] : []),
      ].join("\n"),
    ),
    // Completing deferred work leaves the regular queue parked.
    ...(current === undefined && open.some((item) => item.status === "ready")
      ? [
          "No item is current: the ready queue stays parked until the user sends `!work resume #<seq>`, even if deferred work completes.",
        ]
      : []),
  ].join("\n");
}
