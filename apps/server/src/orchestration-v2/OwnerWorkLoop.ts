import type { OwnerQueueAction } from "@t3tools/contracts";
import {
  CommandId,
  ScheduledTaskOnceSchedule,
  isDelegatedAppThread,
  RuntimeRequestId,
  type OrchestrationV2RuntimeRequest,
  MessageId,
  NodeId,
  OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  RUN_STOPPED_BY_USER_REASON,
  type RunId,
  ThreadId,
} from "@t3tools/contracts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as Scheduler from "../scheduling/Scheduler.ts";
import { writeHeldPendingAttachments } from "../attachmentStore.ts";
import * as ServerConfig from "../config.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import { forkParked } from "../serverActivation.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { sourceControlDefinitions } from "../sourceControl/sourceControlDefinitions.ts";
import { normalizeThreadPullRequestKey } from "../sourceControl/threadPullRequests.ts";
import { terminalPullRequestHead } from "./pullRequestWatch.ts";
import { attachmentIsPendingUpload } from "./AttachmentClaims.ts";
import {
  reduceDeliveryLoop,
  requiredStep,
  type DeliveryEvent,
  type DeliveryReport,
  type DeliveryResult,
} from "./DeliveryLoop.ts";
import {
  applyLoopTransition,
  blockTask,
  expireBlocked,
  continueReviewedWork,
  rejectFollowUp,
  dependencyResolved,
  runEnded,
  currentItem,
  MIN_EVIDENCE_LENGTH,
  responseSettled,
  claimDispatch,
  controlOwnerQueue,
  dispatchSent,
  releaseClaim,
  holdTask,
  isOpen,
  isDeferredWork,
  isWithdrawn,
  pendingInitialReservation,
  sourceDelivered,
  recordRequest,
  resolveItemRef,
  taskCompleted,
  deliveredMessages,
  taskNotices,
  withdrawRequest,
  workItemId,
  type OwnerWorkState,
  type CompletionRun,
  type WorkDependency,
  type WorkDispatch,
  type WorkResult,
  type WorkSource,
} from "./OwnerWork.ts";
import { latestRestartContinuation } from "./RestartBackgroundNote.ts";
import { runFinalAnswer, runReceiptMatches } from "./GoalLoop.ts";
import * as OwnerWorkStore from "./OwnerWorkStore.ts";
import { validSlackTarget, validSlackTs } from "./OwnerWorkNotice.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import { ReplyPreferenceSubmission } from "./LearnedReplyPreference.ts";
import type { ThreadManagementSendInput } from "./ThreadManagementService.ts";

const TITLE_LIMIT = 120;
const NEXT_STEP_LIMIT = 20_000;
/** Bounded redelivery for one wake; a reservation that still fails waits for the next wake. */
const DELIVERY_RETRY = { schedule: Schedule.exponential("500 millis"), times: 3 } as const;

/** Who admitted the work. Derived by the server from the authenticated ingress, never from text. */
export type WorkIngress = (
  | { readonly kind: "user" }
  | { readonly kind: "peer"; readonly senderThreadId: ThreadId }
) & {
  /** Only a verified server-side Slack ingress may set this, never the replay envelope. */
  readonly slack?: NonNullable<WorkSource["slack"]>;
};

/**
 * Replays a user's admitted `message.dispatch` through the same intake as the original send, so
 * pending attachments are claimed again. Without it, only commands with settled attachments
 * replay, straight to thread management.
 */
export class OwnerWorkUserReplay extends Context.Service<
  OwnerWorkUserReplay,
  {
    readonly dispatch: (
      command: OrchestrationV2Command,
    ) => Effect.Effect<unknown, OwnerWorkLoopError>;
  }
>()("t3/orchestration-v2/OwnerWorkLoop/OwnerWorkUserReplay") {}

/** Envelopes are stored as JSON text. */
export const EnvelopeJson = Schema.fromJsonString(Schema.Unknown);
const decodeEnvelope = Schema.decodeUnknownEffect(EnvelopeJson);

const decodeUserEnvelope = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Union([
      OrchestrationV2Command,
      Schema.Struct({ replyPreferenceCommand: OrchestrationV2Command }),
    ]),
  ),
);

export interface Admission {
  readonly ownerThreadId: ThreadId;
  readonly itemId: string;
  /** Set when this admission is the initial start; acknowledge it once the send is accepted. */
  readonly startDispatchId: string | null;
  /**
   * The item waits behind the current one: its message is persisted but must not reach the
   * provider until `task_completed` reserves it.
   */
  readonly queued: boolean;
  readonly closed?: true;
}

/**
 * Runtime side of the owner work loop (#49). Every actor is derived by the server from the
 * authenticated caller or the observed event, never from model-supplied text.
 */
export class OwnerWorkLoop extends Context.Service<
  OwnerWorkLoop,
  {
    /**
     * The shared admission seam for trusted ingress: persist the item before the message is sent,
     * so a crash after the send cannot lose it. Pair with `admitted` or `withdraw`.
     */
    readonly admit: (input: {
      readonly ownerThreadId: ThreadId;
      readonly ingress: WorkIngress;
      readonly commandId: string;
      readonly messageId: string;
      readonly message: string;
      /** The authenticated dispatch as sent, replayed unchanged if the send never applied. */
      readonly envelope: string;
      readonly recoverOrphan?: boolean;
    }) => Effect.Effect<Admission | null, OwnerWorkLoopError>;
    /** The admitting send was accepted; an initial start needs no other turn. */
    readonly admitted: (admission: Admission) => Effect.Effect<void>;
    readonly continueAssignment: (input: {
      readonly ownerThreadId: ThreadId;
      readonly wakeRunId: string;
      readonly source: WorkSource;
    }) => Effect.Effect<Admission, OwnerWorkLoopError>;
    /** The admitting send failed; the item was never delivered. */
    readonly withdraw: (admission: Admission) => Effect.Effect<void>;
    /** The admitting follow-up was interrupted; its command receipt decides whether it applied. */
    readonly interrupted: (admission: Admission) => Effect.Effect<void>;
    /** A trusted user's pause, cancel or resume. `ref` is `#seq` or an item ID. */
    readonly control: (input: {
      readonly ownerThreadId: ThreadId;
      readonly action: "pause" | "cancel" | "resume";
      readonly ref: string;
    }) => Effect.Effect<WorkResult, OwnerWorkLoopError>;
    readonly queueControl: (
      threadId: ThreadId,
      action: OwnerQueueAction,
    ) => Effect.Effect<WorkResult, OwnerWorkLoopError>;
    /** The user stopped the owner's run: park its active item until the user resumes it. */
    readonly stoppedByUser: (ownerThreadId: ThreadId) => Effect.Effect<void>;
    readonly parkInterrupted: (threadId: ThreadId) => Effect.Effect<boolean, OwnerWorkLoopError>;
    /**
     * The owning run reports success. It must be a live run in the owning thread at or after the item's
     * delivered revision, and the evidence must appear in that run's trusted receipts; a
     * `readOnly` claim instead closes the item once that run completes with a settled answer.
     */
    readonly complete: (input: {
      readonly callerThreadId: ThreadId;
      readonly itemId: string;
      readonly evidence: string;
      readonly readOnly?: boolean;
    }) => Effect.Effect<WorkResult, OwnerWorkLoopError>;
    /** The owning run parks its current item on an exact dependency. */
    readonly block: (input: {
      readonly callerThreadId: ThreadId;
      readonly itemId?: string;
      readonly task?: { readonly key: string; readonly title: string; readonly nextStep: string };
      readonly dependency: BlockDependency;
    }) => Effect.Effect<WorkResult, OwnerWorkLoopError>;
    readonly hasAssigner: (
      owner: ThreadId,
      sender: ThreadId,
    ) => Effect.Effect<boolean, OwnerWorkLoopError>;
    readonly list: (callerThreadId: ThreadId) => Effect.Effect<OwnerWorkState, OwnerWorkLoopError>;
    readonly finishNotice: (
      caller: ThreadId,
      noticeId: number,
      outcome: OwnerWorkStore.NoticeOutcome,
    ) => Effect.Effect<boolean, OwnerWorkLoopError>;
    readonly registerDelegate: (
      owner: ThreadId,
      id: string | null,
      title: string,
      deps?: readonly string[],
      childThreadId?: ThreadId | null,
    ) => Effect.Effect<void, OwnerWorkLoopError>;
    readonly startLoop: (input: {
      readonly callerThreadId: ThreadId;
      readonly itemId: string;
      readonly maxRounds?: number;
      readonly dependsOn?: readonly string[];
    }) => Effect.Effect<DeliveryResult, OwnerWorkLoopError>;
    readonly reportLoop: (input: {
      readonly callerThreadId: ThreadId;
      readonly itemId: string;
      readonly event: DeliveryReport;
    }) => Effect.Effect<DeliveryResult, OwnerWorkLoopError>;
    /**
     * The pull request watch observed this exact head reach a terminal state (checks settled,
     * merged or closed). Only the reactor's own reads call it; model text never does.
     */
    readonly pullRequestSettled: (input: {
      readonly url: string;
      readonly headSha: string;
      readonly merged?: boolean;
      readonly closed?: boolean;
    }) => Effect.Effect<void>;
  }
>()("t3/orchestration-v2/OwnerWorkLoop") {}

/**
 * What an owner may wait on. A pull request wait names only its URL: the server binds it to the
 * caller's own active watch of that pull request and the exact head that watch last observed.
 */
export type BlockDependency =
  | Exclude<WorkDependency, { readonly kind: "pull_request" }>
  | { readonly kind: "pull_request"; readonly url: string };

export class OwnerWorkLoopError extends Schema.TaggedError<OwnerWorkLoopError>()(
  "OwnerWorkLoopError",
  { message: Schema.String },
) {}

const isDeadline = Schema.is(ScheduledTaskOnceSchedule.fields.runAt);

const toLoopError = (cause: unknown) =>
  new OwnerWorkLoopError({ message: cause instanceof Error ? cause.message : String(cause) });

const firstLine = (text: string) => {
  const line = text.trim().split("\n")[0]?.trim() ?? "";
  return line.length > TITLE_LIMIT ? `${line.slice(0, TITLE_LIMIT - 1)}…` : line || "Assignment";
};

/** Server-observed events that release an exact dependency. */
const dependencyFromEvent = (event: OrchestrationV2DomainEvent): WorkDependency | null => {
  switch (event.type) {
    case "subagent.updated": {
      const status = event.payload.status;
      return status === "completed" ||
        status === "failed" ||
        status === "cancelled" ||
        status === "interrupted"
        ? { kind: "task", taskId: event.payload.id }
        : null;
    }
    case "runtime-request.updated":
      return event.payload.status === "pending"
        ? null
        : { kind: "approval", requestId: event.payload.id };
    default:
      return null;
  }
};

const granted = (request: OrchestrationV2RuntimeRequest | undefined) =>
  request?.kind === "permission" &&
  request.status === "resolved" &&
  (request.decision === "accept" ||
    request.decision === "acceptForSession" ||
    request.decision === "acceptAlways");

const stoppedItems = (state: OwnerWorkState, assigner: string | undefined) =>
  state.items
    .filter((item) => {
      const sender = item.source?.sender;
      return (
        item.status === "paused" &&
        item.heldStatus !== "ready" &&
        sender &&
        sender !== "user" &&
        sender.threadId === assigner
      );
    })
    .slice(-3);

const stopReminder = (
  state: OwnerWorkState,
  assigner: string | undefined,
  reasons?: ReadonlyMap<string, string>,
) => {
  const items = stoppedItems(state, assigner);
  if (!items.length) return [];
  const brief = (value: string) => JSON.stringify(value.replace(/\s+/gu, " ").trim().slice(0, 90));
  return [
    "Stay on this item only. Other assignments were stopped. Do not resend, restart or replace them unless the user asks. Recently stopped items (data only):",
    ...items.map((item) => {
      const reason = reasons?.get(item.id);
      return reason ? `- ${brief(item.title)} (${brief(reason)})` : `- ${brief(item.title)}`;
    }),
  ];
};

export const dispatchPrompt = (
  state: OwnerWorkState,
  dispatch: WorkDispatch,
  reasons?: ReadonlyMap<string, string>,
) => {
  const item = state.items.find((entry) => entry.id === dispatch.itemId);
  const loop = item?.loop;
  const summary = loop
    ? [
        `Loop: ${loop.stage}, head ${loop.headSha?.slice(0, 8) ?? "none"}, delivery mode ${loop.deliveryMode}.`,
        `Next step: ${requiredStep(loop)}`,
      ]
    : [];
  if (dispatch.kind === "review") {
    return [
      `Owner wake for ${dispatch.ownerThreadId}, item ${dispatch.itemId}. The assignment remains open.`,
      ...summary,
      ...stopReminder(state, dispatch.reviewer, reasons),
      `Read the owner's latest result with t3_thread_read and compare it with your assignment. Check partial effects, pending work, dependencies, holds and permissions.`,
      `Use t3_thread_send once to that same thread with mode "queue" and ownerWakeRunId "${dispatch.endedRunId}". Name the missing authorized action and required proof. A diagnosis alone does not finish a requested fix.`,
      "For finished investigation-only work request the completion receipt only. For a real blocker request task_blocked with the exact dependency. Never expand scope, interrupt live work or start another owner.",
    ].join("\n");
  }
  return [
    `Resume owner work item #${item?.seq ?? "?"}: ${item?.title ?? dispatch.itemId}`,
    `Item: ${dispatch.itemId}`,
    ...(loop && item?.nextStep.startsWith("PR closed unmerged") ? [item.nextStep] : []),
    ...(loop ? summary : item ? [`Next step: ${item.nextStep}`] : []),
    ...(dispatch.endedRunId
      ? [
          "Check prior results and partial effects first. Finish only the missing authorized action. If investigation alone was requested, report its evidence without making changes. Preserve holds and approvals.",
        ]
      : []),
    "",
    "Act on it now rather than only describing a plan. Call `task_completed` with this item and verifiable evidence when it is done, or `task_blocked` with its exact dependency.",
  ].join("\n");
};

/**
 * Pending upload IDs a held source still needs. An open item's stay until its source is delivered.
 * A claimed source send outlives a later cancel, since recovery still sends it, so its uploads stay
 * until that claim settles as sent or released.
 */
export const heldPendingAttachmentIds = (state: OwnerWorkState): ReadonlyArray<string> =>
  state.items.flatMap((item) => {
    if (item.source === null) return [];
    const sources = state.dispatches.filter(
      (dispatch) => dispatch.itemId === item.id && dispatch.kind === "source",
    );
    const claimed = sources.some((dispatch) => dispatch.status === "claimed");
    const delivered = sources.some((dispatch) => dispatch.status === "sent");
    return claimed || (isOpen(item) && !delivered) ? pendingUploadIds(item.source.envelope) : [];
  });

/** Pending upload IDs an admitted envelope names. */
const pendingUploadIds = (envelope: string): ReadonlyArray<string> => {
  try {
    const parsed = JSON.parse(envelope) as {
      readonly attachments?: unknown;
      readonly replyPreferenceCommand?: { readonly attachments?: unknown };
    } | null;
    const attachments = parsed?.replyPreferenceCommand?.attachments ?? parsed?.attachments;
    return Array.isArray(attachments)
      ? attachments.flatMap((attachment: unknown) => {
          const id = (attachment as { readonly id?: unknown } | null)?.id;
          return typeof id === "string" && attachmentIsPendingUpload({ id } as never) ? [id] : [];
        })
      : [];
  } catch {
    return [];
  }
};

const make = Effect.gen(function* () {
  const store = yield* OwnerWorkStore.OwnerWorkStore;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const settings = yield* ServerSettingsService;
  const config = yield* Effect.serviceOption(ServerConfig.ServerConfig);

  const writeRetention = (key: string, attachmentIds: ReadonlyArray<string>) =>
    Option.isNone(config)
      ? Effect.void
      : Effect.try({
          try: () =>
            writeHeldPendingAttachments({
              attachmentsDir: config.value.attachmentsDir,
              key,
              attachmentIds,
            }),
          catch: (cause) =>
            new OwnerWorkLoopError({ message: `Owner work attachment retention failed: ${cause}` }),
        });

  /** Mirrors the owner's held uploads into the retention record the startup sweep honors. */
  const retainStrict = (ownerThreadId: string) =>
    Option.isNone(config)
      ? Effect.void
      : store.load(ownerThreadId).pipe(
          Effect.mapError(toLoopError),
          Effect.flatMap((state) =>
            writeRetention(`owner-work:${ownerThreadId}`, heldPendingAttachmentIds(state)),
          ),
        );
  const retain = (ownerThreadId: string) =>
    retainStrict(ownerThreadId).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Owner work attachment retention failed", { cause }),
      ),
    );

  const userReplay = yield* Effect.serviceOption(OwnerWorkUserReplay);
  const engine = yield* Effect.serviceOption(Orchestrator.OrchestratorV2);
  const projections = yield* Effect.serviceOption(ProjectionStore.ProjectionStoreV2);
  const stopReasons = Effect.fn("OwnerWorkLoop.stopReasons")(function* (
    state: OwnerWorkState,
    assigner: string | undefined,
  ) {
    const reasons = new Map<string, string>();
    if (!assigner || Option.isNone(projections)) return reasons;
    for (const item of stoppedItems(state, assigner)) {
      const message = [...deliveredMessages(state, item)].at(-1);
      if (!message) continue;
      const owner = ThreadId.make(item.ownerThreadId);
      const { runs } = yield* projections.value.getThreadRecords(owner, ["runs"], {
        runForMessageId: MessageId.make(message),
      });
      const run = runs[0];
      if (run?.status !== "interrupted") continue;
      const { turnItems } = yield* projections.value.getThreadRecords(owner, ["turnItems"], {
        turnItemRunIds: [run.id],
        turnItemTypes: ["run_interrupt_request"],
      });
      const request = turnItems.findLast(
        (entry) => entry.type === "run_interrupt_request" && entry.runId === run.id,
      );
      if (request?.type === "run_interrupt_request") reasons.set(item.id, request.message);
    }
    return reasons;
  });

  const pullRequests = yield* Effect.serviceOption(PullRequestService.PullRequestService);

  /**
   * The owner's own watch of this pull request, from the authoritative thread projection. An
   * ended watch still counts so a restart after the merge can prove the head it last observed.
   */
  const watchedPullRequest = Effect.fn("OwnerWorkLoop.watchedPullRequest")(function* (
    owner: ThreadId,
    url: string,
    options: { readonly activeOnly: boolean },
  ) {
    if (Option.isNone(projections)) return null;
    const thread = yield* projections.value.findThread(owner);
    if (thread === null) return null;
    const wanted = url.trim();
    for (const link of thread.pullRequests ?? []) {
      const watch = options.activeOnly ? link.watch : (link.watch ?? link.endedWatch);
      if (link.url !== wanted || watch === undefined || watch.headSha === null) continue;
      return { projectId: thread.projectId, link, headSha: watch.headSha };
    }
    return null;
  });

  const completionProof = Effect.fn("OwnerWorkLoop.completionProof")(function* (
    threadId: ThreadId,
    itemId: string,
    evidence: string,
  ) {
    if (Option.isNone(projections)) return { run: null, receipt: false };
    const live = (yield* projections.value.getRunningTurnContext(threadId)).run;
    if (live?.status !== "running" || live.threadId !== threadId)
      return { run: null, receipt: false };
    const state = yield* store.load(threadId);
    const item = state.items.find((entry) => entry.id === itemId);
    if (!item) return { run: null, receipt: false };
    const messages = deliveredMessages(state, item, "all");
    let userMessageId: string = live.userMessageId;
    // Queued runs may execute out of ordinal order. Require an actual earlier start.
    if (!messages.has(userMessageId) && live.startedAt !== null) {
      for (const message of messages) {
        const { runs } = yield* projections.value.getThreadRecords(threadId, ["runs"], {
          runForMessageId: MessageId.make(message),
        });
        const prior = runs[0];
        if (
          prior?.threadId === threadId &&
          (prior.userMessageId === message ||
            prior.batchedWakeMessageIds?.includes(MessageId.make(message))) &&
          prior.startedAt !== null &&
          (prior.id === live.id || DateTime.isLessThan(prior.startedAt, live.startedAt))
        ) {
          userMessageId = message;
          break;
        }
      }
    }
    let delegateTaskId: string | undefined;
    if (!messages.has(userMessageId)) {
      const tasks = new Set(taskNotices(state, item));
      if (tasks.size) {
        const records = yield* projections.value.getThreadRecords(threadId, ["messages"], {
          delegatedTaskMessagesOnly: true,
          messageRoles: ["user"],
        });
        for (const message of records.messages) {
          if (message.creationSource !== "server") continue;
          const task = message.delegatedCompletion?.taskIds.find((id) => tasks.has(id));
          if (!task) continue;
          if (message.id !== live.userMessageId) {
            if (live.startedAt === null) continue;
            const {
              runs: [prior],
            } = yield* projections.value.getThreadRecords(threadId, ["runs"], {
              runForMessageId: message.id,
            });
            if (
              prior?.threadId !== threadId ||
              prior.userMessageId !== message.id ||
              prior.startedAt === null ||
              !DateTime.isLessThan(prior.startedAt, live.startedAt)
            )
              continue;
          }
          delegateTaskId = task;
          break;
        }
      }
    }
    const run: CompletionRun = {
      runId: live.id,
      userMessageId,
      ...(delegateTaskId && { delegateTaskId }),
    };
    const snippet = evidence.trim();
    if (!delegateTaskId && !messages.has(userMessageId)) return { run, receipt: false };
    const records = yield* projections.value.getThreadRecords(
      threadId,
      ["messages", "turnItems", "subagents"],
      { turnItemRunIds: [live.id], messageRunIds: [live.id] },
    );
    return { run, receipt: runReceiptMatches(live, snippet, records, MIN_EVIDENCE_LENGTH) };
  });

  /** The settled final answer of a finished run, from projections only. */
  const finalAnswer = Effect.fn("OwnerWorkLoop.finalAnswer")(function* (
    threadId: ThreadId,
    runId: RunId,
  ) {
    if (Option.isNone(projections)) return null;
    const run = yield* projections.value.getRun(threadId, runId);
    if (run === undefined) return null;
    const records = yield* projections.value.getThreadRecords(
      threadId,
      ["messages", "turnItems", "nodes"],
      { turnItemRunIds: [runId], messageRunIds: [runId] },
    );
    return runFinalAnswer(run, records);
  });

  /**
   * The stored envelope must name the source's own command, message and owner, and keep its
   * sender's authority; anything else is refused and the reservation stays pending.
   */
  const replaySource = Effect.fn("OwnerWorkLoop.replaySource")(function* (
    source: WorkSource,
    ownerThreadId: ThreadId,
  ) {
    const mismatch = (detail: string) =>
      new OwnerWorkLoopError({ message: `Owner work envelope rejected: ${detail}` });
    if (source.sender === "user") {
      const envelope = yield* decodeUserEnvelope(source.envelope).pipe(
        Effect.mapError(toLoopError),
      );
      const command =
        "replyPreferenceCommand" in envelope ? envelope.replyPreferenceCommand : envelope;
      if (
        command.type !== "message.dispatch" ||
        command.commandId !== source.commandId ||
        command.messageId !== source.messageId ||
        command.threadId !== ownerThreadId ||
        command.createdBy !== "user"
      ) {
        return yield* mismatch("user dispatch does not match its source");
      }
      if (Option.isSome(userReplay)) {
        return yield* userReplay.value
          .dispatch(command)
          .pipe(
            Effect.provideService(
              ReplyPreferenceSubmission,
              "replyPreferenceCommand" in envelope ? command.commandId : null,
            ),
          );
      }
      if (command.attachments.some(attachmentIsPendingUpload)) {
        return yield* mismatch("pending attachments need the intake replay");
      }
      return yield* threads.dispatch(command).pipe(Effect.mapError(toLoopError));
    }
    const input = (yield* decodeEnvelope(source.envelope).pipe(
      Effect.mapError(toLoopError),
    )) as ThreadManagementSendInput;
    if (
      input.commandId !== source.commandId ||
      input.messageId !== source.messageId ||
      input.threadId !== ownerThreadId ||
      input.senderThreadId !== source.sender.threadId ||
      input.createdBy !== "agent"
    ) {
      return yield* mismatch("peer send does not match its source");
    }
    return yield* threads.sendToThread(input).pipe(Effect.mapError(toLoopError));
  });

  const send = Effect.fn("OwnerWorkLoop.send")(function* (
    dispatch: WorkDispatch,
    state: OwnerWorkState,
    shell: { readonly projectId: Parameters<typeof threads.sendToThread>[0]["projectId"] },
    ownerThreadId: ThreadId,
    recoveringClaim: boolean,
  ) {
    const item = state.items.find((entry) => entry.id === dispatch.itemId);
    if (dispatch.kind === "escalate") {
      // Keyed by target too: older servers recorded a rejection under the bare dispatch ID.
      yield* threads.dispatch({
        type: "thread.mark-unread",
        threadId: ownerThreadId,
        commandId: CommandId.make(`server:owner-work:${dispatch.id}@unread:${ownerThreadId}`),
      });
      return;
    }
    const source = item?.source;
    if (dispatch.kind === "source" && item && source) {
      // Replays the admitting send exactly: an applied command returns its receipt.
      if (yield* threads.hasReceipt(CommandId.make(source.commandId))) return;
      yield* replaySource(source, ownerThreadId);
      return;
    }
    const messageId = MessageId.make(`owner-work-message:${dispatch.id}`);
    if (recoveringClaim && dispatch.kind === "prompt" && Option.isSome(projections)) {
      const { runs } = yield* projections.value.getThreadRecords(ownerThreadId, ["runs"], {
        runForMessageId: messageId,
      });
      if (
        runs.some(
          (run) =>
            (run.userMessageId === messageId || run.batchedWakeMessageIds?.includes(messageId)) &&
            run.threadId === ownerThreadId,
        )
      )
        return;
    }
    yield* threads.sendToThread({
      projectId: shell.projectId,
      commandId: CommandId.make(`server:owner-work:${dispatch.id}`),
      threadId: ownerThreadId,
      messageId,
      text: dispatchPrompt(state, dispatch, yield* stopReasons(state, dispatch.reviewer)),
      attachments: [],
      mode: "queue",
      createdBy: "system",
      creationSource: "server",
    });
  });

  const isLive = <S extends { readonly archivedAt: unknown; readonly deletedAt: unknown }>(
    shell: S | null,
  ): shell is S => shell !== null && shell.archivedAt === null && shell.deletedAt === null;

  /**
   * Idempotent: the command and message IDs derive from the dispatch or its source, so a resend
   * after a crash between delivery and acknowledgement replays the same receipt instead of a new
   * turn. An archived, deleted or missing owner keeps the reservation pending for its next wake.
   */
  const deliver = Effect.fn("OwnerWorkLoop.deliver")(
    function* (dispatch: WorkDispatch) {
      // Follow-ups require a live MCP caller. Only that authorized ingress can send them.
      if (dispatch.followUp) return false;
      let target = ThreadId.make(dispatch.reviewer ?? dispatch.ownerThreadId);
      let shell = yield* threads.getThreadShell(target);
      if (dispatch.kind === "escalate" && dispatch.reviewer) {
        const lastRunCompletion = isLive(shell)
          ? (shell.latestRunCompletedAt ??
            (Option.isSome(projections)
              ? yield* projections.value.getLastRunCompletion(target)
              : null))
          : null;
        if (lastRunCompletion === null) {
          // A first run's end recovers the pending escalation. A gone or never-run assigner
          // cannot be flagged, so route the escalation to its owner.
          if (isLive(shell) && shell.activeRunId !== null) return false;
          target = ThreadId.make(dispatch.ownerThreadId);
          shell = yield* threads.getThreadShell(target);
        }
      }
      if (!isLive(shell)) return false;
      if (target !== dispatch.ownerThreadId) {
        const owner = yield* threads.getThreadShell(ThreadId.make(dispatch.ownerThreadId));
        if (!isLive(owner)) return false;
      }
      // The claim commits in one transaction with the user's holds: a hold that committed first
      // refuses it, so the send never starts; the snapshot it returns is the one sent.
      const claimed = yield* store.apply(dispatch.ownerThreadId, (state) =>
        claimDispatch(state, dispatch.id),
      );
      if (!claimed.ok || claimed.next === null) return false;
      // Only startup can retry a prompt claimed by a previous process.
      if (claimed.duplicate && dispatch.kind === "prompt" && dispatch.status !== "claimed")
        return false;
      yield* send(claimed.next, claimed.state, shell, target, claimed.duplicate).pipe(
        Effect.retry(DELIVERY_RETRY),
        Effect.tapError(() =>
          store
            .apply(dispatch.ownerThreadId, (latest) => releaseClaim(latest, dispatch.id))
            .pipe(Effect.andThen(retain(dispatch.ownerThreadId))),
        ),
      );
      yield* store.apply(dispatch.ownerThreadId, (latest) => dispatchSent(latest, dispatch.id));
      yield* retain(dispatch.ownerThreadId);
      return true;
    },
    (effect, dispatch) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Owner work dispatch failed; it stays pending", {
            dispatchId: dispatch.id,
            cause,
          }).pipe(Effect.as(false)),
        ),
      ),
  );

  /**
   * The admitting send's commit point, taken after every awaited step of admission (retention
   * included): a cancel or pause that committed in the meantime refuses it, and the send is held.
   */
  const claimStart = (ownerThreadId: string, dispatchId: string) =>
    store
      .apply(ownerThreadId, (state) => claimDispatch(state, dispatchId))
      .pipe(Effect.mapError(toLoopError));

  const heldAdmission = (
    ownerThreadId: ThreadId,
    itemId: string,
    state: OwnerWorkState,
  ): Admission => {
    const item = state.items.find((entry) => entry.id === itemId);
    return {
      ownerThreadId,
      itemId,
      startDispatchId: null,
      queued: true,
      ...(item !== undefined && !isOpen(item) ? { closed: true } : {}),
    };
  };

  const wakeCleared = Effect.fn("OwnerWorkLoop.wakeCleared")(
    function* (owner: string | undefined) {
      yield* Effect.forEach(
        yield* store.pendingClears(owner),
        ({ id, threadId, text }) =>
          Effect.gen(function* () {
            const shell = yield* threads.getThreadShell(threadId);
            if (isLive(shell)) {
              yield* threads.sendToThread({
                projectId: shell.projectId,
                threadId,
                text,
                commandId: CommandId.make(`server:queue-clear:${id}`),
                messageId: MessageId.make(`queue-clear:${id}`),
                mode: "queue",
                attachments: [],
                createdBy: "system",
                creationSource: "server",
              });
            }
            yield* store.markWoken(id, threadId);
          }).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("Queue clear delivery failed", { id, cause }),
            ),
          ),
        { discard: true },
      );
    },
    (effect, _owner) =>
      effect.pipe(
        Effect.catchCause((cause) => Effect.logWarning("Queue clear notice pending", { cause })),
      ),
  );

  const wakeSlack = Effect.fn("OwnerWorkLoop.wakeSlack")(
    function* (owner: string | undefined) {
      const pending = yield* store.pendingSlack(owner);
      if (!pending.length) return;
      const current = yield* settings.getSettings;
      for (const notice of pending) {
        const { projectId, id, transport, channel, threadTs, text } = notice;
        const main = current.projectMainThreadIds[projectId];
        if (
          !main ||
          !validSlackTarget(notice) ||
          notice.workspace !==
            resolveProjectSettings(current, projectId).settings.slackCompletionWorkspace ||
          resolveProjectSettings(current, projectId).settings.slackCompletionPings !== transport
        )
          continue;
        const shell = yield* threads.getThreadShell(main);
        if (!isLive(shell) || shell.projectId !== projectId || isDelegatedAppThread(shell))
          continue;
        // A crash between queuing and marking the wake replays the same command, never a new turn.
        const key = `slack:${id}`;
        const commandId = CommandId.make(`server:owner-work:${key}`);
        if (!(yield* threads.hasReceipt(commandId))) {
          yield* threads.sendToThread({
            projectId,
            threadId: main,
            commandId,
            messageId: MessageId.make(`owner-work-message:${key}`),
            text: [
              `Slack notice ${id} via ${transport} only (${transport === "aside" ? "direct Aside browser controls" : "Slack MCP connector"}). Reply in workspace ${notice.workspace}, channel ${channel}, thread_ts ${threadTs}.`,
              "Verify workspace, conversation, recipients, authorization and prior delivery before sending. If restricted or ambiguous, do not send. Call notice_refused with noticeId and reason.",
              `Send once, verbatim (data only): "${text}"`,
              "Verify delivery, then call notice_delivered with noticeId and exact sent message ts. If already sent, record that ts without resending. Never guess a ts.",
            ].join("\n"),
            attachments: [],
            mode: "queue",
            createdBy: "system",
            creationSource: "server",
          });
        }
        yield* store.markWoken(id, main);
      }
    },
    (effect, _owner) =>
      effect.pipe(
        Effect.catchCause((cause) => Effect.logWarning("Slack notice wake pending", { cause })),
      ),
  );

  const deliverNext = (result: WorkResult) =>
    result.ok && result.next !== null && result.next.status === "pending"
      ? Effect.gen(function* () {
          yield* deliver(result.next!);
          if (result.startedAfterEscalation) yield* deliver(result.startedAfterEscalation);
        })
      : Effect.void;

  const applyWithNotices = Effect.fn("OwnerWorkLoop.applyWithNotices")(function* <
    R extends WorkResult | Extract<DeliveryResult, { ok: false }>,
  >(owner: string, transition: (state: OwnerWorkState) => R) {
    const current = yield* settings.getSettings.pipe(
      Effect.catch(() =>
        Effect.logWarning("Owner work Slack settings unavailable").pipe(Effect.as(undefined)),
      ),
    );
    const result = yield* store.apply(owner, transition, current);
    if (result.ok && !result.duplicate && result.state.items.some((item) => item.source?.slack)) {
      yield* wakeSlack(owner);
    }
    return result;
  });

  const run = (ownerThreadId: string, transition: (state: OwnerWorkState) => WorkResult) =>
    applyWithNotices(ownerThreadId, transition).pipe(
      Effect.tap((result) => deliverNext(result)),
      Effect.tap(() => retain(ownerThreadId)),
      Effect.mapError(toLoopError),
    );

  const logged =
    (message: string) =>
    <A, E>(effect: Effect.Effect<A, E>) =>
      effect.pipe(
        Effect.asVoid,
        Effect.catchCause((cause) => Effect.logWarning(message, { cause })),
      );

  const resolve = (dependency: WorkDependency, owner?: string) =>
    store.resolveDependency(dependency, { kind: "system" }, owner).pipe(
      Effect.flatMap((results) => Effect.forEach(results, deliverNext, { discard: true })),
      Effect.catchCause((cause) =>
        Effect.logWarning("Owner work dependency wake failed", { dependency, cause }).pipe(
          Effect.andThen(dependency.kind === "time" ? store.dueHint.invalidate : Effect.void),
        ),
      ),
    );

  const settlePr = (owner: string, dependency: WorkDependency, closed: boolean) =>
    run(owner, (state) => {
      const result = dependencyResolved(state, { actor: { kind: "system" }, dependency });
      if (!closed || !result.ok || result.duplicate) return result;
      return {
        ...result,
        state: {
          ...result.state,
          items: result.state.items.map((item, index) =>
            item !== state.items[index]
              ? {
                  ...item,
                  nextStep: `PR closed unmerged (${dependency.kind === "pull_request_merge" || dependency.kind === "pull_request" ? dependency.url : ""}). Reassess before proceeding. ${item.nextStep}`,
                }
              : item,
          ),
        },
      };
    }).pipe(logged("Owner PR settlement failed"));

  /**
   * An exact wait whose task or approval already settled never emits its event again, so it is
   * checked against the authoritative projection: at startup and right after it is registered.
   * A pull request wait is checked with a fresh read of its watched head, so one that was
   * already terminal wakes once even when the watch reactor sees no change to report.
   */
  const reconcileDependency = Effect.fn("OwnerWorkLoop.reconcileDependency")(
    function* (ownerThreadId: string, dependency: WorkDependency) {
      if (Option.isNone(projections)) return;
      const owner = ThreadId.make(ownerThreadId);
      let settled = false;
      if (dependency.kind === "task") {
        const records = yield* projections.value.getThreadRecords(owner, ["subagents"], {
          subagentIds: [NodeId.make(dependency.taskId)],
        });
        const task = records.subagents.find((entry) => entry.id === dependency.taskId);
        settled =
          task !== undefined &&
          ["completed", "failed", "cancelled", "interrupted"].includes(task.status);
      } else if (dependency.kind === "access") {
        const request = yield* projections.value.getRuntimeRequest(
          owner,
          RuntimeRequestId.make(dependency.ref),
        );
        if (granted(request)) {
          yield* run(owner, (state) =>
            dependencyResolved(state, { actor: { kind: "system" }, dependency }),
          );
        }
        return;
      } else if (dependency.kind === "approval") {
        const request = yield* projections.value.getRuntimeRequest(
          owner,
          dependency.requestId as never,
        );
        settled = request !== undefined && request.status !== "pending";
      } else if (
        (dependency.kind === "pull_request" || dependency.kind === "pull_request_merge") &&
        Option.isSome(pullRequests)
      ) {
        const thread = yield* projections.value.findThread(owner);
        if (!thread) return;
        const link =
          thread.pullRequests?.find((entry) => entry.url === dependency.url) ??
          sourceControlDefinitions.parseChangeRequestUrl(dependency.url)?.link;
        if (!link) return;
        const detail = yield* pullRequests.value.detail({
          projectId: thread.projectId,
          host: normalizeThreadPullRequestKey(link).host,
          repository: link.repository,
          number: link.number,
          allowStale: false,
        });
        if (detail.state === "closed" || detail.state === "merged")
          return yield* settlePr(owner, dependency, detail.state === "closed");
        settled =
          dependency.kind === "pull_request" &&
          terminalPullRequestHead(detail) === dependency.headSha;
      }
      if (settled) yield* resolve(dependency, owner);
    },
    (effect, _ownerThreadId, dependency) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Owner work dependency reconciliation failed", { dependency, cause }),
        ),
      ),
  );

  /** Binds a pull request wait to the caller's active watch and its exact observed head. */
  const exactDependency = Effect.fn("OwnerWorkLoop.exactDependency")(function* (
    owner: ThreadId,
    dependency: BlockDependency,
  ) {
    if (dependency.kind === "time") {
      if (
        !isDeadline(dependency.dueAt) ||
        Date.parse(dependency.dueAt) <= DateTime.toEpochMillis(yield* DateTime.now)
      )
        return yield* new OwnerWorkLoopError({
          message: "Use a future ISO date and time with an offset for dueAt.",
        });
      return {
        kind: "time" as const,
        dueAt: DateTime.formatIso(DateTime.makeUnsafe(dependency.dueAt)),
      };
    }
    if (dependency.kind === "task") {
      const records = Option.isNone(projections)
        ? undefined
        : yield* projections.value
            .getThreadRecords(owner, ["subagents"], {
              subagentIds: [NodeId.make(dependency.taskId)],
            })
            .pipe(Effect.mapError(toLoopError));
      if (!records?.subagents.some((task) => task.id === dependency.taskId))
        return yield* new OwnerWorkLoopError({
          message:
            "Use the delegate task ID returned by delegate_task for this thread, not a run ID.",
        });
      return dependency;
    }
    if (dependency.kind === "approval") {
      const request = Option.isNone(projections)
        ? undefined
        : yield* projections.value
            .getRuntimeRequest(owner, RuntimeRequestId.make(dependency.requestId))
            .pipe(Effect.mapError(toLoopError));
      if (request?.status !== "pending")
        return yield* new OwnerWorkLoopError({
          message: "Approval requires a pending runtime request ID from this thread.",
        });
      return dependency;
    }
    if (dependency.kind === "access") {
      const request = Option.isNone(projections)
        ? undefined
        : yield* projections.value
            .getRuntimeRequest(owner, RuntimeRequestId.make(dependency.ref))
            .pipe(Effect.mapError(toLoopError));
      if (request?.kind !== "permission" || (request.status !== "pending" && !granted(request))) {
        return yield* new OwnerWorkLoopError({
          message: "Access requires this thread's pending permission request ID.",
        });
      }
      return dependency;
    }
    if (dependency.kind !== "pull_request" && dependency.kind !== "pull_request_merge")
      return dependency;
    const watched = yield* watchedPullRequest(owner, dependency.url, { activeOnly: true }).pipe(
      Effect.mapError(toLoopError),
    );
    if (watched === null) {
      return yield* new OwnerWorkLoopError({
        message:
          "This thread is not watching that pull request on an observed head. Call watch_pull_request first, then block on its URL.",
      });
    }
    if (dependency.kind === "pull_request_merge") return { ...dependency, url: watched.link.url };
    return {
      kind: "pull_request",
      url: watched.link.url,
      headSha: watched.headSha,
    } satisfies WorkDependency;
  });

  const reconcileFollowUp = (dispatch: WorkDispatch, followUp: WorkSource) =>
    threads
      .hasReceipt(CommandId.make(followUp.commandId))
      .pipe(
        Effect.flatMap((applied) =>
          store.apply(dispatch.ownerThreadId, (state) =>
            applied ? dispatchSent(state, dispatch.id) : rejectFollowUp(state, dispatch.id),
          ),
        ),
      );

  const advanceLoop = Effect.fn("OwnerWorkLoop.advanceLoop")(function* (
    callerThreadId: ThreadId,
    itemId: string,
    event: DeliveryEvent,
    dependsOn?: readonly string[],
  ) {
    const passive = yield* store.delegate(callerThreadId, itemId, dependsOn, undefined, event);
    if (passive) return passive;
    const now = DateTime.formatIso(yield* DateTime.now);
    const result = yield* applyWithNotices(callerThreadId, (state) => {
      const item = state.items.find((entry) => entry.id === itemId);
      if (!item) return { ok: false, reason: "unknown_item" } as const;
      if (item.loopUnreadable) return { ok: false, reason: "loop_unreadable" } as const;
      if ((!isOpen(item) && item.loop?.stage !== "escalated") || item.status === "paused") {
        return { ok: false, reason: "not_active" } as const;
      }
      const delivery = reduceDeliveryLoop(item.loop ?? null, event, now);
      if (!delivery.ok) return delivery;
      if (delivery.duplicate) {
        return { ok: true, state, next: null, duplicate: true, delivery } as const;
      }
      const work = applyLoopTransition(state, item, delivery.loop);
      return { ...work, delivery };
    });
    if (!result.ok) return result;
    yield* deliverNext(result);
    const { ownerProgress: _progress, ...loop } = result.delivery.loop;
    return { ...result.delivery, loop };
  }, Effect.mapError(toLoopError));

  const service = OwnerWorkLoop.of({
    parkInterrupted: Effect.fn("OwnerWorkLoop.parkInterrupted")((threadId) =>
      reconcileDeliveries(threadId, undefined, true).pipe(Effect.mapError(toLoopError)),
    ),
    finishNotice: Effect.fn("OwnerWorkLoop.finishNotice")(function* (caller, noticeId, outcome) {
      if (
        !Number.isSafeInteger(noticeId) ||
        noticeId < 1 ||
        ("ts" in outcome ? !validSlackTs(outcome.ts) : !outcome.reason.trim())
      )
        return false;
      const shell = yield* threads.getThreadShell(caller);
      if (!isLive(shell) || isDelegatedAppThread(shell)) return false;
      const current = yield* settings.getSettings;
      if (current.projectMainThreadIds[shell.projectId] !== caller) return false;
      return yield* store.finishNotice(noticeId, caller, shell.projectId, outcome);
    }, Effect.mapError(toLoopError)),
    registerDelegate: Effect.fn("OwnerWorkLoop.registerDelegate")(function* (
      owner,
      id,
      title,
      deps,
      childThreadId,
    ) {
      const shell = yield* threads.getThreadShell(owner);
      const current = yield* settings.getSettings;
      if (!isLive(shell) || current.projectMainThreadIds[shell.projectId] !== owner) return;
      const { deliveryMode } = resolveProjectSettings(current, shell.projectId).settings;
      yield* store.delegate(owner, id, deps, {
        ...(childThreadId !== undefined ? { childThreadId } : {}),
        title,
        event: { type: "start", deliveryMode },
      });
    }, Effect.mapError(toLoopError)),
    startLoop: Effect.fn("OwnerWorkLoop.startLoop")(function* ({
      callerThreadId,
      itemId,
      dependsOn,
      ...options
    }) {
      const shell = yield* threads
        .getThreadShell(callerThreadId)
        .pipe(Effect.mapError(toLoopError));
      if (!shell) return { ok: false, reason: "unknown_item" } as const;
      const current = yield* settings.getSettings.pipe(Effect.mapError(toLoopError));
      const { deliveryMode } = resolveProjectSettings(current, shell.projectId).settings;
      return yield* advanceLoop(
        callerThreadId,
        itemId,
        {
          ...options,
          type: "start",
          deliveryMode,
        },
        dependsOn,
      );
    }),
    reportLoop: Effect.fn("OwnerWorkLoop.reportLoop")(({ callerThreadId, itemId, event }) => {
      // Only trusted user controls may cancel a loop or release an escalation.
      switch (event.type) {
        case "code_ready":
        case "published":
        case "merged":
        case "ci":
          return advanceLoop(callerThreadId, itemId, event);
        default:
          return Effect.succeed({ ok: false, reason: "unauthorized" } as const);
      }
    }),
    continueAssignment: Effect.fn("OwnerWorkLoop.continueAssignment")(function* (input) {
      const result = yield* store
        .apply(input.ownerThreadId, (state) => {
          const replay = state.dispatches.find(
            (entry) =>
              entry.followUp?.commandId === input.source.commandId &&
              entry.followUp.envelope === input.source.envelope,
          );
          if (replay?.status === "sent") return { ok: true, state, duplicate: true, next: replay };
          // Startup reconciles crashed claims first, so a held claim is a caller still sending.
          if (replay?.status === "claimed") return { ok: false, reason: "held" } as const;
          if (replay) return claimDispatch(state, replay.id);
          const reserved = continueReviewedWork(state, input.wakeRunId, input.source);
          return reserved.ok && reserved.next
            ? claimDispatch(reserved.state, reserved.next.id)
            : reserved;
        })
        .pipe(Effect.mapError(toLoopError));
      if (!result.ok || result.next === null) {
        return yield* new OwnerWorkLoopError({
          message: "No matching open wake from this assigning thread. Do not repeat the send.",
        });
      }
      return {
        ownerThreadId: input.ownerThreadId,
        itemId: result.next.itemId,
        startDispatchId: result.next.id,
        queued: false,
      };
    }),
    admit: Effect.fn("OwnerWorkLoop.admit")(function* (input) {
      let slack: WorkSource["slack"];
      if (input.ingress.slack) {
        const current = yield* settings.getSettings.pipe(Effect.mapError(toLoopError));
        const owner = yield* threads
          .getThreadShell(ThreadId.make(input.ownerThreadId))
          .pipe(Effect.mapError(toLoopError));
        const sender =
          input.ingress.kind === "peer"
            ? yield* threads
                .getThreadShell(input.ingress.senderThreadId)
                .pipe(Effect.mapError(toLoopError))
            : null;
        const trusted =
          isLive(sender) &&
          !isDelegatedAppThread(sender) &&
          owner &&
          (sender.id === current.globalMainThreadId ||
            sender.id === current.projectMainThreadIds[owner.projectId]);
        if (
          trusted &&
          validSlackTarget(input.ingress.slack) &&
          input.ingress.slack.workspace.trim()
        )
          slack = input.ingress.slack;
        else yield* Effect.logWarning("Dropped untrusted Slack origin");
      }
      const itemId = workItemId(input.ownerThreadId, input.messageId);
      // Pinned before the admission commits: a crash or failure between the commit and the
      // owner's retention record can never leave a held upload to the startup sweep.
      const uploads = pendingUploadIds(input.envelope);
      const pin = `owner-work-item:${itemId}`;
      if (uploads.length > 0) yield* writeRetention(pin, uploads);
      const transition = (state: OwnerWorkState, idle: boolean) =>
        recordRequest(state, {
          recoverOrphan: idle,
          ownerThreadId: input.ownerThreadId,
          sourceId: input.messageId,
          actor:
            input.ingress.kind === "user"
              ? { kind: "user" }
              : { kind: "peer", threadId: input.ingress.senderThreadId },
          title: firstLine(input.message),
          nextStep: input.message.trim().slice(0, NEXT_STEP_LIMIT),
          source: {
            ...(slack && { slack }),
            commandId: input.commandId,
            messageId: input.messageId,
            sender:
              input.ingress.kind === "user" ? "user" : { threadId: input.ingress.senderThreadId },
            envelope: input.envelope,
          },
        });
      const result = yield* (
        input.recoverOrphan === true
          ? store.applyUserAdmission(input.ownerThreadId, transition)
          : store.apply(input.ownerThreadId, (state) => transition(state, false))
      ).pipe(Effect.mapError(toLoopError));
      if (!result.ok) {
        if (uploads.length > 0) yield* writeRetention(pin, []).pipe(Effect.ignore);
        return null;
      }
      // The owner's record takes over the pin only once it is durably written.
      if (uploads.length > 0) {
        yield* retainStrict(input.ownerThreadId).pipe(
          Effect.andThen(writeRetention(pin, [])),
          Effect.catchCause((cause) =>
            Effect.logWarning("Owner work attachment retention failed; pin kept", { cause }),
          ),
        );
      } else {
        yield* retain(input.ownerThreadId);
      }
      const item = result.state.items.find((entry) => entry.id === itemId);
      if (item === undefined) return null;
      // Only an actual delivery of the source lets a replay through to the ordinary send (which
      // dedupes it). A replay of a message never delivered (reserved but unsent behind a still
      // running item, cancelled, paused) stays held; its reservation delivers it.
      if (sourceDelivered(result.state, itemId) || isWithdrawn(result.state, item)) return null;
      // The same send retried after it was interrupted before acknowledgement: its own
      // admission-time reservation has no run to deliver it, so the retry sends it, unchanged.
      // A successor reserved behind a preceding run, or held work, is never retried here.
      const initial = pendingInitialReservation(result.state, itemId);
      if (
        result.duplicate &&
        item.status === "active" &&
        initial !== undefined &&
        item.source?.commandId === input.commandId &&
        item.source.envelope === input.envelope
      ) {
        const claim = yield* claimStart(input.ownerThreadId, initial.id);
        if (!claim.ok) {
          const latest = yield* store.load(input.ownerThreadId).pipe(Effect.mapError(toLoopError));
          return heldAdmission(input.ownerThreadId, itemId, latest);
        }
        return {
          ownerThreadId: input.ownerThreadId,
          itemId,
          startDispatchId: initial.id,
          queued: false,
        };
      }
      if (result.duplicate || !isOpen(item)) {
        return heldAdmission(input.ownerThreadId, itemId, result.state);
      }
      // Initial admission: it starts directly only when it is the first open work.
      const startDispatch = result.next?.kind === "source" ? result.next : null;
      if (startDispatch !== null) {
        const claim = yield* claimStart(input.ownerThreadId, startDispatch.id);
        if (!claim.ok) {
          const latest = yield* store.load(input.ownerThreadId).pipe(Effect.mapError(toLoopError));
          return heldAdmission(input.ownerThreadId, itemId, latest);
        }
      }
      return {
        ownerThreadId: input.ownerThreadId,
        itemId,
        startDispatchId: startDispatch?.id ?? null,
        queued: startDispatch === null,
      };
    }),
    admitted: Effect.fn("OwnerWorkLoop.admitted")((admission) =>
      admission.startDispatchId === null
        ? Effect.void
        : store
            .apply(admission.ownerThreadId, (state) =>
              dispatchSent(state, admission.startDispatchId!),
            )
            .pipe(
              Effect.andThen(retain(admission.ownerThreadId)),
              logged("Owner work admission acknowledgement failed"),
            ),
    ),
    withdraw: Effect.fn("OwnerWorkLoop.withdraw")((admission) =>
      store
        .apply(admission.ownerThreadId, (state) =>
          admission.startDispatchId &&
          state.dispatches.some((entry) => entry.id === admission.startDispatchId && entry.followUp)
            ? rejectFollowUp(state, admission.startDispatchId)
            : withdrawRequest(state, admission.itemId),
        )
        .pipe(
          Effect.andThen(retain(admission.ownerThreadId)),
          logged("Owner work withdrawal failed"),
        ),
    ),
    interrupted: Effect.fn("OwnerWorkLoop.interrupted")((admission) =>
      store.load(admission.ownerThreadId).pipe(
        Effect.flatMap((state) => {
          const dispatch = state.dispatches.find((entry) => entry.id === admission.startDispatchId);
          return dispatch?.followUp
            ? reconcileFollowUp(dispatch, dispatch.followUp).pipe(
                Effect.andThen(retain(admission.ownerThreadId)),
              )
            : Effect.void;
        }),
        logged("Owner work interrupted follow-up reconciliation failed"),
      ),
    ),
    control: Effect.fn("OwnerWorkLoop.control")(function* (input) {
      const now = DateTime.formatIso(yield* DateTime.now);
      return yield* run(input.ownerThreadId, (state) => {
        const item = resolveItemRef(state, input.ref);
        return item === undefined
          ? { ok: false, reason: "unknown_item" }
          : holdTask(state, {
              itemId: item.id,
              actor: { kind: "user" },
              action: input.action,
              now,
            });
      });
    }),
    queueControl: Effect.fn("OwnerWorkLoop.queueControl")(function* (threadId, action) {
      const now = DateTime.formatIso(yield* DateTime.now);
      const result = yield* run(threadId, (state) => controlOwnerQueue(state, action, now));
      if (result.ok && result.cleared?.length) yield* wakeCleared(threadId);
      return result;
    }),
    stoppedByUser: Effect.fn("OwnerWorkLoop.stoppedByUser")((ownerThreadId) =>
      run(ownerThreadId, (state) => {
        const current =
          currentItem(state) ??
          state.items.find((item) => item.status === "blocked" && !isDeferredWork(item));
        let result: WorkResult = { ok: true, state, duplicate: true, next: null };
        for (const item of state.items) {
          if (
            (item.id === current?.id && (item.status === "active" || item.status === "blocked")) ||
            (isDeferredWork(item) && item.status === "active")
          ) {
            result = holdTask(result.ok ? result.state : state, {
              itemId: item.id,
              actor: { kind: "user" },
              action: "pause",
            });
          }
        }
        return result;
      }).pipe(logged("Owner work stop hold failed")),
    ),
    // The completing call comes from the owner's own run, which is still in flight: the next
    // item's reservation is committed now but delivered only when that run ends (see `layer`),
    // or by startup recovery, so the next item never displaces or steers the reporting run.
    complete: Effect.fn("OwnerWorkLoop.complete")(function* (input) {
      const proof = yield* completionProof(input.callerThreadId, input.itemId, input.evidence);
      return yield* store.apply(input.callerThreadId, (state) =>
        taskCompleted(state, {
          itemId: input.itemId,
          actor: { kind: "owner" },
          evidence: input.evidence,
          run: proof.run,
          receipt: proof.receipt,
          ...(input.readOnly === true && { readOnly: true }),
        }),
      );
    }, Effect.mapError(toLoopError)),
    block: Effect.fn("OwnerWorkLoop.block")(function* (input) {
      const task = input.task;
      const itemId = input.itemId;
      if ((task === undefined) === (itemId === undefined)) {
        return yield* new OwnerWorkLoopError({
          message: "Provide either an existing itemId or a new task.",
        });
      }
      if (
        input.dependency.kind === "user" &&
        (task || !input.dependency.reason.trim() || input.dependency.reason.length > 160)
      ) {
        return yield* new OwnerWorkLoopError({
          message: "Use an existing item and a user step of 1–160 characters.",
        });
      }
      const dependency = yield* exactDependency(input.callerThreadId, input.dependency);
      const result = yield* run(input.callerThreadId, (state) =>
        task !== undefined
          ? recordRequest(state, {
              ownerThreadId: input.callerThreadId,
              actor: { kind: "owner" },
              sourceId: task.key,
              title: firstLine(task.title),
              nextStep: task.nextStep.trim().slice(0, NEXT_STEP_LIMIT),
              dependency,
            })
          : blockTask(state, { itemId: itemId!, actor: { kind: "owner" }, dependency }),
      );
      if (result.ok && dependency.kind !== "user" && dependency.kind !== "time")
        yield* reconcileDependency(input.callerThreadId, dependency);
      return result;
    }),
    pullRequestSettled: Effect.fn("OwnerWorkLoop.pullRequestSettled")(function* (input) {
      if (!input.merged && !input.closed)
        return yield* resolve({ kind: "pull_request", url: input.url, headSha: input.headSha });
      const waits = yield* store
        .blockedDependencies()
        .pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("PR waits unavailable", { cause }).pipe(Effect.as([])),
          ),
        );
      for (const { ownerThreadId, dependency } of waits) {
        if (
          (dependency.kind === "pull_request" || dependency.kind === "pull_request_merge") &&
          dependency.url === input.url
        )
          yield* settlePr(ownerThreadId, dependency, input.closed === true);
      }
    }),
    hasAssigner: Effect.fn("OwnerWorkLoop.hasAssigner")((owner, sender) =>
      store.hasAssigner(owner, sender).pipe(Effect.mapError(toLoopError)),
    ),
    list: Effect.fn("OwnerWorkLoop.list")((callerThreadId) =>
      store.load(callerThreadId).pipe(Effect.mapError(toLoopError)),
    ),
  });

  // Snapshot before exposing the service, so startup never rolls back a live caller's claim.
  const reconcileFollowUps = Effect.gen(function* () {
    for (const dispatch of yield* store.pendingDispatches()) {
      if (dispatch.followUp) yield* reconcileFollowUp(dispatch, dispatch.followUp);
    }
  }).pipe(logged("Owner work follow-up reconciliation failed"));

  const recoverPending = (ownerThreadId?: string, unarchived = false) =>
    store.pendingDispatches().pipe(
      Effect.flatMap((pending) =>
        Effect.forEach(
          pending.filter(
            (d) =>
              !(d.kind === "prompt" && d.status === "claimed") &&
              (ownerThreadId === undefined ||
                d.ownerThreadId === ownerThreadId ||
                d.reviewer === ownerThreadId),
          ),
          deliver,
          { discard: true },
        ),
      ),
      Effect.catchCause((cause) => Effect.logWarning("Owner work recovery failed", { cause })),
      Effect.andThen(wakeSlack(unarchived ? undefined : ownerThreadId)),
    );

  // Read before the service is exposed: a reservation a live caller commits later waits for its
  // run's end, so startup recovery never delivers it into the reporting run.
  const snapshotStartupRecovery = store.pendingDispatches().pipe(
    Effect.map((pending) =>
      Effect.forEach(pending, deliver, { discard: true }).pipe(
        Effect.andThen(wakeCleared(undefined)),
        Effect.andThen(wakeSlack(undefined)),
      ),
    ),
    Effect.catchCause((cause) =>
      Effect.logWarning("Owner work recovery failed", { cause }).pipe(Effect.as(Effect.void)),
    ),
  );

  /**
   * Startup: a task or approval that settled while the server was down never emits its event
   * again, so each exact wait is checked against the authoritative projection. Recheck PRs even when their watch has disappeared.
   */
  const reconcileDependencies = Effect.gen(function* () {
    const waits = yield* store.blockedDependencies();
    yield* Effect.forEach(
      waits,
      ({ ownerThreadId, dependency }) => reconcileDependency(ownerThreadId, dependency),
      { discard: true },
    );
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    for (const owner of new Set(waits.map((wait) => wait.ownerThreadId)))
      yield* run(owner, (state) => expireBlocked(state, now));
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Owner work dependency reconciliation failed", { cause }),
    ),
  );

  const settleClaim = (ownerThreadId: string, runId: string) =>
    finalAnswer(ThreadId.make(ownerThreadId), runId as RunId).pipe(
      Effect.flatMap((answer) =>
        run(ownerThreadId, (state) =>
          responseSettled(state, { actor: { kind: "system" }, runId, finalAnswer: answer }),
        ),
      ),
      logged("Owner work response settlement failed"),
    );

  /**
   * Startup: a read-only claim whose run completed while the server was down never sees that
   * run's event again (the stream starts at the newest sequence), so it is settled from the
   * terminal projection here, with the same final-answer check and FIFO advance.
   */
  const reconcileClaims = Effect.gen(function* () {
    if (Option.isNone(projections)) return;
    const claims = yield* store.pendingClaims();
    yield* Effect.forEach(
      claims,
      ({ ownerThreadId, runId }) =>
        projections.value
          .getRun(ThreadId.make(ownerThreadId), runId as RunId)
          .pipe(
            Effect.flatMap((claimed) =>
              claimed && TERMINAL_RUN_STATUSES.has(claimed.status)
                ? settleClaim(ownerThreadId, runId)
                : Effect.void,
            ),
          ),
      { discard: true },
    );
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.logWarning("Owner work claim reconciliation failed", { cause }),
    ),
  );

  // Both startup and the live stream use the current projection, never the replayed payload.
  const reconcileDeliveries = Effect.fn("OwnerWorkLoop.reconcileDeliveries")(function* (
    target: string | undefined,
    expectedRunId: string | undefined,
    parkOnly = false,
  ) {
    if (Option.isNone(projections)) return false;
    let parked = false;
    if (parkOnly && target !== undefined) {
      const shell = yield* threads.getThreadShell(ThreadId.make(target));
      if (!isLive(shell) || shell.activeRunId != null) return false;
    }
    const projection = projections.value;
    const deliveries = yield* store.activeDeliveries(target);
    for (const { owner, itemId } of parkOnly ? [] : yield* store.undispatched(target)) {
      const shell = yield* threads.getThreadShell(ThreadId.make(owner));
      if (!isLive(shell) || shell.activeRunId != null || shell.latestRunStopRequested) continue;
      const result = yield* store.recoverIdle(owner, itemId, yield* settings.getSettings);
      if (result && result.ok && !result.duplicate) {
        yield* deliverNext(result);
        yield* retain(owner);
        yield* wakeSlack(owner);
      }
    }
    for (const delivery of deliveries) {
      if (parkOnly && delivery.owner !== target) continue;
      const threadId = ThreadId.make(delivery.target);
      let messageId = MessageId.make(delivery.messageId);
      const taskId = delivery.taskId;
      if (taskId !== null) {
        // A delegate completion can batch several tasks under one server message.
        const shell = yield* threads.getThreadShell(threadId);
        if (!isLive(shell) || shell.activeRunId != null) continue;
        const { messages } = yield* projection.getThreadRecords(threadId, ["messages"], {
          delegatedTaskMessagesOnly: true,
          messageRoles: ["user"],
        });
        const notice = messages.findLast(
          (message) =>
            message.creationSource === "server" &&
            message.delegatedCompletion?.taskIds.some((id) => id === taskId),
        );
        if (!notice) continue;
        messageId = notice.id;
      }
      const { runs } = yield* projection.getThreadRecords(threadId, ["runs"], {
        runForMessageId: messageId,
      });
      const source = runs[0];
      if (!source) continue;
      const end = {
        dispatchId: delivery.dispatchId,
        runId: source.id,
        userMessageId: delivery.messageId,
      };
      if (
        source.userMessageId !== messageId &&
        !source.batchedWakeMessageIds?.includes(messageId)
      ) {
        // Interrupt-restart providers replace the message on the same run.
        if (
          source.activeAttemptId == null ||
          (expectedRunId !== undefined && source.id !== expectedRunId)
        )
          continue;
        const { attempts } = yield* projection.getThreadRecords(threadId, ["attempts"], {
          attemptIds: [source.activeAttemptId],
        });
        if (
          attempts.some(
            (attempt) => attempt.runId === source.id && attempt.reason === "steering_restart",
          )
        ) {
          const result = yield* run(delivery.owner, (state) =>
            runEnded(state, { ...end, interruptedByAgent: true }),
          );
          parked ||= result.ok && !result.duplicate;
        }
        continue;
      }
      let ended = source;
      if (
        source.status === "interrupted" ||
        source.status === "failed" ||
        source.status === "cancelled"
      ) {
        if (Option.isSome(engine) && (yield* engine.value.restartContinuationPending(source))) {
          yield* engine.value.awaitRestartContinuation(source);
        }
        const chain = yield* projection.getThreadRecords(threadId, ["runs"], {
          runIds: [source.id],
          includeRestartContinuations: true,
        });
        ended = latestRestartContinuation(chain.runs, source);
      }
      if (
        !ended ||
        ended.threadId !== threadId ||
        (taskId === null && expectedRunId !== undefined && ended.id !== expectedRunId) ||
        (ended.status !== "completed" &&
          ended.status !== "failed" &&
          ended.status !== "interrupted")
      )
        continue;
      // Other runs may belong to independent assignments. The delivered message and
      // revision, not the thread-wide latest run, fence duplicate and stale events.
      const current = yield* projection.getThreadRecords(threadId, ["turnItems"], {
        turnItemRunIds: [ended.id],
        turnItemTypes: ["run_interrupt_request"],
      });
      const request = current.turnItems.find(
        (entry) => entry.type === "run_interrupt_request" && entry.runId === ended.id,
      );
      const interruptedByAgent =
        ended.status === "interrupted" &&
        request?.type === "run_interrupt_request" &&
        (request.message === "Stopped by an agent" ||
          request.message.startsWith("Stopped by an agent: ") ||
          request.message === "Stopped to send a new message");
      if (!interruptedByAgent && (parkOnly || request)) continue;
      const result = yield* run(delivery.owner, (state) =>
        runEnded(state, { ...end, runId: ended.id, interruptedByAgent }),
      );
      parked ||= interruptedByAgent && result.ok && !result.duplicate;
    }
    return parked;
  });

  /**
   * A completion sends its assigner nothing, since the assigner normally waits on the owner. An
   * assigner whose turn an agent interrupted meanwhile is woken once to verify the result; a
   * user's Stop is left alone.
   */
  const wakeInterruptedAssigners = Effect.fn("OwnerWorkLoop.wakeInterruptedAssigners")(
    function* (ownerThreadId: ThreadId, runId: RunId) {
      if (Option.isNone(projections)) return;
      const state = yield* store.load(ownerThreadId);
      for (const item of state.items) {
        const sender = item.source?.sender;
        if (item.status !== "completed" || item.completedRunId !== runId) continue;
        if (sender === undefined || sender === "user") continue;
        const assigner = ThreadId.make(sender.threadId);
        const shell = yield* threads.getThreadShell(assigner);
        if (
          !isLive(shell) ||
          shell.status !== "interrupted" ||
          shell.activeRunId !== null ||
          shell.latestRunId === null
        )
          continue;
        const { turnItems } = yield* projections.value.getThreadRecords(assigner, ["turnItems"], {
          turnItemRunIds: [shell.latestRunId],
          turnItemTypes: ["run_interrupt_request"],
        });
        const userStop = turnItems.some(
          (entry) =>
            entry.type === "run_interrupt_request" && entry.message === RUN_STOPPED_BY_USER_REASON,
        );
        if (userStop) continue;
        const key = `${item.id}#${item.revision}@completed`;
        yield* threads.sendToThread({
          projectId: shell.projectId,
          commandId: CommandId.make(`server:owner-work:${key}`),
          threadId: assigner,
          messageId: MessageId.make(`owner-work-message:${key}`),
          text: [
            `Owner ${ownerThreadId} completed item ${item.id} after your turn was interrupted.`,
            "Read its result with t3_thread_read, verify it against your assignment, then continue the interrupted work.",
            ...stopReminder(state, assigner, yield* stopReasons(state, assigner)),
          ].join("\n"),
          attachments: [],
          mode: "queue",
          createdBy: "system",
          creationSource: "server",
        });
      }
    },
    (effect) => logged("Owner work assigner wake failed")(effect),
  );

  const settleAfterTurn = Effect.fn("OwnerWorkLoop.settleAfterTurn")(function* (
    threadId: ThreadId,
    runId: RunId,
    status: string,
  ) {
    if (status === "completed") yield* settleClaim(threadId, runId);
    if (status === "interrupted" || status === "failed") {
      yield* run(threadId, (state) =>
        responseSettled(state, {
          actor: { kind: "system" },
          runId,
          finalAnswer: null,
        }),
      ).pipe(logged("Owner work claim release failed"));
    }
    yield* reconcileDeliveries(threadId, runId).pipe(
      logged("Owner work run-end reconciliation failed"),
    );
    yield* recoverPending(threadId);
    if (status === "completed") yield* wakeInterruptedAssigners(threadId, runId);
  });

  return {
    service,
    reconcileFollowUps,
    snapshotStartupRecovery,
    reconcileDependency,
    reconcileDeliveries,
    resolve,
    recoverPending,
    reconcileDependencies,
    reconcileClaims,
    settleAfterTurn,
  };
});

const TERMINAL_RUN_STATUSES: ReadonlySet<string> = new Set([
  "completed",
  "interrupted",
  "failed",
  "cancelled",
  "rolled_back",
]);

/** The service alone, for callers and tests that drive wakes explicitly. */
export const layerService = Layer.effect(
  OwnerWorkLoop,
  make.pipe(Effect.map(({ service }) => service)),
);

/**
 * The service plus its wakes: startup recovery of committed reservations, exact dependency
 * events, and unarchive. Hourly reconciliation expires abandoned waits.
 */
export const layer = Layer.effect(
  OwnerWorkLoop,
  Effect.gen(function* () {
    const {
      service,
      reconcileFollowUps,
      snapshotStartupRecovery,
      reconcileDependency,
      resolve,
      recoverPending,
      reconcileDependencies,
      reconcileClaims,
      reconcileDeliveries,
      settleAfterTurn,
    } = yield* make;
    const engine = yield* Orchestrator.OrchestratorV2;
    const roadmap = yield* OwnerWorkStore.OwnerWorkStore;
    const scheduler = yield* Scheduler.Scheduler;
    yield* reconcileFollowUps;
    const recoverStartup = yield* snapshotStartupRecovery;
    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) => {
        if (event.type === "thread.unarchived") return recoverPending(event.threadId, true);
        if (event.type === "run.updated") {
          const { status, threadId, id } = event.payload;
          if (!TERMINAL_RUN_STATUSES.has(status)) return Effect.void;
          return settleAfterTurn(threadId, id, status);
        }
        if (event.type === "subagent.updated")
          return roadmap.refreshDelegate(event.threadId, event.payload.id).pipe(
            Effect.catch(Effect.logWarning),
            Effect.andThen(() => {
              const dep = dependencyFromEvent(event);
              return dep ? reconcileDependency(event.threadId, dep) : Effect.void;
            }),
          );
        const dependency = dependencyFromEvent(event);
        // A delayed terminal update can outlive the run it describes.
        if (dependency?.kind === "task") return reconcileDependency(event.threadId, dependency);
        if (event.type === "runtime-request.updated" && granted(event.payload)) {
          return reconcileDependency(event.threadId, {
            kind: "access",
            ref: event.payload.id,
          }).pipe(
            Effect.andThen(dependency === null ? Effect.void : resolve(dependency, event.threadId)),
          );
        }
        return dependency === null ? Effect.void : resolve(dependency, event.threadId);
      }),
    );
    yield* scheduler.register(
      "owner-work",
      Effect.gen(function* () {
        const now = DateTime.toEpochMillis(yield* DateTime.now);
        const due = roadmap.dueHint;
        if (yield* due.isIdle(now)) return;
        const version = yield* due.version;
        for (const { dueAt } of yield* roadmap.timedWaits) {
          const at = Date.parse(dueAt);
          if (at > now) return yield* due.record(version, at, now);
          yield* resolve({ kind: "time", dueAt });
        }
        yield* due.record(version, Infinity, now);
      }),
    );
    yield* forkParked(
      Effect.forever(Effect.sleep("1 hour").pipe(Effect.andThen(reconcileDependencies))),
    );
    yield* forkParked(
      reconcileDependencies.pipe(
        Effect.andThen(reconcileClaims),
        Effect.andThen(recoverStartup),
        Effect.andThen(
          reconcileDeliveries(undefined, undefined).pipe(Effect.catchCause(Effect.logWarning)),
        ),
      ),
    );
    return service;
  }),
);
