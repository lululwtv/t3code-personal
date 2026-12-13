import * as KeyedLock from "@t3tools/shared/KeyedLock";
import {
  isCompactionCommandMessage,
  isDelegatedAppThread,
  type OrchestrationV2Command,
  type ThreadId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";

import { currentItem } from "./OwnerWork.ts";
import * as OwnerWorkLoop from "./OwnerWorkLoop.ts";
import { OwnerWorkStack } from "./OwnerWorkStack.ts";
import { ReplyPreferenceSubmission } from "./LearnedReplyPreference.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";
import type * as ThreadManagementService from "./ThreadManagementService.ts";

/**
 * Owner work ingress (#49): the composer and paired bridge arrive as an authenticated user
 * `message.dispatch`. Every top-level request is work, steers and questions included; server
 * continuations, scheduled, guest and `!work` control messages are not.
 */

const encodeEnvelopeJson = Schema.encodeEffect(OwnerWorkLoop.EnvelopeJson);
const encodeEnvelope = (value: unknown) =>
  encodeEnvelopeJson(value).pipe(
    Effect.mapError((cause) => new OwnerWorkLoop.OwnerWorkLoopError({ message: String(cause) })),
  );

type MessageDispatch = Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>;

const stackIntake = Effect.runSync(KeyedLock.make<string>());

const CONTROL = /^\s*!work\s+(pause|cancel|resume)\s+(\S+)\s*$/i;

const parseWorkControl = (
  text: string,
): { readonly action: "pause" | "cancel" | "resume"; readonly ref: string } | null => {
  const match = CONTROL.exec(text);
  if (!match) return null;
  return {
    action: match[1]!.toLowerCase() as "pause" | "cancel" | "resume",
    ref: match[2]!,
  };
};

const isNewUserWork = (command: MessageDispatch): boolean =>
  command.createdBy === "user" &&
  command.guestMessageId === undefined &&
  command.scheduledTaskId === undefined &&
  command.senderThreadId === undefined &&
  command.linkedSender === undefined &&
  command.idleCompaction === undefined &&
  command.delegatedCompletion === undefined &&
  command.restartContinuationOfRunId === undefined &&
  command.usageLimitContinuationOfRunId === undefined &&
  command.manualContinuationOfRunId === undefined &&
  // Authenticated steering stays steering for the active turn: it is neither new work nor a
  // completion, and it never starts a queued item.
  command.deliveryIntent !== "steer" &&
  command.deliveryIntent !== "restart" &&
  command.dispatchMode?.type !== "steer_active" &&
  command.dispatchMode?.type !== "restart_active" &&
  command.steerFollowUpOfRunId === undefined &&
  command.usageLimitRecoveryRequestId === undefined &&
  command.text.trim() !== "" &&
  !command.text.trimStart().startsWith("/") &&
  parseWorkControl(command.text) === null &&
  !isCompactionCommandMessage({
    role: "user",
    text: command.text,
    attachments: command.attachments,
  });

/**
 * A send that failed was never delivered, so its admission is withdrawn. An interrupted send may
 * have been applied; its admission stays and recovery replays it under the same command ID.
 */
const withdrawOnFailure =
  (work: OwnerWorkLoop.OwnerWorkLoop["Service"], admission: OwnerWorkLoop.Admission) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.tapCause((cause) =>
        Cause.hasInterrupts(cause) ? Effect.void : work.withdraw(admission),
      ),
    );

const loadOwnerThread = (
  threads: ThreadManagementService.ThreadManagementService["Service"],
  threadId: ThreadId,
) =>
  threads.getThreadShell(threadId).pipe(
    Effect.map((shell) =>
      shell !== null &&
      shell.archivedAt === null &&
      shell.deletedAt === null &&
      !isDelegatedAppThread(shell)
        ? shell
        : null,
    ),
    Effect.catchCause(() => Effect.undefined),
  );

/**
 * Runs a user's authenticated command with owner work admission around it: new work is persisted
 * before the send and withdrawn if the send fails; `!work` controls and a user's Stop hold work.
 */
export const withUserIngress = <A, B, E, R>(
  loop: Option.Option<OwnerWorkLoop.OwnerWorkLoop["Service"]>,
  threads: ThreadManagementService.ThreadManagementService["Service"],
  command: OrchestrationV2Command,
  /** Dispatches the command as given; admitted owner work passes its own delivery form. */
  send: (command: OrchestrationV2Command) => Effect.Effect<A, E, R>,
  /** Acknowledges owner work that did not dispatch a turn. */
  controlled: (reason: "control" | "held" | "closed" | "stalled") => B,
): Effect.Effect<A | B, E, R> => {
  const dispatch = send(command);
  if (Option.isNone(loop)) return dispatch;
  const work = loop.value;
  if (command.type === "run.interrupt" || command.type === "thread.stop") {
    // Clients send Stop without a reason; agents acting through the server always set one.
    return command.reason === undefined
      ? dispatch.pipe(Effect.tap(() => work.stoppedByUser(command.threadId)))
      : dispatch;
  }
  if (command.type !== "message.dispatch" || command.createdBy !== "user") return dispatch;
  const control = parseWorkControl(command.text);
  if (control !== null) {
    return work
      .control({ ownerThreadId: command.threadId, action: control.action, ref: control.ref })
      .pipe(
        Effect.tap((result) =>
          result.ok
            ? Effect.void
            : Effect.logInfo("Owner work control rejected", { reason: result.reason }),
        ),
        Effect.catchCause((cause) => Effect.logWarning("Owner work control failed", { cause })),
        Effect.as(controlled("control")),
      );
  }
  if (!isNewUserWork(command)) return dispatch;
  const owned = asOwnRun(command);
  const unavailableStack =
    command.stack === true
      ? dispatch.pipe(
          Effect.provideService(OwnerWorkStack, { commandId: command.commandId, runId: null }),
        )
      : dispatch;
  const admitOrStack = Effect.gen(function* () {
    if (command.stack === true && (yield* threads.hasReceipt(command.commandId)))
      return yield* dispatch;
    if (command.deliveryIntent === "auto" && !command.explicitQueue && !command.stack) {
      const state = yield* work.list(command.threadId).pipe(Effect.orElseSucceed(() => null));
      if (
        state?.items.some((item) => item.status === "blocked") &&
        !state.items.some((item) => item.source?.commandId === command.commandId)
      ) {
        return yield* dispatch;
      }
    }
    const shell = yield* loadOwnerThread(threads, command.threadId);
    if (shell === undefined) return yield* unavailableStack;
    if (shell === null) return yield* dispatch;
    const hasLiveRun = shell.activeRunId != null || shell.activityRunStatus != null;
    // Stack uses the normal dispatcher to preserve ordered steering and its queue fallback.
    if (shell.activeRunId != null && command.stack === true && !command.freshContext) {
      const existing = yield* work.list(command.threadId).pipe(Effect.orElseSucceed(() => null));
      if (
        existing !== null &&
        !existing.items.some((item) => item.source?.commandId === command.commandId)
      ) {
        return yield* dispatch.pipe(
          Effect.provideService(OwnerWorkStack, {
            commandId: command.commandId,
            runId: shell.activeRunId,
          }),
        );
      }
    }
    const preferenceSubmission = yield* ReplyPreferenceSubmission;
    const admission = yield* encodeEnvelope(
      preferenceSubmission === command.commandId ? { replyPreferenceCommand: owned } : owned,
    ).pipe(
      Effect.flatMap((envelope) =>
        work.admit({
          ownerThreadId: command.threadId,
          ingress: { kind: "user" },
          recoverOrphan: command.deliveryIntent === "auto" && !command.explicitQueue,
          commandId: command.commandId,
          messageId: command.messageId,
          message: command.text,
          envelope,
        }),
      ),
      Effect.catchCause((cause) =>
        Effect.logWarning("Owner work admission failed", { cause }).pipe(Effect.as(null)),
      ),
    );
    if (admission === null) return yield* unavailableStack;
    // Held behind the current item: persisted, never delivered until completion reserves it.
    if (admission.queued) {
      if (admission.closed) return controlled("closed");
      if (!hasLiveRun) {
        const state = yield* work.list(command.threadId).pipe(Effect.orElseSucceed(() => null));
        const current = state === null ? undefined : currentItem(state);
        if (
          current?.status === "active" &&
          !state?.dispatches.some(
            (entry) =>
              entry.itemId === current.id &&
              (entry.status === "pending" || entry.status === "claimed"),
          )
        )
          return controlled("stalled");
      }
      return controlled("held");
    }
    const result = yield* send(owned).pipe(withdrawOnFailure(work, admission));
    yield* work.admitted(admission);
    return result;
  });
  return command.stack === true
    ? stackIntake.withLock(command.commandId, admitOrStack)
    : admitOrStack;
};

/**
 * An owner item starts its own run: a composer `auto` send would otherwise steer into a live run
 * whose initiating message can never prove ownership of the new item. Explicit steers are not
 * new work and never reach here.
 */
const asOwnRun = (command: MessageDispatch): MessageDispatch => {
  if (command.deliveryIntent !== "auto" && command.stack !== true) return command;
  const { deliveryIntent: _auto, stack: _stack, ...rest } = command;
  return { ...rest, dispatchMode: { type: "queue_after_active" } };
};

/**
 * A launched chat's first message, applied by the launch itself: recorded as the started first
 * item and acknowledged, so recovery finds its receipt and never sends it again.
 */
export const recordLaunchedMessage = (
  work: OwnerWorkLoop.OwnerWorkLoop["Service"],
  input: {
    readonly threadId: ThreadId;
    readonly commandId: string;
    readonly messageId: string;
    readonly text: string;
    readonly creationSource: string;
  },
): Effect.Effect<void> =>
  input.text.trim() === "" || parseWorkControl(input.text) !== null
    ? Effect.void
    : encodeEnvelope({
        type: "message.dispatch",
        commandId: input.commandId,
        threadId: input.threadId,
        messageId: input.messageId,
        text: input.text,
        attachments: [],
        createdBy: "user",
        creationSource: input.creationSource,
        dispatchMode: { type: "start_immediately" },
      }).pipe(
        Effect.flatMap((envelope) =>
          work.admit({
            ownerThreadId: input.threadId,
            ingress: { kind: "user" },
            commandId: input.commandId,
            messageId: input.messageId,
            message: input.text,
            envelope,
          }),
        ),
        Effect.flatMap((admission) =>
          admission === null ? Effect.void : work.admitted(admission),
        ),
        Effect.catchCause((cause) =>
          Effect.logWarning("Owner work launch admission failed", { cause }),
        ),
      );

/** A peer assignment held behind the owner's current item; it has no run yet. */
export interface QueuedPeerWork {
  readonly _tag: "OwnerWorkQueued";
  readonly itemId: string;
}

/** A peer agent's routine send to another top-level thread is an assignment for that owner. */
export const withPeerIngress = <A, E, R>(
  loop: Option.Option<OwnerWorkLoop.OwnerWorkLoop["Service"]>,
  input: {
    readonly senderThreadId: ThreadId | undefined;
    readonly senderIsDelegate: boolean;
    readonly target: Parameters<typeof isDelegatedAppThread>[0];
    readonly targetThreadId: ThreadId;
    readonly mode: string;
    readonly commandId: string;
    readonly messageId: string;
    readonly message: string;
    /** The exact send input, replayed unchanged if the send never applied. */
    readonly envelope: ThreadManagementService.ThreadManagementSendInput;
  },
  send: Effect.Effect<A, E, R>,
): Effect.Effect<A | QueuedPeerWork, E, R> => {
  if (
    Option.isNone(loop) ||
    input.senderThreadId === undefined ||
    input.senderIsDelegate ||
    input.senderThreadId === input.targetThreadId ||
    input.mode === "steer" ||
    input.mode === "restart" ||
    isDelegatedAppThread(input.target) ||
    input.message.trim() === ""
  ) {
    return send;
  }
  const work = loop.value;
  const senderThreadId = input.senderThreadId;
  return Effect.gen(function* () {
    const admission = yield* encodeEnvelope(input.envelope).pipe(
      Effect.flatMap((envelope) =>
        work.admit({
          ownerThreadId: input.targetThreadId,
          ingress: { kind: "peer", senderThreadId },
          commandId: input.commandId,
          messageId: input.messageId,
          message: input.message,
          envelope,
        }),
      ),
      Effect.catchCause((cause) =>
        Effect.logWarning("Owner work admission failed", { cause }).pipe(Effect.as(null)),
      ),
    );
    if (admission === null) return yield* send;
    if (admission.queued) {
      return { _tag: "OwnerWorkQueued", itemId: admission.itemId } as QueuedPeerWork;
    }
    const result = yield* send.pipe(withdrawOnFailure(work, admission));
    yield* work.admitted(admission);
    return result;
  });
};

/** Replays an admitted user dispatch through the composer's own intake, claiming its uploads. */
export const layerUserReplay = Layer.effect(
  OwnerWorkLoop.OwnerWorkUserReplay,
  Effect.gen(function* () {
    const context =
      yield* Effect.context<
        Effect.Services<ReturnType<typeof ThreadMessageIntake.dispatchCommand>>
      >();
    return OwnerWorkLoop.OwnerWorkUserReplay.of({
      // The replay never widens the original sender's provider authority.
      dispatch: Effect.fn("OwnerWorkLoop.OwnerWorkUserReplay.dispatch")((command) =>
        ThreadMessageIntake.dispatchCommand(command, { managesProviders: false }).pipe(
          Effect.provide(context),
          Effect.mapError(
            (cause) => new OwnerWorkLoop.OwnerWorkLoopError({ message: cause.message }),
          ),
        ),
      ),
    });
  }),
);
