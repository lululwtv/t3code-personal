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

import * as OwnerWorkLoop from "./OwnerWorkLoop.ts";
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

const isOwnerThread = (
  threads: ThreadManagementService.ThreadManagementService["Service"],
  threadId: ThreadId,
) =>
  threads.getThreadShell(threadId).pipe(
    Effect.map(
      (shell) =>
        shell !== null &&
        shell.archivedAt === null &&
        shell.deletedAt === null &&
        !isDelegatedAppThread(shell),
    ),
    Effect.catchCause(() => Effect.succeed(false)),
  );

/**
 * Runs a user's authenticated command with owner work admission around it: new work is persisted
 * before the send and withdrawn if the send fails; `!work` controls and a user's Stop hold work.
 */
export const withUserIngress = <A, E, R>(
  loop: Option.Option<OwnerWorkLoop.OwnerWorkLoop["Service"]>,
  threads: ThreadManagementService.ThreadManagementService["Service"],
  command: OrchestrationV2Command,
  /** Dispatches the command as given; admitted owner work passes its own delivery form. */
  send: (command: OrchestrationV2Command) => Effect.Effect<A, E, R>,
  /** The accepted result of a `!work` control, which is applied without dispatching a turn. */
  controlled: () => A,
): Effect.Effect<A, E, R> => {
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
        Effect.as(controlled()),
      );
  }
  if (!isNewUserWork(command)) return dispatch;
  const owned = asOwnRun(command);
  return Effect.gen(function* () {
    const admission = (yield* isOwnerThread(threads, command.threadId))
      ? yield* encodeEnvelope(owned).pipe(
          Effect.flatMap((envelope) =>
            work.admit({
              ownerThreadId: command.threadId,
              ingress: { kind: "user" },
              commandId: command.commandId,
              messageId: command.messageId,
              message: command.text,
              envelope,
            }),
          ),
          Effect.catchCause((cause) =>
            Effect.logWarning("Owner work admission failed", { cause }).pipe(Effect.as(null)),
          ),
        )
      : null;
    if (admission === null) return yield* dispatch;
    // Held behind the current item: persisted, never delivered until completion reserves it.
    if (admission.queued) return controlled();
    const result = yield* send(owned).pipe(withdrawOnFailure(work, admission));
    yield* work.admitted(admission);
    return result;
  });
};

/**
 * An owner item starts its own run: a composer `auto` send would otherwise steer into a live run
 * whose initiating message can never prove ownership of the new item. Explicit steers are not
 * new work and never reach here.
 */
const asOwnRun = (command: MessageDispatch): MessageDispatch => {
  if (command.deliveryIntent !== "auto") return command;
  const { deliveryIntent: _auto, ...rest } = command;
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
