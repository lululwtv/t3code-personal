import {
  isDelegatedAppThread,
  type OrchestrationV2Command,
  type ThreadId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";

import { isNonRequest } from "../orchestratorMemory/requestIntent.ts";
import * as OwnerWorkLoop from "./OwnerWorkLoop.ts";
import * as ThreadMessageIntake from "./ThreadMessageIntake.ts";
import type * as ThreadManagementService from "./ThreadManagementService.ts";

const encodeEnvelopeJson = Schema.encodeEffect(OwnerWorkLoop.EnvelopeJson);
const encodeEnvelope = (value: unknown) =>
  encodeEnvelopeJson(value).pipe(
    Effect.mapError((cause) => new OwnerWorkLoop.OwnerWorkLoopError({ message: String(cause) })),
  );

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

/**
 * A send that failed was never delivered, so its admission is withdrawn. An interrupted send may
 * have been applied; its admission stays and recovery replays it under the same command ID.
 */
const withdrawOnFailure =
  (work: OwnerWorkLoop.OwnerWorkLoop["Service"], admission: OwnerWorkLoop.Admission) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.onError((cause) =>
        Cause.hasInterrupts(cause) ? work.interrupted(admission) : work.withdraw(admission),
      ),
    );

/** Only explicit controls and Stop affect owner work. Ordinary sends retain normal delivery. */
export const withUserIngress = <A, B, E, R>(
  loop: Option.Option<OwnerWorkLoop.OwnerWorkLoop["Service"]>,
  command: OrchestrationV2Command,
  send: (command: OrchestrationV2Command) => Effect.Effect<A, E, R>,
  controlled: () => B,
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
        Effect.as(controlled()),
      );
  }
  return dispatch;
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
    readonly slackOrigin?: NonNullable<OwnerWorkLoop.WorkIngress["slack"]> | undefined;
    readonly ownerWakeRunId?: string | undefined;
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
): Effect.Effect<A | QueuedPeerWork, E | OwnerWorkLoop.OwnerWorkLoopError, R> => {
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
    return input.ownerWakeRunId === undefined
      ? input.slackOrigin
        ? Effect.logWarning("Dropped Slack origin on ineligible peer ingress").pipe(
            Effect.andThen(send),
          )
        : send
      : Effect.fail(
          new OwnerWorkLoop.OwnerWorkLoopError({
            message: "Owner wakes require an assigning thread and a queued send.",
          }),
        );
  }
  const work = loop.value;
  const senderThreadId = input.senderThreadId;
  return Effect.gen(function* () {
    if (input.ownerWakeRunId !== undefined) {
      if (input.envelope.freshContext || input.envelope.outputSchema)
        return yield* new OwnerWorkLoop.OwnerWorkLoopError({
          message: "An owner wake must keep the original conversation and output contract.",
        });
      const admission = yield* work.continueAssignment({
        ownerThreadId: input.targetThreadId,
        wakeRunId: input.ownerWakeRunId,
        source: {
          commandId: input.commandId,
          messageId: input.messageId,
          sender: { threadId: senderThreadId },
          envelope: yield* encodeEnvelope(input.envelope),
        },
      });
      const result = yield* send.pipe(withdrawOnFailure(work, admission));
      yield* work.admitted(admission);
      return result;
    }
    if (
      isNonRequest(input.message) ||
      (yield* work
        .hasAssigner(senderThreadId, input.targetThreadId)
        .pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Owner work assigner lookup failed", { cause }).pipe(
              Effect.as(false),
            ),
          ),
        ))
    )
      return yield* send;
    const admission = yield* encodeEnvelope(input.envelope).pipe(
      Effect.flatMap((envelope) =>
        work.admit({
          ownerThreadId: input.targetThreadId,
          ingress: {
            kind: "peer",
            senderThreadId,
            ...(input.slackOrigin && { slack: input.slackOrigin }),
          },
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
