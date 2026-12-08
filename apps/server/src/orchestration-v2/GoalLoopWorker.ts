import * as SecureRandom from "effect/crypto/SecureRandom";
import { CommandId, type ThreadId } from "@t3tools/contracts";
import type * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const engine = yield* Orchestrator.OrchestratorV2;
    const random = yield* SecureRandom.SecureRandom;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const scheduler = yield* Scheduler.Scheduler;
    // The unscoped initial sweep recovers outcomes committed before the restart.
    const changed = new Set<ThreadId | undefined>([undefined]);
    const retries = new Map<ThreadId | undefined, { at: number; delay: number }>();
    const recheckAt = new Map<ThreadId, number>();
    yield* forkParked(
      Stream.runForEach(engine.streamDomainEvents, (event) =>
        Effect.sync(() => {
          if (
            event.type === "run.updated" ||
            event.type === "subagent.updated" ||
            event.type === "runtime-request.updated" ||
            event.type === "provider-thread.updated" ||
            (event.type === "turn-item.updated" && event.payload.type === "secret_request") ||
            event.type === "thread.metadata-updated" ||
            event.type === "thread.unsnoozed" ||
            event.type === "thread.unsettled"
          ) {
            changed.add(event.threadId);
          }
        }),
      ),
    );
    yield* scheduler.register(
      "goal-loop",
      Effect.gen(function* () {
        if (changed.size === 0 && recheckAt.size === 0) return;
        const now = yield* Clock.currentTimeMillis;
        for (const [id, at] of recheckAt) {
          if (at <= now) changed.add(id);
        }
        const ids = [...changed].filter((id) => (retries.get(id)?.at ?? 0) <= now);
        for (const id of ids) changed.delete(id);
        const retry = (id: ThreadId | undefined, cause: Cause.Cause<unknown>) => {
          const previous = retries.get(id);
          const delay = previous === undefined ? 5_000 : Math.min(previous.delay * 2, 300_000);
          retries.set(id, { at: now + delay, delay });
          changed.add(id);
          return Effect.logWarning("Goal recovery reconciliation failed", { threadId: id, cause });
        };
        for (const id of ids) {
          if (id !== undefined) recheckAt.delete(id);
          const reconcile = Effect.gen(function* () {
            for (const candidate of yield* projections.getGoalLoopCandidates(id)) {
              const dispatch = engine
                .dispatch({
                  type: "thread.goal-loop.sync",
                  commandId: CommandId.make(`server:goal-loop:${yield* random.uuidV4()}`),
                  ...candidate,
                })
                // A native restart effect can settle without publishing another run event.
                // Recheck just this candidate; normal events can still wake it immediately.
                .pipe(
                  Effect.tap(() =>
                    Effect.sync(() => recheckAt.set(candidate.threadId, now + 60_000)),
                  ),
                );
              // One thread's failure must not prevent recovery of the others at startup.
              yield* id === undefined
                ? dispatch.pipe(Effect.catchCause((cause) => retry(candidate.threadId, cause)))
                : dispatch;
            }
          });
          yield* reconcile.pipe(
            Effect.tap(() => Effect.sync(() => retries.delete(id))),
            Effect.catchCause((cause) => retry(id, cause)),
          );
        }
      }),
    );
  }),
);
