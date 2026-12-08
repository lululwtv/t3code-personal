import * as SecureRandom from "effect/crypto/SecureRandom";
import { CommandId, type ThreadId } from "@t3tools/contracts";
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
    const changed = new Set<ThreadId>();
    let startup = true;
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
        // The first pass catches terminal outcomes committed before a server restart.
        const ids = startup ? [undefined] : [...changed];
        changed.clear();
        let retryStartup = false;
        for (const id of ids) {
          const reconcile = Effect.gen(function* () {
            for (const candidate of yield* projections.getGoalLoopCandidates(id)) {
              yield* engine.dispatch({
                type: "thread.goal-loop.sync",
                commandId: CommandId.make(`server:goal-loop:${yield* random.uuidV4()}`),
                ...candidate,
              });
            }
          });
          yield* reconcile.pipe(
            Effect.catchCause((cause) => {
              if (id === undefined) retryStartup = true;
              else changed.add(id);
              return Effect.logWarning("Goal recovery reconciliation failed", {
                threadId: id,
                cause,
              });
            }),
          );
        }
        startup = retryStartup;
      }),
    );
  }),
);
