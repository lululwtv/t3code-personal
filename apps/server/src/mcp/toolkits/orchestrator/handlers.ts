import {
  OrchestratorMcpFailure,
  type EnvironmentId,
  type OrchestratorMcpThreadReadInput,
  type OrchestratorMcpThreadReadResult,
} from "@t3tools/contracts";
import { compactThreadFields, OrchestratorToolkit, threadReadLimits } from "./tools.ts";
import * as Cache from "effect/Cache";
import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";
import * as Struct from "effect/Struct";

import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../../../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as ThreadHandoff from "../../../peer/handoff/ThreadHandoff.ts";
import { validateRemotePrompt, withHandoverContext } from "../../delegatedTaskModes.ts";
import {
  readCaller,
  readableDelegatedTaskId,
  threadNotFound,
  unavailable,
} from "../../threadAccess.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import * as ThreadMetadataMcpService from "../../ThreadMetadataMcpService.ts";

const handlers = {
  orchestrator_capabilities: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.capabilities(scope, input);
    }),
  ),
  delegate_task: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.delegateTask(scope, input);
    }),
  ),
  task_status: McpToolAccess.actsAsCaller(({ taskId }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.taskStatus(scope, taskId);
    }),
  ),
  task_cancel: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.cancelTask(scope, input);
    }),
  ),
  t3_workflow_stop: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const { threads } = yield* readCaller();
        return yield* threads.stopWorkflow(input).pipe(
          Effect.as({}),
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({
                code:
                  cause.reason === "unavailable" || cause.reason === "stop-failed"
                    ? "orchestration_error"
                    : "invalid_request",
                message: cause.message,
              }),
          ),
        );
      }),
  ),
  // Claude can start a turn by itself before T3 starts its run, so a live-run check would refuse the mark.
  t3_background_wait: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, threads } = yield* readCaller();
      const caller = yield* McpInvocationContext.requireThreadScope(scope, "t3_background_wait");
      return yield* threads
        .awaitBackgroundTasks({
          threadId: caller.thread.threadId,
          taskIds: input.taskIds,
          awaited: input.waiting ?? true,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({
                code:
                  cause.reason === "unmatched"
                    ? "task_not_found"
                    : cause.reason === "unsupported"
                      ? "invalid_request"
                      : "orchestration_error",
                message: cause.message,
              }),
          ),
        );
    }),
  ),
  schedule_task: McpToolAccess.either(
    (input) => input.scheduledTaskId === undefined,
    McpToolAccess.startsThreads(
      () => ({}),
      ({ prompt, schedule, ...input }) =>
        Effect.gen(function* () {
          if (prompt === undefined || schedule === undefined) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "A new scheduled task needs `prompt` and `schedule`.",
            });
          }
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.scheduleTask(scope, { ...input, prompt, schedule });
        }),
      // A scheduled run starts long after its caller, with nothing to carry the link.
      { refused: "schedule tasks in this environment" },
    ),
    McpToolAccess.writes(
      ({ scheduledTaskId, prompt, title, schedule, enabled, freshSession, bindToCurrentThread }) =>
        Effect.gen(function* () {
          if (scheduledTaskId === undefined) return yield* Effect.die("unreachable");
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.updateScheduledTask(scope, {
            scheduledTaskId,
            prompt,
            title,
            schedule,
            enabled,
            freshSession,
            bindToCurrentThread,
          });
        }),
    ),
  ),
  list_scheduled_tasks: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.listScheduledTasks(scope, input);
    }),
  ),
  delete_scheduled_task: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.deleteScheduledTask(scope, input);
    }),
  ),
  request_secret: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.requestSecret(scope, input);
    }),
  ),
  create_threads: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.createThreads(scope, input);
    }),
  ),
  t3_thread_list: McpToolAccess.readsHistory(({ detail, ...input }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      const page = yield* service.listThreads(scope, input);
      if (detail) return page;
      return { ...page, threads: page.threads.map((row) => Struct.pick(row, compactThreadFields)) };
    }),
  ),
  t3_thread_update: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* ThreadMetadataMcpService.ThreadMetadataMcpService;
        return yield* service.update(scope, input);
      }),
  ),
  t3_thread_send: McpToolAccess.afterForwarding(
    McpToolAccess.writesThreads(
      (input) => [input.threadId],
      (input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.sendToThread(scope, input);
        }),
    ),
    // There the thread's parent is here, so only this side can make a follow-up a task.
    (input, environmentId, sent) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const remote = yield* RemoteDelegation.RemoteDelegation;
        return yield* remote.followUp(scope, environmentId, input, sent);
      }),
    // Linked sends use the old wire shape and keep that same text in the follow-up record.
    ({ handoverContext, ...input }) =>
      handoverContext === undefined
        ? Effect.succeed(input)
        : validateRemotePrompt(withHandoverContext(input.message, handoverContext)).pipe(
            Effect.map((message) => ({ ...input, message })),
          ),
  ),
  t3_thread_wait: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.waitForThread(scope, input);
    }),
  ),
  t3_thread_handoff: McpToolAccess.writesThreads(
    () => [],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const handoff = yield* ThreadHandoff.ThreadHandoff;
        // An agent only asks: the user confirms in the thread and picks the machine.
        const proposed = yield* handoff
          .propose(scope, {
            environmentId: input.environmentId,
            projectId: input.projectId,
            continuationPrompt: input.continuationPrompt,
          })
          .pipe(
            Effect.mapError(
              (error) =>
                new OrchestratorMcpFailure({
                  code:
                    error.reason === "not_found"
                      ? "thread_not_found"
                      : error.reason === "refused"
                        ? "invalid_request"
                        : "orchestration_error",
                  message: error.message,
                }),
            ),
          );
        return {
          state: "proposed" as const,
          environmentId: proposed.environmentId ?? null,
          label: proposed.label ?? null,
          message: `The user was asked to confirm the move${
            proposed.label === undefined ? "" : ` to ${proposed.label}`
          } in a card. End your turn: the thread moves if they accept and stays here if they decline. Do not ask again.`,
        };
      }),
  ),
  t3_environment_links: McpToolAccess.reads(() =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const forwarding = yield* PeerForwarding.PeerForwarding;
      return yield* forwarding.links(scope);
    }),
  ),
  // A link lets every agent here reach the other environment, so it is an
  // environment setting: full access, and never for linked work.
  t3_environment_link: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const requests = yield* PeerLinkRequests.PeerLinkRequests;
      return yield* requests.request(scope, input);
    }),
  ),
  t3_environment_unlink: McpToolAccess.writesEnvironment(({ environmentId }) =>
    Effect.gen(function* () {
      const links = yield* PeerLinks.PeerLinks;
      const result = yield* links
        .unlink(environmentId)
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
          ),
        );
      return { environmentId, ...result };
    }),
  ),
  t3_thread_interrupt: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.interruptThread(scope, input);
      }),
  ),
} satisfies Omit<McpToolAccess.Handlers<typeof OrchestratorToolkit.tools>, "t3_thread_read">;

const make = Effect.gen(function* () {
  const budgets = yield* Cache.make({
    capacity: 4096,
    timeToLive: "6 hours",
    lookup: (_key: string) =>
      Effect.sync(() => ({ bytes: 0, reads: 0, lock: Semaphore.makeUnsafe(1) })),
  });
  const read = Effect.fn("t3_thread_read")(function* (
    { full, ...input }: OrchestratorMcpThreadReadInput & { readonly full?: boolean | undefined },
    remote?: { environmentId: EnvironmentId; page: OrchestratorMcpThreadReadResult },
  ) {
    const { scope, caller, threads } = yield* readCaller();
    const service = yield* OrchestratorMcpService.OrchestratorMcpService;
    if (scope.delegationRead && !remote) {
      return yield* service.readThread(scope, { ...input, compact: true });
    }
    const limit = Math.min(
      input.limit ?? (full ? threadReadLimits.limit : 10),
      threadReadLimits.limit,
    );
    const maxCharsPerItem = Math.min(
      input.maxCharsPerItem ?? (full ? threadReadLimits.maxCharsPerItem : 500),
      threadReadLimits.maxCharsPerItem,
    );
    const page = Effect.gen(function* () {
      if (remote) return remote.page;
      const result = yield* service.readThread(scope, {
        ...input,
        compact: !full,
        limit,
        maxCharsPerItem,
      });
      const clamped = [];
      if (input.limit !== undefined && input.limit > limit) clamped.push(`limit=${limit}`);
      if (input.maxCharsPerItem !== undefined && input.maxCharsPerItem > maxCharsPerItem)
        clamped.push(`maxCharsPerItem=${maxCharsPerItem}`);
      if (clamped.length > 0) {
        return {
          ...result,
          note: `Clamped ${clamped.join(", ")}. Page with beforePosition=earlierPosition or afterPosition=nextPosition; for text use itemId and textOffset=nextTextOffset.`,
        };
      }
      return maxCharsPerItem === threadReadLimits.maxCharsPerItem && result.note
        ? { ...result, note: "For textTruncated items, use itemId with textOffset=nextTextOffset." }
        : result;
    });
    // Provider sessions span turns. Background work belongs to the last run that launched it.
    const runId = caller?.activeRunId ?? caller?.latestRunId;
    if (!caller || !runId) return yield* page;
    const target =
      remote?.page.thread.threadId ?? readableDelegatedTaskId(input.threadId) ?? input.threadId;
    const budget = yield* Cache.get(
      budgets,
      [caller.id, runId, remote?.environmentId ?? scope.environmentId, target].join("\0"),
    );
    return yield* budget.lock.withPermits(1)(
      Effect.gen(function* () {
        if (budget.bytes >= 150_000) {
          // Never acknowledge a child result the caller will not receive.
          const note = `Already read this thread ${budget.reads} times (${budget.bytes} bytes) this run. Budget exhausted, including full. Use what you have or ask a narrower question.`;
          if (remote) {
            const { thread } = remote.page;
            return {
              thread: Struct.pick(thread, ["threadId", "status", "link"]),
              latestPosition: thread.itemCount > 0 ? thread.itemCount - 1 : null,
              note,
            };
          }
          const shell = yield* threads.getThreadShell(target).pipe(Effect.mapError(unavailable));
          if (shell === null || shell.deletedAt !== null) {
            return yield* threadNotFound(
              threads,
              scope,
              target,
              `Thread ${target} is no longer available.`,
            );
          }
          return {
            thread: {
              threadId: target,
              status: OrchestratorMcpService.threadStatus(shell),
              link: McpInvocationContext.threadLinkFor(scope, target),
            },
            latestPosition: shell.visibleItemCount > 0 ? shell.visibleItemCount - 1 : null,
            note,
          };
        }
        const result = yield* page;
        budget.bytes += OrchestratorMcpService.jsonBytes(result);
        budget.reads++;
        return result;
      }),
    );
  });
  return {
    ...handlers,
    t3_thread_read: McpToolAccess.afterForwarding(
      McpToolAccess.readsHistory((input) => read(input)),
      (input, environmentId, result) =>
        "items" in result ? read(input, { environmentId, page: result }) : Effect.succeed(result),
    ),
  } satisfies McpToolAccess.Handlers<typeof OrchestratorToolkit.tools>;
});

export const layer = McpToolAccess.toLayer(OrchestratorToolkit, make);
