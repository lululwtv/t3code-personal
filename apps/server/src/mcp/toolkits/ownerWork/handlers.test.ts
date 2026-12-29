// @effect-diagnostics nodeBuiltinImport:off - Run real git in the disposable repository fixture.
import * as NodeChildProcess from "node:child_process";
import { DeliveryProbe } from "../../../orchestration-v2/DelegateDelivery.ts";
// @effect-diagnostics nodeBuiltinImport:off - the restart fixture needs a real temporary database file.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  OrchestratorMcpFailure,
  RUN_STOPPED_BY_USER_REASON,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import * as Stream from "effect/Stream";
import { McpSchema, McpServer } from "effect/ai";
import * as SqlClient from "effect/sql/SqlClient";

import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../../../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as ThreadHandoff from "../../../peer/handoff/ThreadHandoff.ts";
import * as Orchestrator from "../../../orchestration-v2/Orchestrator.ts";
import * as OwnerWorkIngress from "../../../orchestration-v2/OwnerWorkIngress.ts";
import * as Scheduler from "../../../scheduling/Scheduler.ts";
import * as OwnerWorkLoop from "../../../orchestration-v2/OwnerWorkLoop.ts";
import * as OwnerWorkStore from "../../../orchestration-v2/OwnerWorkStore.ts";
import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import {
  acceptedCompletion,
  claimDispatch,
  continueReviewedWork,
  QUEUED_TITLE,
  recordRequest,
  runEnded,
  workItemId,
  type OwnerWorkState,
  type WorkResult,
} from "../../../orchestration-v2/OwnerWork.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../../../persistence/Sqlite.ts";
import * as ServerConfig from "../../../config.ts";
import { ServerSettingsService } from "../../../serverSettings.ts";
import { sweepStalePendingAttachments } from "../../../attachmentStore.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as Invocation from "../../McpInvocationContext.ts";
import { liveThreadShell } from "../../McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import * as ThreadMetadataMcpService from "../../ThreadMetadataMcpService.ts";
import * as OrchestratorHandlers from "../orchestrator/handlers.ts";
import { OrchestratorToolkit } from "../orchestrator/tools.ts";
import * as OwnerWorkHandlers from "./handlers.ts";
import { OwnerWorkToolkit } from "./tools.ts";

const OWNER = ThreadId.make("thread:fixture-owner");
const PEER = ThreadId.make("thread:fixture-peer");
const CHILD = ThreadId.make("thread:fixture-child");

const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "owner-work-test", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "owner-work-test", version: "1" },
  },
  getClient: Effect.die("unused"),
});

const scopeOf = (threadId: ThreadId): Invocation.McpInvocationScope => ({
  environmentId: EnvironmentId.make("local"),
  capabilities: new Set(["orchestration"]),
  issuedAt: 0,
  requestNamespace: `${threadId}-session`,
  client: undefined,
  thread: {
    threadId,
    subagent: threadId === CHILD,
    providerSessionId: `${threadId}-session`,
    providerInstanceId: liveThreadShell(threadId).providerInstanceId,
  },
});

/** A disposable T3 fixture: thread shells, a receipt-deduped delivery log and a domain event bus. */
const makeFixture = Effect.gen(function* () {
  const shells = new Map<ThreadId, OrchestrationV2ThreadShell>([
    [OWNER, { ...liveThreadShell(OWNER), latestRunCompletedAt: DateTime.makeUnsafe(0) }],
    [PEER, liveThreadShell(PEER)],
    [
      CHILD,
      {
        ...liveThreadShell(CHILD),
        lineage: { rootThreadId: OWNER, parentThreadId: OWNER, relationshipToParent: "subagent" },
      },
    ],
  ]);
  const receipts = new Map<string, string>();
  const completedRunHistory = new Map<ThreadId, DateTime.Utc>();
  /** Commands the orchestrator rejected; like a receipt, a rejection replays for the same ID. */
  const rejected = new Set<string>();
  /** Exact inputs that reached thread management, keyed by command ID. */
  const sent = new Map<string, unknown>();
  /** Model turns started: one per newly applied command. */
  const turns: Array<string> = [];
  /** Every accepted command, including receipt replays. */
  const accepted: Array<string> = [];
  const failing = { value: false };
  const interrupting = { value: false };
  /** Runs before a wake send applies, so a test can hold it in flight. */
  const gate: { value: ((commandId: string) => Effect.Effect<void>) | null } = { value: null };
  /**
   * The owner's provider state as projections report it: the live run is the one the latest
   * delivered message started, its trusted tool receipts, and its settled final answer.
   */
  const live: {
    message: string | null;
    override: string | null;
    toolOutputs: Array<string>;
    finalAnswer: string;
    /** Finished runs and the message that started each, as projections report them. */
    origins: Map<string, string>;
    runStatuses: Map<string, string>;
    /** Delegate tasks on the owner, as projections report them. */
    subagents: Array<{ readonly id: string; readonly status: string }>;
    /** The stop request recorded on a thread's latest run, by thread. */
    interrupts: Map<ThreadId, string>;
  } = {
    subagents: [],
    interrupts: new Map(),
    message: null,
    override: null,
    origins: new Map(),
    runStatuses: new Map(),
    toolOutputs: ["check passed: CI green at abc"],
    finalAnswer: "",
  };
  const runOf = (message: string) => RunId.make(`run:${message}`);
  const finished = new Map<
    string,
    { threadId: ThreadId; id: RunId; userMessageId: string; status: string }
  >();
  const events = yield* PubSub.unbounded<
    | OrchestrationV2DomainEvent
    | { event: OrchestrationV2DomainEvent; processed: Deferred.Deferred<void> }
  >();
  const subscribed = yield* Deferred.make<void>();
  const publishAndDrain = Effect.fn("fixture.publishAndDrain")(function* (
    event: OrchestrationV2DomainEvent,
  ) {
    yield* Deferred.await(subscribed);
    const processed = yield* Deferred.make<void>();
    yield* PubSub.publish(events, { event, processed });
    yield* Deferred.await(processed);
  });
  const permissions = new Map<string, { kind: string; status: string; decision?: string }>();
  const finish = (
    threadId: ThreadId,
    userMessageId: string,
    status = "completed",
    options?: { readonly drain: boolean },
  ) =>
    Effect.gen(function* () {
      const payload = { threadId, userMessageId, status, id: runOf(userMessageId) };
      finished.set(userMessageId, payload);
      const event = {
        type: "run.updated",
        threadId,
        payload,
      } as unknown as OrchestrationV2DomainEvent;
      if (options?.drain) yield* publishAndDrain(event);
      else yield* PubSub.publish(events, event);
    });
  const threads = Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (threadId) => Effect.sync(() => shells.get(threadId) ?? null),
    hasReceipt: (commandId) => Effect.sync(() => receipts.has(commandId)),
    sendToThread: (input) =>
      Effect.suspend(() => {
        if (failing.value) return Effect.die("fixture delivery failure");
        accepted.push(input.commandId);
        if (!receipts.has(input.commandId)) {
          // A steer joins the live run and a self-send only queues; any other delivery starts it.
          if (input.threadId === OWNER && input.mode !== "steer" && input.senderThreadId !== OWNER)
            live.message = input.messageId;
          receipts.set(input.commandId, input.text);
          sent.set(input.commandId, input);
          turns.push(input.commandId);
        }
        return Effect.succeed({ delivery: "queued" } as never);
      }),
    dispatch: (command) =>
      Effect.suspend(() => {
        if (failing.value) return Effect.die("fixture dispatch failure");
        if (
          command.type === "thread.mark-unread" &&
          (rejected.has(command.commandId) ||
            !(
              shells.get(command.threadId)?.latestRunCompletedAt ??
              completedRunHistory.get(command.threadId)
            ))
        ) {
          rejected.add(command.commandId);
          return Effect.die(`Thread ${command.threadId} has no completed run to mark unread.`);
        }
        accepted.push(command.commandId);
        if (!receipts.has(command.commandId)) {
          if ("messageId" in command && command.threadId === OWNER)
            live.message = command.messageId;
          receipts.set(command.commandId, "text" in command ? command.text : command.type);
          sent.set(command.commandId, command);
          turns.push(command.commandId);
        }
        return Effect.succeed({ sequence: 1, storedEvents: [] });
      }),
  });
  for (const id of ["a", "request-1", "req-1"])
    permissions.set(id, { kind: "permission", status: "pending" });
  const projections = Layer.mock(ProjectionStore.ProjectionStoreV2)({
    getLastRunCompletion: (threadId) =>
      Effect.sync(() => completedRunHistory.get(threadId) ?? null),
    findThread: (threadId) => Effect.sync(() => shells.get(threadId) as never),
    getRunningTurnContext: (threadId) =>
      Effect.sync(() => {
        const message = live.override ?? live.message;
        return {
          run:
            threadId !== OWNER || message === null
              ? undefined
              : ({
                  id: runOf(message),
                  threadId: OWNER,
                  status: "running",
                  userMessageId: message,
                  startedAt: DateTime.makeUnsafe(message === "message:other" ? 1 : 3),
                } as never),
          providerThread: undefined,
          providerTurn: undefined,
        };
      }),
    getRun: (threadId, runId) =>
      Effect.sync(() =>
        threadId === OWNER && live.origins.has(runId)
          ? ({
              id: runId,
              threadId: OWNER,
              status: "completed",
              rootNodeId: "node:root",
              userMessageId: live.origins.get(runId)!,
            } as never)
          : threadId === OWNER && live.message !== null && runId === runOf(live.message)
            ? ({
                id: runId,
                threadId: OWNER,
                status: live.runStatuses.get(runId) ?? "completed",
                rootNodeId: "node:root",
                userMessageId: live.message,
              } as never)
            : undefined,
      ),
    getRuntimeRequest: (_thread, id) => Effect.sync(() => permissions.get(id) as never),
    getThreadRecords: (threadId, _fields, filter) =>
      Effect.sync(() => {
        const runId = live.message === null ? null : runOf(live.message);
        return {
          runs: filter?.includeLatestExecutedRun
            ? Array.from(finished.values())
                .filter((run) => run.threadId === threadId)
                .slice(-1)
            : filter?.runForMessageId && finished.has(filter.runForMessageId)
              ? [finished.get(filter.runForMessageId)]
              : filter?.runForMessageId === undefined ||
                  (filter.runForMessageId.startsWith("owner-work-message:") &&
                    !receipts.has(
                      filter.runForMessageId.replace("owner-work-message:", "server:owner-work:"),
                    ))
                ? []
                : [
                    {
                      threadId,
                      userMessageId: filter.runForMessageId,
                      startedAt: DateTime.makeUnsafe(2),
                    },
                  ],
          attempts: filter?.attemptIds?.includes("replacement" as never)
            ? [{ runId: runOf("message:a"), reason: "steering_restart" }]
            : [],
          messages:
            filter?.delegatedTaskMessagesOnly && finished.has("delegate-notice")
              ? [
                  {
                    id: "delegate-notice",
                    creationSource: "server",
                    delegatedCompletion: { taskIds: ["task-1"] },
                  },
                ]
              : [],
          subagents: [
            ...live.subagents,
            { id: "task-1", status: "running" },
            { id: "task-2", status: "running" },
          ],
          nodes: [
            {
              id: "node:answer",
              threadId,
              runId,
              kind: "assistant_message",
              parentNodeId: "node:root",
            },
          ],
          turnItems: [
            ...live.toolOutputs.map((output) => ({
              type: "dynamic_tool",
              threadId,
              runId,
              status: "completed",
              toolName: "fixture_check",
              output,
            })),
            {
              type: "assistant_message",
              threadId,
              runId,
              nodeId: "node:answer",
              streaming: false,
              status: "completed",
              phase: "final_answer",
              text: live.finalAnswer,
              messageId: "message:answer",
            },
            ...(live.interrupts.has(threadId)
              ? [
                  {
                    type: "run_interrupt_request",
                    threadId,
                    runId: threadId === OWNER ? runOf("message:a") : "run:interrupted",
                    message: live.interrupts.get(threadId),
                  },
                ]
              : []),
          ],
        } as never;
      }),
  });
  const orchestrator = Layer.mock(Orchestrator.OrchestratorV2)({
    restartContinuationPending: () => Effect.succeed(false),
    streamDomainEvents: Stream.unwrap(
      Effect.gen(function* () {
        const subscription = yield* PubSub.subscribe(events);
        yield* Deferred.succeed(subscribed, undefined);
        return Stream.fromSubscription(subscription).pipe(
          Stream.flatMap((entry) =>
            "processed" in entry
              ? Stream.concat(
                  Stream.make(entry.event),
                  // The consumer pulls again after handling the event.
                  Stream.fromEffectDrain(Deferred.succeed(entry.processed, undefined)),
                )
              : Stream.make(entry),
          ),
        );
      }),
    ),
  });
  /**
   * The model-side send: like the real service, it derives stable IDs from `clientRequestId` and
   * admits owner work through the shared seam before delivering.
   */
  const orchestratorService = Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({
    sendToThread: (scope, input) =>
      Effect.gen(function* () {
        const loop = yield* Effect.serviceOption(OwnerWorkLoop.OwnerWorkLoop);
        const messageId = `message:${input.clientRequestId}`;
        const commandId = `command:${input.clientRequestId}`;
        const result = yield* OwnerWorkIngress.withPeerIngress(
          loop,
          {
            senderThreadId: scope.thread?.threadId,
            senderIsDelegate: false,
            ownerWakeRunId: input.ownerWakeRunId,
            target: shells.get(input.threadId)!,
            targetThreadId: input.threadId,
            mode: input.mode ?? "queue",
            commandId,
            messageId,
            message: input.message,
            envelope: {
              projectId: shells.get(input.threadId)!.projectId,
              commandId: CommandId.make(commandId),
              threadId: input.threadId,
              ...(scope.thread ? { senderThreadId: scope.thread.threadId } : {}),
              messageId: MessageId.make(messageId),
              text: input.handoverContext
                ? `${input.message}\n\n${input.handoverContext}`
                : input.message,
              attachments: [],
              mode: "queue",
              createdBy: "agent",
              creationSource: "mcp",
            },
          },
          Effect.suspend(() =>
            gate.value && input.ownerWakeRunId ? gate.value(commandId) : Effect.void,
          ).pipe(
            Effect.andThen(
              Effect.suspend(() => {
                if (interrupting.value && input.ownerWakeRunId) return Effect.interrupt;
                if (failing.value && input.ownerWakeRunId) {
                  return Effect.fail(
                    new OrchestratorMcpFailure({
                      code: "capability_denied",
                      message: "fixture target exceeds the caller's mode",
                    }),
                  );
                }
                if (failing.value) return Effect.die("fixture send failure");
                accepted.push(commandId);
                if (
                  input.threadId === OWNER &&
                  input.mode !== "steer" &&
                  scope.thread?.threadId !== OWNER &&
                  !receipts.has(commandId)
                )
                  live.message = messageId;
                receipts.set(commandId, input.message);
                turns.push(commandId);
                return Effect.succeed({
                  threadId: input.threadId,
                  link: `t3://${input.threadId}`,
                  messageId,
                  runId: RunId.make("run:fixture"),
                  status: "running",
                  delivery: "queued",
                } as never);
              }),
            ),
          ),
        ).pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
          ),
        );
        // Held as owner work: the real service answers with a queued placeholder run.
        return "_tag" in (result as object)
          ? ({
              threadId: input.threadId,
              messageId,
              runId: RunId.make("owner-work:held"),
              status: "queued",
              delivery: "queued",
            } as never)
          : (result as never);
      }),
  });
  return {
    permissions,
    replaceRunMessage: () =>
      Object.assign(finished.get("message:a")!, {
        userMessageId: "replacement-message",
        activeAttemptId: "replacement",
      }),
    finish,
    publishAndDrain,
    shells,
    completedRunHistory,
    live,
    projections,
    receipts,
    sent,
    turns,
    accepted,
    failing,
    interrupting,
    gate,
    events,
    threads,
    orchestrator,
    orchestratorService,
  };
});
type Fixture = Effect.Success<typeof makeFixture>;

const serverLayer = (fixture: Fixture, dbPath: string, loop: "service" | "runtime") => {
  const store = OwnerWorkStore.layer.pipe(
    Layer.provideMerge(SqlitePersistence.layerFromPath(dbPath)),
    Layer.provide(NodeServices.layer),
  );
  const ownerWork = (loop === "runtime" ? OwnerWorkLoop.layer : OwnerWorkLoop.layerService).pipe(
    Layer.provide(
      Layer.mergeAll(
        Scheduler.layer,
        store,
        fixture.threads,
        fixture.orchestrator,
        fixture.projections,
      ),
    ),
  );
  return Layer.mergeAll(
    McpHttpServer.toolkitRegistration(OrchestratorToolkit, OrchestratorHandlers.layer),
    McpHttpServer.toolkitRegistration(OwnerWorkToolkit, OwnerWorkHandlers.layer),
  ).pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(ownerWork),
    Layer.provideMerge(ServerSettingsService.layerTest()),
    Layer.provideMerge(store),
    Layer.provide(
      Layer.mergeAll(
        fixture.threads,
        fixture.orchestratorService,
        Layer.mock(ThreadMetadataMcpService.ThreadMetadataMcpService)({}),
        Layer.mock(RemoteDelegation.RemoteDelegation)({}),
        Layer.mock(PeerForwarding.PeerForwarding)({}),
        Layer.mock(PeerLinkRequests.PeerLinkRequests)({}),
        Layer.mock(PeerLinks.PeerLinks)({}),
        Layer.mock(ThreadHandoff.ThreadHandoff)({}),
        NodeServices.layer,
      ),
    ),
  );
};

const call = (caller: ThreadId, name: string, args: Record<string, unknown> = {}) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((server) => server.callTool({ name, arguments: args })),
    Effect.provideService(Invocation.McpInvocationContext, scopeOf(caller)),
    Effect.provideService(McpSchema.McpServerClient, client),
  );

type WorkList = typeof OwnerWorkToolkit.tools.t3_work_list.successSchema.Type;

const structured = <A = typeof OwnerWorkToolkit.tools.task_completed.successSchema.Type>(
  result: McpSchema.CallToolResult,
) => {
  assert.isNotTrue(result.isError, JSON.stringify(result));
  return result.structuredContent as A;
};
const errorText = (result: McpSchema.CallToolResult) => {
  assert.isTrue(result.isError);
  return JSON.stringify(result.content);
};

const send = (clientRequestId: string, message: string, extra: Record<string, unknown> = {}) =>
  call(PEER, "t3_thread_send", { threadId: OWNER, message, clientRequestId, ...extra });

const item = (clientRequestId: string) => workItemId(OWNER, `message:${clientRequestId}`);
const statusOf = (owner: ThreadId, id: string) =>
  OwnerWorkStore.OwnerWorkStore.pipe(
    Effect.flatMap((store) => store.load(owner)),
    Effect.map((state) => state.items.find((entry) => entry.id === id)?.status),
  );
const ownerDispatches = (fixture: Fixture) =>
  fixture.accepted.filter((id) => id.startsWith("server:owner-work:"));
/** Waits until `ready` holds, re-checked after each committed store change. */
const awaitStore = <E>(ready: Effect.Effect<boolean, E, OwnerWorkStore.OwnerWorkStore>) =>
  Effect.gen(function* () {
    const store = yield* OwnerWorkStore.OwnerWorkStore;
    const changed = yield* store.changes.pipe(
      Stream.filterEffect(() => ready),
      Stream.runHead,
      Effect.forkChild({ startImmediately: true }),
    );
    if (!(yield* ready)) yield* Fiber.join(changed);
    else yield* Fiber.interrupt(changed);
  });
const ownerDispatchesOf = (owner: ThreadId) =>
  OwnerWorkStore.OwnerWorkStore.pipe(
    Effect.flatMap((store) => store.load(owner)),
    Effect.map((state) => state.dispatches),
  );
const awaitSent = (count: number) =>
  awaitStore(
    ownerDispatchesOf(OWNER).pipe(
      Effect.map((all) => all.filter((entry) => entry.status === "sent").length >= count),
    ),
  );
const awaitDispatchSent = (dispatchId: string) =>
  awaitStore(
    ownerDispatchesOf(OWNER).pipe(
      Effect.map((all) => all.some((entry) => entry.id === dispatchId && entry.status === "sent")),
    ),
  );
/** Startup recovery has delivered every reservation `owner` committed before the restart. */
const awaitRecovered = (owner: ThreadId) =>
  awaitStore(
    OwnerWorkStore.OwnerWorkStore.pipe(
      Effect.flatMap((store) => store.pendingDispatches()),
      Effect.map((pending) => !pending.some((dispatch) => dispatch.ownerThreadId === owner)),
    ),
  );
/** Lets forked wakes (recovery, event subscribers) run to completion without a real-clock wait. */
const settle = Effect.yieldNow.pipe(Effect.repeat({ times: 200 }));

/** A composer send with a settled attachment and an explicit model, as the intake admitted it. */
const crashCommand = {
  type: "message.dispatch",
  commandId: "command:crash",
  threadId: OWNER,
  messageId: "message:crash",
  text: "Run the fixture suite",
  attachments: [
    {
      type: "image",
      id: "thread-fixture-owner-0000-attachment",
      name: "trace.png",
      mimeType: "image/png",
      sizeBytes: 4,
    },
  ],
  modelSelection: { instanceId: "codex", model: "gpt-fixture" },
  createdBy: "user",
  creationSource: "web",
  dispatchMode: { type: "queue_after_active" },
};

const withTempDb = <A, E, R>(use: (dbPath: string) => Effect.Effect<A, E, R>) =>
  Effect.acquireUseRelease(
    Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "owner-work-mcp-"))),
    (dir) => use(NodePath.join(dir, "state.sqlite")),
    (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
  );

const subagentDone = (taskId: string, status: string) =>
  ({
    type: "subagent.updated",
    threadId: OWNER,
    payload: { id: taskId, status },
  }) as unknown as OrchestrationV2DomainEvent;

const markSent = (state: OwnerWorkState): OwnerWorkState => ({
  ...state,
  dispatches: state.dispatches.map((dispatch) =>
    dispatch.status === "pending" ? { ...dispatch, status: "sent" as const } : dispatch,
  ),
});
/** A peer assignment whose owner ended three runs without finishing: it escalates. */
const stalledAssignment = (initial: OwnerWorkState): WorkResult => {
  const sender = { threadId: PEER };
  const opened = recordRequest(initial, {
    ownerThreadId: OWNER,
    sourceId: "message:a",
    actor: { kind: "peer", threadId: PEER },
    title: "Task a",
    nextStep: "Do a",
    source: { commandId: "command:a", messageId: "message:a", sender, envelope: "{}" },
  });
  if (!opened.ok) return opened;
  let state = markSent(opened.state);
  const endRun = (runId: string) => {
    const delivery = state.dispatches.at(-1)!;
    const userMessageId =
      delivery.followUp?.messageId ??
      (delivery.kind === "source" ? "message:a" : `owner-work-message:${delivery.id}`);
    return runEnded(state, { dispatchId: delivery.id, runId, userMessageId });
  };
  for (const runId of ["r1", "r2"]) {
    const review = endRun(runId);
    if (!review.ok) return review;
    const fix = continueReviewedWork(markSent(review.state), runId, {
      commandId: `command:fix-${runId}`,
      messageId: `fix-${runId}`,
      sender,
      envelope: "{}",
    });
    if (!fix.ok) return fix;
    state = markSent(fix.state);
  }
  return endRun("r3");
};

describe("delivery loops through owner MCP tools", () => {
  const itemId = item("a");
  const start = (maxRounds?: number) =>
    call(OWNER, "loop_start", maxRounds === undefined ? { itemId } : { itemId, maxRounds });
  const report = (event: Record<string, unknown>) => call(OWNER, "loop_report", { itemId, event });
  const decodeLoop = Schema.decodeUnknownSync(OwnerWorkToolkit.tools.loop_report.successSchema);
  const decodeList = Schema.decodeUnknownSync(OwnerWorkToolkit.tools.t3_work_list.successSchema);
  const ready = { type: "code_ready", sha: "abc" };
  it.live("records only the watched caller run through MCP", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const server = yield* McpServer.McpServer;
          const sql = yield* SqlClient.SqlClient;
          const reportOutcome = (summary: string) =>
            server
              .callTool({ name: "report_outcome", arguments: { status: "done", summary } })
              .pipe(
                Effect.provideService(Invocation.McpInvocationContext, {
                  ...scopeOf(OWNER),
                  outcomeRunId: RunId.make("fixture-run"),
                }),
                Effect.provideService(McpSchema.McpServerClient, client),
              );
          assert.isNotTrue((yield* reportOutcome("verified")).isError);
          assert.isTrue((yield* reportOutcome("two\nlines")).isError);
          assert.deepEqual(yield* sql`SELECT * FROM project_outcome_reports`, [
            { thread_id: OWNER, run_id: "fixture-run", status: "done", summary: "verified" },
          ]);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
      }),
    ),
  );

  it.live.each([false, true])("recovers dispatch-free publishing (startup %s)", (startup) =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          for (const id of ["a", "b", "c", "d"]) structured(yield* send(id, id));
          structured(yield* start());
          structured(yield* report(ready));
          const sql = yield* SqlClient.SqlClient;
          yield* sql`DELETE FROM owner_work_dispatches WHERE item_id = ${itemId}`;
          yield* sql`UPDATE owner_work_items SET source_command_id = NULL WHERE item_id = ${itemId}`;
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        const idle = { ...fixture.shells.get(OWNER)!, activeRunId: null };
        if (startup) fixture.shells.set(OWNER, idle);
        yield* Effect.gen(function* () {
          if (!startup) {
            yield* fixture.finish(OWNER, "older", "completed", { drain: true });
            assert.deepEqual(ownerDispatches(fixture), []);
            fixture.shells.set(OWNER, idle);
            const sql = yield* SqlClient.SqlClient;
            yield* sql`INSERT INTO orchestration_v2_projection_subagents
              (subagent_id,thread_id,parent_node_id,provider,origin,status,updated_at,payload_json)
              VALUES ('delegate',${OWNER},'root','codex','mcp','running','now','{}')`;
            yield* fixture.finish(OWNER, "delegating", "completed", { drain: true });
            assert.deepEqual(ownerDispatches(fixture), []);
            yield* sql`UPDATE orchestration_v2_projection_subagents SET status='completed' WHERE subagent_id='delegate'`;
            yield* sql`INSERT INTO orchestration_v2_projection_runtime_requests
              (runtime_request_id,thread_id,node_id,kind,status,created_at,payload_json)
              VALUES ('approval',${OWNER},'root','approval','pending','now','{}')`;
            yield* fixture.finish(OWNER, "waiting", "completed", { drain: true });
            assert.deepEqual(ownerDispatches(fixture), []);
            yield* sql`UPDATE orchestration_v2_projection_runtime_requests SET status='resolved' WHERE runtime_request_id='approval'`;
            yield* fixture.finish(OWNER, "later", "completed", { drain: true });
          }
          yield* awaitSent(1);
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          for (let i = 0; i < 2; i++) {
            const dispatch = (yield* store.load(OWNER)).dispatches.at(-1)!;
            assert.equal(dispatch.kind, "prompt");
            yield* fixture.finish(OWNER, `owner-work-message:${dispatch.id}`, "completed", {
              drain: true,
            });
          }
          assert.deepEqual(
            (yield* store.load(OWNER)).items.map((entry) => entry.status),
            ["stalled", "active", "ready", "ready"],
          );
          assert.include([...fixture.receipts.values()], "thread.mark-unread");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        const count = fixture.turns.length;
        yield* settle.pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.equal(fixture.turns.length, count);
      }),
    ),
  );

  it.live.each([false, true])(
    "recovers publishing from a delegate notice (restart %s)",
    (restart) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          const prepare = Effect.gen(function* () {
            structured(yield* send("a", "Task A"));
            structured(yield* send("b", "Task B"));
            structured(yield* send("c", "Task C"));
            structured(yield* start());
            structured(yield* report(ready));
            structured(
              yield* call(OWNER, "task_blocked", {
                itemId,
                dependency: { kind: "task", taskId: "task-1" },
              }),
            );
            fixture.live.subagents.push({ id: "task-1", status: "completed" });
            yield* (yield* OwnerWorkStore.OwnerWorkStore).resolveDependency(
              { kind: "task", taskId: "task-1" },
              { kind: "system" },
            );
            yield* fixture.finish(OWNER, "delegate-notice", "completed", { drain: !restart });
            if (!restart) {
              assert.deepEqual(ownerDispatches(fixture), []);
              assert.equal(
                (yield* (yield* OwnerWorkStore.OwnerWorkStore).load(OWNER)).items[0]?.loop
                  ?.ownerProgress?.idleRuns,
                0,
              );
            }
            fixture.shells.set(OWNER, liveThreadShell(OWNER, { activeRunId: null }));
            yield* fixture.finish(OWNER, "unrelated", "completed", { drain: !restart });
          });
          if (restart) yield* prepare.pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
          yield* Effect.gen(function* () {
            if (!restart) yield* prepare;
            yield* awaitSent(3);
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            assert.equal((yield* store.load(OWNER)).items[0]?.loop?.ownerProgress?.idleRuns, 1);
            for (let i = 0; i < 2; i++) {
              const review = fixture.sent.get(
                ownerDispatches(fixture)[i]!,
              ) as ThreadManagementService.ThreadManagementSendInput;
              yield* fixture.finish(PEER, review.messageId, "completed", { drain: true });
            }
            assert.equal(yield* statusOf(OWNER, itemId), "stalled");
            assert.equal(yield* statusOf(OWNER, item("b")), "active");
            assert.equal(yield* statusOf(OWNER, item("c")), "ready");
            assert.equal(fixture.turns.filter((id) => id === "command:b").length, 1);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.effect("parks timed work until its deadline and wakes once after downtime", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          structured(yield* send("a", "Timed work"));
          structured(yield* send("b", "Next work"));
          const block = (dueAt: string) =>
            call(OWNER, "task_blocked", { itemId, dependency: { kind: "time", dueAt } });
          for (const invalid of ["1970-01-01T00:00:00Z", "2099-02-30T00:00Z", "2099-01-01T00:00"]) {
            assert.include(errorText(yield* block(invalid)), "future ISO");
          }
          const result = structured(yield* block("1970-01-01T08:01:00+08:00"));
          assert.equal(result.started?.id, item("b"));
          assert.equal(
            structured<WorkList>(yield* call(OWNER, "t3_work_list")).open[0]?.waitsOn,
            "time:1970-01-01T00:01:00.000Z",
          );
          yield* awaitSent(2);
          structured(
            yield* call(OWNER, "task_completed", {
              itemId: item("b"),
              evidence: "CI green at abc",
            }),
          );
          yield* TestClock.adjust("55 seconds");
          assert.equal(yield* statusOf(OWNER, itemId), "blocked");
          assert.isEmpty(ownerDispatches(fixture));
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        yield* TestClock.adjust("10 seconds");
        yield* Effect.gen(function* () {
          yield* awaitSent(3);
          yield* TestClock.adjust("10 seconds");
          assert.lengthOf(ownerDispatches(fixture), 1);
          assert.equal(
            structured(
              yield* call(OWNER, "task_completed", { itemId, evidence: "CI green at abc" }),
            ).changed.status,
            "completed",
          );
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live(
    "lists and closes a previously stalled item only with owner proof, leaving current work alone",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            yield* store.apply(OWNER, stalledAssignment);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
          yield* Effect.gen(function* () {
            structured(yield* send("b", "New work"));
            const list = structured<WorkList>(yield* call(OWNER, "t3_work_list"));
            assert.equal(list.open.find((row) => row.id === itemId)?.status, "stalled");
            const complete = (thread: ThreadId, evidence: string) =>
              call(thread, "task_completed", { itemId, evidence });
            assert.isTrue((yield* complete(PEER, "CI green at abc")).isError);
            assert.isTrue((yield* complete(OWNER, "unverified")).isError);
            assert.isTrue(
              (yield* call(OWNER, "task_blocked", {
                itemId,
                dependency: { kind: "user", reason: "resume" },
              })).isError,
            );
            assert.equal(
              structured(yield* complete(OWNER, "CI green at abc")).changed.status,
              "completed",
            );
            assert.equal(yield* statusOf(OWNER, item("b")), "active");
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live("settles a blocked read-only claim after restart", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Audit changes");
          structured(
            yield* call(OWNER, "task_blocked", {
              itemId: item("a"),
              dependency: { kind: "user", reason: "Confirm scope" },
            }),
          );
          const pending = structured(
            yield* call(OWNER, "task_completed", {
              itemId: item("a"),
              readOnly: true,
              evidence: "Audit complete",
            }),
          );
          assert.equal(pending.changed.status, "blocked");
          fixture.live.finalAnswer = "Audit complete";
          fixture.live.runStatuses.set("run:message:a", "completed");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        yield* Effect.gen(function* () {
          yield* awaitStore(
            statusOf(OWNER, item("a")).pipe(Effect.map((status) => status === "completed")),
          );
          assert.equal(yield* statusOf(OWNER, item("a")), "completed");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("completes blocked work while the tracked follow-up stays active", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Audit changes");
          structured(
            yield* call(OWNER, "task_blocked", {
              itemId: item("a"),
              dependency: { kind: "user", reason: "Confirm scope" },
            }),
          );
          yield* send("b", "Access is back. Finish the earlier task.");
          yield* awaitSent(2);
          const complete = () =>
            call(OWNER, "task_completed", { itemId: item("a"), evidence: "CI green at abc" });
          assert.equal(structured(yield* complete()).changed.status, "completed");
          assert.equal(yield* statusOf(OWNER, item("b")), "active");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("parks a user step across restart without holding the queue", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          structured(yield* send("a", "Task A"));
          structured(yield* send("b", "Task B"));
          const block = (reason: string) =>
            call(OWNER, "task_blocked", { itemId, dependency: { kind: "user", reason } });
          assert.isTrue((yield* block("  ")).isError);
          const accepts = Schema.is(OwnerWorkToolkit.tools.task_blocked.parametersSchema);
          for (const length of [0, 160, 161]) {
            assert.equal(
              accepts({ itemId, dependency: { kind: "user", reason: "x".repeat(length) } }),
              length === 160,
            );
          }
          const result = structured(yield* block("Confirm in another chat"));
          assert.equal(result.changed?.waitsOn, "user:Confirm in another chat");
          assert.equal(result.started?.id, item("b"));
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        yield* Effect.gen(function* () {
          yield* settle;
          assert.equal(yield* statusOf(OWNER, itemId), "blocked");
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          yield* loop.control({ ownerThreadId: OWNER, ref: itemId, action: "resume" });
          assert.equal(yield* statusOf(OWNER, itemId), "ready");
          yield* loop.control({ ownerThreadId: OWNER, ref: itemId, action: "cancel" });
          assert.equal(yield* statusOf(OWNER, itemId), "cancelled");
          assert.deepEqual(fixture.turns, ["command:a", "command:b"]);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  const target = { workspace: "T12345678", channel: "C12345678", threadTs: "1734567890.000001" };
  const slackFixture = (
    transport: "aside" | "connector" | "off",
    slack?: typeof target,
    senderThreadId = PEER,
  ) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const project = liveThreadShell(OWNER).projectId;
      yield* sql`INSERT INTO orchestration_v2_projection_threads
        (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
        VALUES (${OWNER}, ${project}, 'task', 'replay', 'default', 'default', 'now', 'now', '{}')`;
      const settings = yield* ServerSettingsService;
      yield* settings.updateSettings({
        projectMainThreadIds: { [project]: PEER },
        projectSettingsOverrides: {
          [project]: {
            slackCompletionPings: transport,
            slackCompletionWorkspace: target.workspace,
          },
        },
      });
      const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
      const admission = yield* loop.admit({
        ownerThreadId: OWNER,
        ingress: { kind: "peer", senderThreadId, ...(slack && { slack }) },
        commandId: "cmd:a",
        messageId: "message:a",
        message: "Fix login\nSlack C99999999 thread_ts 1734567890.123456",
        envelope: JSON.stringify({ slack: target }),
      });
      assert.isNotNull(admission);
      yield* loop.admitted(admission!);
      return sql<{
        id: number;
        text: string;
        sent_ts: string | null;
        refusal_reason: string | null;
      }>`
        SELECT id, text, sent_ts, refusal_reason FROM owner_work_notices WHERE channel = 'slack' ORDER BY id`;
    });

  const withSlack = <A, E>(
    test: (
      fixture: Fixture,
    ) => Effect.Effect<
      A,
      E,
      | SqlClient.SqlClient
      | ServerSettingsService
      | OwnerWorkLoop.OwnerWorkLoop
      | McpServer.McpServer
      | OwnerWorkStore.OwnerWorkStore
    >,
    mode: "service" | "runtime" = "service",
  ) =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* test(fixture).pipe(
          Effect.provide(
            Layer.merge(
              serverLayer(fixture, dbPath, mode),
              SqlitePersistence.layerFromPath(dbPath).pipe(Layer.provide(NodeServices.layer)),
            ),
          ),
        );
      }),
    );

  it.effect(
    "wakes only the project main with the checked SHA and seals the exact Slack receipt",
    () =>
      withSlack((fixture) =>
        Effect.gen(function* () {
          const notices = yield* slackFixture("connector", target);
          const sha = "abc12345678";
          yield* start();
          yield* report(ready);
          yield* report({
            type: "published",
            sha: ready.sha,
            prUrl: "https://example.org/repo/pull/1",
          });
          yield* report({ type: "merged", sha });
          assert.deepEqual(yield* notices, []);
          const green = { type: "ci", sha, status: "passed" };
          yield* report(green);
          const [notice] = yield* notices;
          if (!notice) throw new Error("Missing completion notice");
          const noticeId = notice.id;
          const key = `server:owner-work:slack:${noticeId}`;
          assert.equal(notice.text, "done: Fix login pushed abc1234, CI green");
          assert.include(fixture.sent.get(key), {
            threadId: PEER,
            mode: "queue",
            createdBy: "system",
          });
          for (const part of [
            target.channel,
            target.threadTs,
            "connector",
            notice.text,
            "notice_refused",
            "notice_delivered",
          ]) {
            assert.include(fixture.receipts.get(key), part);
          }
          const ts = "1734567891.000009";
          const receipt = (caller: ThreadId, value: string) =>
            call(caller, "notice_delivered", { noticeId, ts: value });
          assert.include(errorText(yield* receipt(CHILD, ts)), "reports through its parent");
          for (const result of [
            yield* receipt(OWNER, ts),
            yield* receipt(PEER, ""),
            yield* receipt(PEER, "unknown"),
          ]) {
            assert.deepEqual(result.structuredContent, { recorded: false });
          }
          assert.isNull((yield* notices)[0]!.sent_ts);
          for (let i = 0; i < 2; i++) {
            assert.deepEqual((yield* receipt(PEER, ts)).structuredContent, { recorded: true });
            yield* report(green);
          }
          assert.deepEqual((yield* receipt(PEER, "1734567892.000003")).structuredContent, {
            recorded: false,
          });
          assert.deepEqual(yield* notices, [{ ...notice, sent_ts: ts }]);
          assert.deepEqual(yield* (yield* OwnerWorkStore.OwnerWorkStore).pendingSlack(), []);
          assert.deepEqual(ownerDispatches(fixture), [key]);
        }),
      ),
  );

  it.effect("refuses an ambiguous Aside target permanently and deduplicates repeated blocks", () =>
    withSlack((fixture) =>
      Effect.gen(function* () {
        const notices = yield* slackFixture("aside", target);
        const dependency = { kind: "approval", requestId: "request-1" } as const;
        const block = call(OWNER, "task_blocked", { itemId, dependency });
        structured(yield* block);
        const [notice] = yield* notices;
        if (!notice) throw new Error("Missing blocked notice");
        const noticeId = notice.id;
        const key = `server:owner-work:slack:${noticeId}`;
        assert.equal(notice.text, "blocked on Fix login: need approval");
        assert.include(fixture.receipts.get(key), "direct Aside");
        const reason = "ambiguous recipient";
        assert.deepEqual(
          (yield* call(PEER, "notice_refused", { noticeId, reason })).structuredContent,
          { recorded: true },
        );
        assert.deepEqual(
          (yield* call(PEER, "notice_delivered", { noticeId, ts: "1734567891.000123" }))
            .structuredContent,
          { recorded: false },
        );
        const store = yield* OwnerWorkStore.OwnerWorkStore;
        yield* store.resolveDependency(dependency, { kind: "system" });
        structured(yield* block);
        assert.deepEqual(yield* notices, [{ ...notice, refusal_reason: reason, sent_ts: null }]);
        assert.deepEqual(ownerDispatches(fixture), [key]);
      }),
    ),
  );

  it.live("recovers a pending wake once when the project main returns", () =>
    withSlack(
      (fixture) =>
        Effect.gen(function* () {
          const notices = yield* slackFixture("aside", target);
          const shell = liveThreadShell(PEER);
          fixture.shells.set(PEER, { ...shell, archivedAt: shell.createdAt });
          structured(
            yield* call(OWNER, "task_blocked", {
              itemId,
              dependency: { kind: "approval", requestId: "a" },
            }),
          );
          assert.deepEqual(ownerDispatches(fixture), []);
          const noticeId = (yield* notices)[0]!.id;
          fixture.shells.set(PEER, shell);
          const unarchive = fixture.publishAndDrain({
            type: "thread.unarchived",
            threadId: PEER,
          } as OrchestrationV2DomainEvent);
          yield* unarchive;
          yield* unarchive;
          assert.isNull((yield* notices)[0]!.sent_ts);
          const ts = "1734567891.000010";
          assert.deepEqual(
            (yield* call(PEER, "notice_delivered", { noticeId, ts })).structuredContent,
            { recorded: true },
          );
          yield* unarchive;
          assert.deepEqual(ownerDispatches(fixture), [`server:owner-work:slack:${noticeId}`]);
        }),
      "runtime",
    ),
  );

  it.effect("escalates to Slack only after the retry budget is spent", () =>
    withSlack(() =>
      Effect.gen(function* () {
        const notices = yield* slackFixture("connector", target);
        yield* start(1);
        for (const sha of ["abc1234", "def5678"]) {
          yield* report({ type: "code_ready", sha });
          yield* report({ type: "published", sha, prUrl: "https://example.org/repo/pull/1" });
          yield* report({ type: "merged", sha });
          assert.deepEqual(yield* notices, []);
          yield* report({ type: "ci", sha, status: "failed" });
        }
        assert.deepEqual(
          (yield* notices).map((row) => row.text),
          ["blocked on Fix login: need your help"],
        );
      }),
    ),
  );

  it.effect.each([
    ["off", target],
    ["connector", undefined],
    ["connector", { ...target, workspace: "TOTHER" }],
    ["aside", { ...target, threadTs: "" }],
    ["connector", { ...target, channel: "" }],
  ] as const)("ignores disabled or untrusted Slack destinations (%s, %j)", ([transport, slack]) =>
    withSlack((fixture) =>
      Effect.gen(function* () {
        const notices = yield* slackFixture(transport, slack);
        structured(
          yield* call(OWNER, "task_blocked", {
            itemId,
            dependency: { kind: "approval", requestId: "a" },
          }),
        );
        assert.deepEqual(yield* notices, []);
        assert.deepEqual(ownerDispatches(fixture), []);
      }),
    ),
  );

  it.effect("drops an origin supplied by an untrusted task chat", () =>
    withSlack(() =>
      Effect.gen(function* () {
        const notices = yield* slackFixture("connector", target, OWNER);
        structured(
          yield* call(OWNER, "task_blocked", {
            itemId,
            dependency: { kind: "approval", requestId: "a" },
          }),
        );
        assert.deepEqual(yield* notices, []);
        const state = yield* (yield* OwnerWorkStore.OwnerWorkStore).load(OWNER);
        assert.isUndefined(state.items[0]?.source?.slack);
      }),
    ),
  );

  it.live(
    "tracks verified delegate pushes and CI across restart without owner dispatch or turns",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const cwd = NodePath.dirname(dbPath);
          const git = (...args: string[]) =>
            NodeChildProcess.execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
          git("init", "--bare", "remote.git");
          git("init", "-b", "main");
          git("remote", "add", "origin", NodePath.join(cwd, "remote.git"));
          const commit = () => {
            git(
              "-c",
              "user.name=fixture",
              "-c",
              "user.email=test@example.org",
              "commit",
              "--allow-empty",
              "-m",
              "fixture",
            );
            return git("rev-parse", "HEAD");
          };
          const base = commit();
          git("push", "-q", "origin", "main");
          const first = commit();
          const absent = "f".repeat(40);
          const middle = commit();
          const unrelated = "d".repeat(40);
          const transient = "e".repeat(40);
          let attempts = 0;
          let merge = "";
          let status: "failed" | "passed" | "none" | "pending" = "failed";
          const fixture = yield* makeFixture;
          const run = (restart: boolean) =>
            Effect.gen(function* () {
              const store = yield* OwnerWorkStore.OwnerWorkStore;
              const sql = yield* SqlClient.SqlClient;
              const project = liveThreadShell(OWNER).projectId;
              const wait = (id: string, state: string) =>
                store.watchRoadmap.pipe(
                  Stream.filterEffect(() =>
                    store.listRoadmap().pipe(
                      Effect.map((rows) => {
                        const loop = rows.find((r) => r.id === id)?.loop;
                        return (loop?.ciObservation ?? loop?.ci?.status) === state;
                      }),
                    ),
                  ),
                  Stream.runHead,
                );
              const submit = Effect.fn(function* (id: string, sha: string) {
                yield* sql`INSERT OR REPLACE INTO orchestration_v2_projection_subagents(subagent_id,thread_id,parent_node_id,provider,origin,status,updated_at,payload_json) VALUES(${id},${OWNER},'node','replay','test','completed',${sha},${JSON.stringify({ result: sha })})`;
                yield* store.delegate(OWNER, id, [], {
                  title: id,
                  event: { type: "start", deliveryMode: "direct" },
                });
                yield* store.refreshDelegate(OWNER, id);
              });
              if (!restart) {
                yield* sql`INSERT INTO projection_projects(project_id,title,workspace_root,scripts_json,created_at,updated_at) VALUES(${project},'fixture',${cwd},'[]','now','now')`;
                yield* sql`INSERT INTO orchestration_v2_projection_threads(thread_id,project_id,title,default_provider,runtime_mode,interaction_mode,created_at,updated_at,payload_json) VALUES(${OWNER},${project},'fixture','replay','default','default','now','now','{}')`;
                for (const id of [
                  "absent",
                  "fix",
                  "none",
                  "restart",
                  "old",
                  "ambiguous",
                  "forward",
                  "reverse",
                  "pr",
                  "retry",
                ]) {
                  yield* store.delegate(OWNER, id, [], {
                    title: id,
                    event: { type: "start", deliveryMode: id === "pr" ? "pr" : "direct" },
                  });
                }
                git("push", "-q", "origin", first + ":main");
                yield* submit("old", base);
                yield* submit("absent", absent);
                yield* submit("fix", base + " " + first);
                yield* wait("fix", "failed");
                const fix = commit();
                git("push", "-q", "origin", "main");
                status = "passed";
                yield* submit("fix", fix);
                yield* wait("fix", "passed");
                const done = (yield* store.listRoadmap()).find((r) => r.id === "fix");
                assert.equal(done?.loop?.publishedSha, fix);
                assert.equal(done?.loop?.stage, "done");
                const stale = yield* store.delegate(OWNER, "fix", undefined, undefined, {
                  type: "ci",
                  sha: first,
                  status: "passed",
                });
                assert.deepEqual(stale, { ok: false, reason: "stale_sha" });
                status = "none";
                yield* submit("ambiguous", first + " " + unrelated + " " + fix);
                merge = fix;
                for (const [id, commits] of [
                  ["forward", [first, middle, fix]],
                  ["reverse", [fix, first, middle]],
                  ["pr", [middle, first]],
                ] as const) {
                  yield* submit(id, commits.join(" "));
                  yield* wait(id, "none");
                  assert.equal(
                    (yield* store.listRoadmap()).find((r) => r.id === id)?.loop?.publishedSha,
                    fix,
                  );
                }
                yield* submit("retry", transient);
                yield* wait("retry", "none");
                assert.equal(attempts, 2);
                yield* submit(
                  "none",
                  JSON.stringify({
                    status: "completed",
                    commitShas: [fix],
                    issueUrls: [],
                    prUrls: [],
                    blockers: [],
                    links: [],
                    summary: first,
                  }),
                );
                yield* wait("none", "none");
                const noChecks = () =>
                  store
                    .listRoadmap()
                    .pipe(Effect.map((rows) => rows.find((row) => row.id === "none")?.loop));
                assert.isUndefined((yield* noChecks())?.noCiConfirmed);
                yield* sql`UPDATE roadmap_delegates SET loop_json=json_set(loop_json,'$.pollCount',24) WHERE item_id='none'`;
                const final = yield* noChecks();
                assert.equal(final?.noCiConfirmed, true);
                assert.equal(final?.ci, null);
                status = "pending";
                yield* submit("restart", fix);
                yield* wait("restart", "pending");
                for (const id of ["old", "ambiguous"])
                  assert.equal(
                    (yield* store.listRoadmap()).find((r) => r.id === id)?.loop?.stage,
                    "coding",
                  );
                assert.equal(
                  (yield* store.listRoadmap()).find((r) => r.id === "absent")?.loop?.stage,
                  "coding",
                );
                yield* sql`UPDATE roadmap_delegates SET loop_json=json_set(loop_json,'$.pollAfter',0) WHERE item_id='restart'`;
              } else {
                yield* wait("restart", "passed");
                assert.equal(
                  (yield* store.listRoadmap()).find((r) => r.id === "restart")?.loop?.stage,
                  "done",
                );
              }
              assert.deepEqual(yield* store.load(OWNER), { items: [], dispatches: [] });
              assert.deepEqual(fixture.turns, []);
            }).pipe(
              Effect.provide(serverLayer(fixture, dbPath, "runtime")),
              Effect.provideService(DeliveryProbe, async (root, sha, mode, _signal, ancestor) => {
                assert.equal(root, cwd);
                if (mode === "ci") return { status, url: "https://example.org/check" };
                if (sha === transient && ++attempts === 1) throw new Error("rate limited");
                if (mode === "pr")
                  return { published: merge, prUrl: "https://example.org/pull/1", distance: 3 };
                if (mode === "ancestry" && (ancestor === unrelated || sha === unrelated))
                  return null;
                if (sha === unrelated || sha === transient)
                  return { published: sha, prUrl: undefined, distance: 2 };
                if (
                  !git("rev-list", "origin/main").split("\n").includes(sha) ||
                  !git("rev-list", sha)
                    .split("\n")
                    .includes(ancestor ?? "")
                )
                  return null;
                return {
                  published: sha,
                  prUrl: undefined,
                  distance: Number(git("rev-list", "--count", base + ".." + sha)),
                };
              }),
            );
          yield* run(false);
          status = "passed";
          yield* run(true);
        }),
      ),
  );
  it.effect("tracks delegated deliveries without wakes or queue reservations", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const project = liveThreadShell(OWNER).projectId;
          yield* (yield* ServerSettingsService).updateSettings({
            projectMainThreadIds: { [project]: OWNER },
            projectSettingsOverrides: { [project]: { deliveryMode: "direct" } },
          });
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          yield* loop.registerDelegate(OWNER, "one", "Build");
          yield* loop.registerDelegate(OWNER, "two", "Publish", ["one"]);
          yield* loop.registerDelegate(OWNER, "two", "Replay", []);
          const edit = (dependsOn: string[]) =>
            call(OWNER, "loop_start", { itemId: "one", dependsOn });
          for (const id of ["two", "one", "missing"]) assert.isTrue((yield* edit([id])).isError);
          const rows = yield* store.listRoadmap();
          assert.lengthOf(rows, 2);
          assert.deepEqual(rows.find((row) => row.id === "two")?.dependsOn, ["one"]);
          structured(yield* call(OWNER, "loop_start", { itemId: "two", dependsOn: [] }));
          structured(yield* edit(["two"]));
          const step = (event: Record<string, unknown>) =>
            call(OWNER, "loop_report", { itemId: "one", event });
          structured(yield* step(ready));
          structured(yield* step({ type: "published", sha: "abc" }));
          assert.isTrue((yield* step({ type: "ci", sha: "old", status: "passed" })).isError);
          structured(yield* step({ type: "ci", sha: "abc", status: "passed" }));
          const done = (yield* store.listRoadmap()).find((row) => row.id === "one");
          assert.equal(done?.status, "completed");
          assert.deepEqual(Object.keys(done?.stageTimestamps ?? {}), [
            "coding",
            "publishing",
            "ci",
            "done",
          ]);
          assert.deepEqual(yield* store.load(OWNER), { items: [], dispatches: [] });
          structured(yield* send("a", "Task A"));
          assert.equal((yield* store.load(OWNER)).items[0]?.status, "active");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
      }),
    ),
  );
  it.effect("only accepts the owning thread and excludes user controls from reports", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          for (const name of ["loop_start", "loop_report"]) {
            const args = name === "loop_start" ? { itemId } : { itemId, event: ready };
            assert.include(errorText(yield* call(PEER, name, args)), "No such work item");
            assert.include(errorText(yield* call(CHILD, name, args)), "reports through its parent");
          }
          const accepts = Schema.is(OwnerWorkToolkit.tools.loop_report.parametersSchema);
          assert.isTrue(accepts({ itemId, event: ready }));
          for (const type of ["resume", "cancel", "start"]) {
            assert.isFalse(accepts({ itemId, event: { type, sha: "abc" } }));
          }
          const listed = decodeList((yield* call(OWNER, "t3_work_list")).structuredContent);
          assert.notProperty(listed.open[0], "loop");
          assert.include(errorText(yield* report(ready)), "loop_start");
          yield* (yield* OwnerWorkLoop.OwnerWorkLoop).control({
            ownerThreadId: OWNER,
            ref: itemId,
            action: "cancel",
          });
          assert.include(errorText(yield* start()), "active item");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
      }),
    ),
  );

  it.effect("replays delivery reports and lists only the compact next step", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          const initial = decodeLoop((yield* start()).structuredContent);
          assert.deepStrictEqual(initial, {
            stage: "coding",
            deliveryMode: "pr",
            publishedSha: null,
            round: 0,
            fixRounds: 0,
            maxRounds: 3,
            headSha: null,
            requiredStep: initial.requiredStep,
          });
          assert.deepStrictEqual((yield* start(3)).structuredContent, initial);
          const result = decodeLoop((yield* report(ready)).structuredContent);
          assert.strictEqual(result.round, 1);
          assert.strictEqual(result.headSha, ready.sha);
          assert.deepStrictEqual((yield* report(ready)).structuredContent, result);
          const listed = decodeList((yield* call(OWNER, "t3_work_list")).structuredContent);
          assert.deepStrictEqual(listed.open[0]?.loop, {
            stage: result.stage,
            deliveryMode: "pr",
            publishedSha: null,
            round: 1,
            headSha: ready.sha,
            requiredStep: result.requiredStep,
          });
          const compact = yield* call(OWNER, "t3_work_list", { compact: true });
          assert.deepStrictEqual(
            decodeList(compact.structuredContent).open[0]?.loop,
            listed.open[0]?.loop,
          );

          const service = yield* OwnerWorkLoop.OwnerWorkLoop;
          const current = (yield* service.list(OWNER)).items[0]!.loop!;
          for (const [event, stage] of [
            [{ type: "published", sha: "abc" }, "ci"],
            [{ type: "ci", sha: "abc", status: "passed" }, "done"],
            [{ type: "ci", sha: "abc", status: "failed", url: "https://ci.test/1" }, "coding"],
          ] as const) {
            const response = yield* report(event).pipe(
              Effect.provideService(OwnerWorkLoop.OwnerWorkLoop, {
                ...service,
                reportLoop: (input) => {
                  assert.deepStrictEqual(input, { callerThreadId: OWNER, itemId, event });
                  return Effect.succeed({
                    ok: true,
                    duplicate: false,
                    loop: { ...current, stage },
                    requiredStep: "Next action",
                  });
                },
              }),
            );
            const decoded = decodeLoop(response.structuredContent);
            assert.strictEqual(decoded.stage, stage);
            assert.strictEqual(decoded.requiredStep, "Next action");
          }
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
      }),
    ),
  );

  it.effect("waits for a PR merge and checks the SHA on main through the owner tools", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          yield* start();
          yield* report(ready);
          const published = { type: "published", sha: ready.sha };
          const merged = { type: "merged", sha: "main-sha" };
          const prUrl = "https://example.org/repo/pull/1";
          assert.include(errorText(yield* report(published)), "with prUrl");
          assert.include(errorText(yield* report(merged)), "before reporting merged");
          const waiting = decodeLoop((yield* report({ ...published, prUrl })).structuredContent);
          assert.include(waiting, { deliveryMode: "pr", stage: "publishing", prUrl });
          const listed = decodeList((yield* call(OWNER, "t3_work_list")).structuredContent);
          assert.include(listed.open[0]?.loop, { deliveryMode: "pr", prUrl });
          const ci = decodeLoop((yield* report(merged)).structuredContent);
          assert.include(ci, { stage: "ci", publishedSha: merged.sha });
          const passed = { type: "ci", sha: ready.sha, status: "passed" };
          assert.include(errorText(yield* report(passed)), "SHA on main");
          const done = yield* report({ ...passed, sha: merged.sha });
          assert.equal(decodeLoop(done.structuredContent).stage, "done");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
      }),
    ),
  );

  it.live("pins direct delivery to the owner's project at start and rejects PR reports", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const settings = yield* ServerSettingsService;
          const project = fixture.shells.get(OWNER)!.projectId;
          yield* settings.updateSettings({
            projectSettingsOverrides: { [project]: { deliveryMode: "direct" } },
          });
          yield* send("a", "Task A");
          assert.equal(decodeLoop((yield* start()).structuredContent).deliveryMode, "direct");
          yield* settings.updateSettings({ projectSettingsOverrides: { [project]: null } });
          assert.equal(decodeLoop((yield* start()).structuredContent).deliveryMode, "direct");
          yield* report(ready);
          const published = { type: "published", sha: ready.sha };
          assert.include(
            errorText(yield* report({ ...published, prUrl: "https://example.org/repo/pull/1" })),
            "without prUrl",
          );
          assert.include(errorText(yield* report({ type: "merged", sha: "x" })), "skips merged");
          const ci = decodeLoop((yield* report(published)).structuredContent);
          assert.include(ci, { stage: "ci", publishedSha: ready.sha, deliveryMode: "direct" });
          const done = yield* report({ type: "ci", sha: ready.sha, status: "passed" });
          assert.equal(decodeLoop(done.structuredContent).stage, "done");
          yield* fixture.finish(OWNER, "message:a", "completed", { drain: true });
          const state = yield* (yield* OwnerWorkStore.OwnerWorkStore).load(OWNER);
          assert.equal(state.items[0]?.status, "completed");
          assert.include(state.items[0]?.evidence ?? "", ready.sha);
          assert.deepEqual(ownerDispatches(fixture), []);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.effect("explains rejected reports and preserves an unreadable loop", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          for (const limit of [-1, 1.5]) {
            assert.include(errorText(yield* start(limit)), "non-negative safe integer");
          }
          assert.strictEqual(decodeLoop((yield* start(0)).structuredContent).maxRounds, 0);
          assert.include(errorText(yield* start(1)), "Omit maxRounds");
          assert.include(errorText(yield* report({ ...ready, sha: " " })), "nonblank commit SHA");
          yield* report(ready);
          for (const [event, message] of [
            [{ type: "ci", sha: "abc", status: "passed" }, "required step"],
            [{ type: "ci", sha: "def", status: "passed" }, "current head SHA"],
          ] as const) {
            assert.include(errorText(yield* report(event)), message);
          }
          const sql = yield* SqlClient.SqlClient;
          yield* sql`UPDATE owner_work_loops SET loop_json = '{}' WHERE item_id = ${itemId}`;
          assert.include(errorText(yield* start()), "recover it");
          assert.include(errorText(yield* report(ready)), "recover it");
          const listed = decodeList((yield* call(OWNER, "t3_work_list")).structuredContent);
          assert.deepStrictEqual(listed.open[0]?.loop, { unreadable: true });
        }).pipe(
          Effect.provide(
            Layer.merge(
              serverLayer(fixture, dbPath, "service"),
              SqlitePersistence.layerFromPath(dbPath).pipe(Layer.provide(NodeServices.layer)),
            ),
          ),
        );
      }),
    ),
  );

  it.effect("shows the required step when an open loop prevents completion", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          const blocked = {
            ok: false,
            reason: "loop_open",
            requiredStep: "Publish the current SHA.",
          };
          const result = yield* call(OWNER, "task_completed", { itemId, evidence: "done" }).pipe(
            Effect.provideService(OwnerWorkLoop.OwnerWorkLoop, {
              ...loop,
              complete: () => Effect.succeed(blocked as unknown as WorkResult),
            }),
          );
          assert.include(
            errorText(result),
            "Delivery loop is not done. Next: Publish the current SHA.",
          );
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
      }),
    ),
  );
});

describe("owner work through MCP ingress and dispatch", () => {
  it.live(
    "an unrelated newer run cannot erase a settled delivery or its outstanding review across restart",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            structured(yield* send("a", "Fix A"));
            yield* fixture.finish(OWNER, "message:a");
            yield* fixture.finish(OWNER, "unrelated");
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
          yield* awaitSent(2).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          const review = fixture.sent.get(
            ownerDispatches(fixture)[0]!,
          ) as ThreadManagementService.ThreadManagementSendInput;
          yield* fixture.finish(PEER, review.messageId);
          yield* fixture.finish(PEER, "second-review");
          yield* awaitSent(3).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          assert.lengthOf(ownerDispatches(fixture), 2);
        }),
      ),
  );

  it.live.each(["live", "startup", "idle", "restart"])(
    "releases waiting messages after an agent interrupt (%s)",
    (mode) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          const prepare = Effect.gen(function* () {
            structured(yield* send("a", "Fix A"));
            structured(yield* send("b", "Fix B"));
            fixture.shells.set(OWNER, liveThreadShell(OWNER, { activeRunId: null }));
            fixture.live.interrupts.set(
              OWNER,
              mode === "restart" ? "Stopped to send a new message" : "Stopped by an agent",
            );
            yield* fixture.finish(OWNER, "message:a", "interrupted", {
              drain: mode === "live" || mode === "restart",
            });
            if (mode === "idle") {
              const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
              assert.isTrue(yield* loop.parkInterrupted(OWNER));
              assert.isFalse(yield* loop.parkInterrupted(OWNER));
            }
          });
          const runtime = () => serverLayer(fixture, dbPath, "runtime");
          yield* prepare.pipe(
            Effect.provide(
              mode === "startup" || mode === "idle"
                ? serverLayer(fixture, dbPath, "service")
                : runtime(),
            ),
          );
          yield* Effect.gen(function* () {
            yield* awaitSent(2);
            assert.equal(yield* statusOf(OWNER, item("a")), "paused");
            assert.equal(yield* statusOf(OWNER, item("b")), "active");
            structured(yield* send("c", "Fix C"));
            assert.equal(yield* statusOf(OWNER, item("c")), "ready");
            assert.deepEqual(fixture.turns, ["command:a", "command:b"]);
          }).pipe(Effect.provide(runtime()));
        }),
      ),
  );

  it.live("parks a replaced message when a restart keeps the run ID", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          structured(yield* send("a", "Fix A"));
          yield* fixture.finish(OWNER, "message:a");
          fixture.replaceRunMessage();
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        yield* Effect.gen(function* () {
          yield* awaitStore(
            statusOf(OWNER, item("a")).pipe(Effect.map((status) => status === "paused")),
          );
          assert.equal(yield* statusOf(OWNER, item("a")), "paused");
          structured(yield* send("b", "Fix B"));
          assert.deepEqual(fixture.turns, ["command:a", "command:b"]);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("a rejected follow-up restores the outstanding review and cannot replay at startup", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        const wake = { ownerWakeRunId: "run:message:a", mode: "queue" };
        yield* Effect.gen(function* () {
          yield* send("a", "Fix A");
          yield* fixture.finish(OWNER, "message:a");
          yield* awaitSent(2);
          fixture.failing.value = true;
          assert.include(
            errorText(yield* send("rejected", "Fix A now", wake)),
            "exceeds the caller's mode",
          );
          fixture.failing.value = false;
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          assert.deepStrictEqual(yield* store.pendingDispatches(), []);
          assert.strictEqual((yield* store.load(OWNER)).items[0]?.revision, 1);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        yield* Effect.gen(function* () {
          yield* settle;
          assert.isFalse(fixture.receipts.has("command:rejected"));
          structured(yield* send("retry", "Apply A", wake));
          assert.strictEqual(fixture.live.message, "message:retry");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live.each([false, true])(
    "settles an interrupted follow-up by its receipt without a restart (applied %s)",
    (applied) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          const wake = { ownerWakeRunId: "run:message:a", mode: "queue" };
          yield* Effect.gen(function* () {
            yield* send("a", "Fix A");
            yield* fixture.finish(OWNER, "message:a");
            yield* awaitSent(2);
            fixture.interrupting.value = true;
            if (applied) fixture.receipts.set("command:cut", "Fix A now");
            yield* Effect.exit(send("cut", "Fix A now", wake));
            fixture.interrupting.value = false;
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            assert.deepStrictEqual(yield* store.pendingDispatches(), []);
            assert.strictEqual((yield* store.load(OWNER)).items[0]?.revision, applied ? 2 : 1);
            if (!applied) {
              structured(yield* send("retry", "Apply A", wake));
              assert.strictEqual(fixture.live.message, "message:retry");
            }
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live.each([false, true])(
    "reconciles an unacknowledged follow-up only by its receipt (applied %s)",
    (applied) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            yield* send("a", "Fix A");
            yield* fixture.finish(OWNER, "message:a");
            yield* awaitSent(2);
            const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
            const envelope = {
              commandId: "cmd:lost",
              messageId: "msg:lost",
              threadId: OWNER,
              senderThreadId: PEER,
              createdBy: "agent",
              text: "fix",
              mode: "queue",
            };
            yield* loop.continueAssignment({
              ownerThreadId: OWNER,
              wakeRunId: "run:message:a",
              source: {
                commandId: envelope.commandId,
                messageId: envelope.messageId,
                sender: { threadId: PEER },
                envelope: JSON.stringify(envelope),
              },
            });
            if (applied) fixture.receipts.set(envelope.commandId, "fix");
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          fixture.shells.set(OWNER, liveThreadShell(OWNER, { runtimeMode: "full-access" }));
          yield* Effect.gen(function* () {
            yield* settle;
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            assert.deepStrictEqual(yield* store.pendingDispatches(), []);
            assert.isFalse(fixture.accepted.includes("cmd:lost"));
            assert.strictEqual((yield* store.load(OWNER)).items[0]?.revision, applied ? 2 : 1);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live("rechecks a parked permission after restart without treating a denial as approval", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        fixture.permissions.set("grant-a", { kind: "permission", status: "pending" });
        yield* Effect.gen(function* () {
          yield* send("a", "Check the protected fixture");
          structured(
            yield* call(OWNER, "task_blocked", {
              itemId: item("a"),
              dependency: { kind: "access", ref: "grant-a" },
            }),
          );
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        fixture.permissions.set("grant-a", {
          kind: "permission",
          status: "resolved",
          decision: "decline",
        });
        yield* settle.pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.deepStrictEqual(ownerDispatches(fixture), []);
        fixture.permissions.set("grant-a", {
          kind: "permission",
          status: "resolved",
          decision: "acceptForSession",
        });
        yield* awaitSent(2).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.lengthOf(ownerDispatches(fixture), 1);
      }),
    ),
  );

  it.live("an access wait wakes only on the owner's exact granted permission", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Check the protected fixture");
          const block = () =>
            call(OWNER, "task_blocked", {
              itemId: item("a"),
              dependency: { kind: "access", ref: "grant-a" },
            });
          assert.isTrue((yield* block()).isError);
          fixture.permissions.set("grant-a", { kind: "permission", status: "pending" });
          assert.strictEqual(structured(yield* block()).changed.waitsOn, "access:grant-a");
          const grant = (threadId: ThreadId, id: string, decision: string) =>
            PubSub.publish(fixture.events, {
              type: "runtime-request.updated",
              threadId,
              payload: { kind: "permission", status: "resolved", id, decision },
            } as unknown as OrchestrationV2DomainEvent);
          yield* grant(PEER, "grant-a", "accept");
          yield* grant(OWNER, "other", "accept");
          yield* grant(OWNER, "grant-a", "decline");
          yield* fixture.finish(OWNER, "message:a");
          yield* settle;
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "blocked");
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          fixture.permissions.set("grant-a", {
            kind: "permission",
            status: "resolved",
            decision: "accept",
          });
          yield* grant(OWNER, "grant-a", "accept");
          yield* grant(OWNER, "grant-a", "accept");
          yield* awaitSent(2);
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
          assert.lengthOf(ownerDispatches(fixture), 1);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live(
    "recovers a diagnosis after restart, wakes its assigning thread and finishes the same GPT assignment once",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          const file = NodePath.join(NodePath.dirname(dbPath), "settings.json");
          NodeFS.writeFileSync(file, '{"port":0}');
          const port = () =>
            (JSON.parse(NodeFS.readFileSync(file, "utf8")) as { port: number }).port;
          assert.strictEqual(fixture.shells.get(OWNER)?.modelSelection.model, "gpt-5");
          yield* Effect.gen(function* () {
            structured(yield* send("bug", "Fix the fixture port and verify it is 1234"));
            fixture.live.finalAnswer = `The port is ${port()}. That explains the failure.`;
            yield* fixture.finish(OWNER, "message:bug");
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
          const wake = (run: string, revision = 1) =>
            `server:owner-work:${item("bug")}#${revision}@end:${run}`;
          const diagnosis = "run:message:bug";
          const review = wake(diagnosis);
          yield* Effect.gen(function* () {
            yield* awaitSent(2);
            const first = fixture.sent.get(
              review,
            ) as ThreadManagementService.ThreadManagementSendInput;
            assert.strictEqual(first.threadId, PEER);
            assert.strictEqual(first.mode, "queue");
            assert.include(first.text, diagnosis);
            yield* fixture.finish(OWNER, "message:bug");
            yield* fixture.finish(PEER, first.messageId);
            yield* awaitSent(3);
            const retry = `run:${first.messageId}`;
            const second = fixture.sent.get(
              wake(retry),
            ) as ThreadManagementService.ThreadManagementSendInput;
            assert.strictEqual(second.threadId, PEER);
            assert.include(second.text, retry);
            assert.deepStrictEqual(ownerDispatches(fixture), [review, wake(retry)]);
            const resume = () =>
              send("fix", "Apply the port fix and check the saved value.", {
                ownerWakeRunId: retry,
                mode: "queue",
              });
            structured(yield* resume());
            assert.strictEqual(fixture.live.message, "message:fix");
            assert.throws(() => assert.strictEqual(port(), 1234));
            NodeFS.writeFileSync(file, '{"port":1234}');
            assert.strictEqual(port(), 1234);
            const receipt = `verified saved port=${port()}`;
            fixture.live.toolOutputs = [receipt];
            structured(
              yield* call(OWNER, "task_completed", { itemId: item("bug"), evidence: receipt }),
            );
            yield* fixture.finish(OWNER, "message:fix");
            yield* fixture.finish(PEER, second.messageId);
            yield* settle;
            const state = yield* (yield* OwnerWorkStore.OwnerWorkStore).load(OWNER);
            assert.lengthOf(state.items, 1);
            assert.deepStrictEqual(acceptedCompletion(state, item("bug")), {
              itemId: item("bug"),
              revision: 2,
              dispatchId: `${item("bug")}#2`,
              runId: "run:message:fix",
              evidence: "verified saved port=1234",
              proof: "receipt",
            });
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          yield* settle.pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          assert.deepStrictEqual(fixture.turns, [
            "command:bug",
            review,
            wake(`run:owner-work-message:${review.slice("server:owner-work:".length)}`),
            "command:fix",
          ]);
        }),
      ),
  );

  it.live(
    "bounds interrupted and failed owner retries, marks the stalled thread unread once and stays idle",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
            yield* OwnerWorkIngress.recordLaunchedMessage(loop, {
              threadId: OWNER,
              commandId: "start",
              messageId: "message:bug",
              text: "Fix the bug",
              creationSource: "web",
            });
            yield* settle;
            yield* fixture.finish(OWNER, "message:bug", "interrupted");
            yield* awaitSent(2);
            yield* fixture.finish(OWNER, `owner-work-message:${item("bug")}#2`, "failed");
            yield* awaitSent(3);
            const end = fixture.finish(OWNER, `owner-work-message:${item("bug")}#3`);
            yield* end;
            yield* end;
            yield* awaitSent(4);
            assert.strictEqual(yield* statusOf(OWNER, item("bug")), "stalled");
            assert.lengthOf(fixture.turns, 3);
            assert.strictEqual(fixture.receipts.get(fixture.turns[2]!), "thread.mark-unread");
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          yield* settle.pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          assert.lengthOf(fixture.turns, 3);
        }),
      ),
  );

  it.live.each([
    "running",
    "completed",
    "queued",
    "never ran",
    "archived",
    "deleted",
    "missing",
  ] as const)(
    "recovers a pending escalation and flags its assigning thread, or the owner when it is gone (%s)",
    (assigner) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            const escalated = yield* store.apply(OWNER, stalledAssignment);
            assert.isTrue(escalated.ok && escalated.next?.kind === "escalate");
            assert.lengthOf(yield* store.pendingDispatches(), 1);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
          const live = fixture.shells.get(PEER)!;
          const gone = DateTime.makeUnsafe("2026-12-11T00:00:00.000Z");
          const ranOnce = { ...live, activeRunId: null, latestRunCompletedAt: gone };
          if (assigner === "completed") fixture.shells.set(PEER, ranOnce);
          if (assigner === "queued" || assigner === "never ran") {
            fixture.shells.set(PEER, { ...live, activeRunId: null });
          }
          if (assigner === "queued") fixture.completedRunHistory.set(PEER, gone);
          if (assigner === "archived") fixture.shells.set(PEER, { ...live, archivedAt: gone });
          if (assigner === "deleted") fixture.shells.set(PEER, { ...live, deletedAt: gone });
          if (assigner === "missing") fixture.shells.delete(PEER);
          // Restart: recovery delivers the escalation exactly once and settles it.
          yield* Effect.gen(function* () {
            if (assigner === "running") {
              // The assigning thread is still in its first run: nothing can mark it unread yet,
              // so the escalation waits for that run's end instead of being rejected.
              yield* settle;
              assert.lengthOf(yield* (yield* OwnerWorkStore.OwnerWorkStore).pendingDispatches(), 1);
              fixture.shells.set(PEER, ranOnce);
              yield* fixture.finish(PEER, "message:assigner");
            }
            // Five deliveries were already sent; the escalation is the sixth.
            yield* awaitSent(6);
            assert.deepStrictEqual(
              yield* (yield* OwnerWorkStore.OwnerWorkStore).pendingDispatches(),
              [],
            );
            assert.strictEqual(yield* statusOf(OWNER, item("a")), "stalled");
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          const flagged = fixture.turns.map(
            (id) => fixture.sent.get(id) as { type: string; threadId: string },
          );
          assert.deepStrictEqual(
            flagged.map((command) => [command.type, command.threadId]),
            [
              [
                "thread.mark-unread",
                ["running", "completed", "queued"].includes(assigner) ? PEER : OWNER,
              ],
            ],
          );
        }),
      ),
  );

  it.live.each(["agent", "user"] as const)(
    "wakes an assigner whose turn was interrupted once its owner completes, unless the user stopped it (%s)",
    (stopper) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            yield* send("a", "Check CI");
            structured(
              yield* call(OWNER, "task_completed", {
                itemId: item("a"),
                evidence: "CI green at abc",
              }),
            );
            fixture.shells.set(PEER, {
              ...liveThreadShell(PEER, { activeRunId: null }),
              status: "interrupted",
              latestRunId: RunId.make("run:interrupted"),
            });
            fixture.live.interrupts.set(
              PEER,
              stopper === "user" ? RUN_STOPPED_BY_USER_REASON : "Interrupted by the harness",
            );
            yield* fixture.finish(OWNER, "message:a", "completed", { drain: true });
            const wake = `server:owner-work:${item("a")}#1@completed`;
            assert.deepStrictEqual(
              fixture.turns.filter((id) => id === wake),
              stopper === "agent" ? [wake] : [],
            );
            if (stopper === "agent") {
              assert.strictEqual((fixture.sent.get(wake) as { threadId: string }).threadId, PEER);
            }
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live.each([false, true])(
    "settles a follow-up cancelled from outside the caller by its receipt (applied %s)",
    (applied) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          const wake = { ownerWakeRunId: "run:message:a", mode: "queue" };
          yield* Effect.gen(function* () {
            yield* send("a", "Fix A");
            yield* fixture.finish(OWNER, "message:a");
            yield* awaitSent(2);
            const reached = yield* Deferred.make<void>();
            fixture.gate.value = (commandId) =>
              Effect.sync(() => {
                if (applied) fixture.receipts.set(commandId, "Fix A now");
              }).pipe(
                Effect.andThen(Deferred.succeed(reached, undefined)),
                Effect.andThen(Effect.never),
              );
            const caller = yield* Effect.forkChild(send("cut", "Fix A now", wake), {
              startImmediately: true,
            });
            yield* Deferred.await(reached);
            yield* Fiber.interrupt(caller);
            fixture.gate.value = null;
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            assert.deepStrictEqual(yield* store.pendingDispatches(), []);
            assert.strictEqual((yield* store.load(OWNER)).items[0]?.revision, applied ? 2 : 1);
            if (!applied) {
              structured(yield* send("retry", "Apply A", wake));
              assert.strictEqual(fixture.live.message, "message:retry");
            }
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live(
    "two concurrent retries of one follow-up deliver it once when the first is interrupted",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          const wake = { ownerWakeRunId: "run:message:a", mode: "queue" };
          yield* Effect.gen(function* () {
            yield* send("a", "Fix A");
            yield* fixture.finish(OWNER, "message:a");
            yield* awaitSent(2);
            const reached = [yield* Deferred.make<void>(), yield* Deferred.make<void>()];
            const release = yield* Deferred.make<void>();
            let calls = 0;
            fixture.gate.value = () =>
              Effect.suspend(() => {
                const index = calls++;
                return index === 0
                  ? Deferred.succeed(reached[0]!, undefined).pipe(Effect.andThen(Effect.never))
                  : Deferred.succeed(reached[1]!, undefined).pipe(
                      Effect.andThen(Deferred.await(release)),
                    );
              });
            const first = yield* Effect.forkChild(send("retry", "Apply A", wake), {
              startImmediately: true,
            });
            yield* Deferred.await(reached[0]!);
            const second = yield* Effect.forkChild(send("retry", "Apply A", wake), {
              startImmediately: true,
            });
            yield* Effect.raceFirst(Deferred.await(reached[1]!), Fiber.await(second));
            yield* Fiber.interrupt(first);
            yield* Deferred.succeed(release, undefined);
            const outcome = yield* Fiber.join(second);
            fixture.gate.value = null;
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            // The overlapping retry is refused while the first is in flight; the interrupted one
            // never applied, so the item returns to its review and nothing reached the owner.
            assert.isTrue(outcome.isError);
            assert.notInclude(fixture.turns, "command:retry");
            assert.deepStrictEqual(yield* store.pendingDispatches(), []);
            assert.strictEqual((yield* store.load(OWNER)).items[0]?.revision, 1);
            structured(yield* send("again", "Apply A", wake));
            assert.strictEqual(fixture.live.message, "message:again");
            assert.deepStrictEqual(yield* store.pendingDispatches(), []);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live(
    "admits peer sends once, keeps the current item, and starts the next after the run exits",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            // First arrival on an idle owner: its own delivered message starts it.
            structured(yield* send("a", "Fix flaky login test\nDetails"));
            assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
            // New arrival while A is active stays ready and is held: it never reaches the provider
            // while A is open, and a replayed send adds nothing.
            yield* send("b", "Add audit log");
            yield* send("b", "Add audit log");
            assert.strictEqual(yield* statusOf(OWNER, item("b")), "ready");
            assert.deepStrictEqual(fixture.accepted, ["command:a"]);
            yield* send("status", "ok nice so now this dmg is good to go?");
            yield* call(OWNER, "t3_thread_send", {
              threadId: PEER,
              message: "Build succeeded",
              clientRequestId: "report",
            });
            assert.deepStrictEqual(fixture.accepted.slice(-2), [
              "command:status",
              "command:report",
            ]);
            assert.deepStrictEqual(
              structured<WorkList>(yield* call(PEER, "t3_work_list")).open,
              [],
            );
            // Steers, sends to delegated children and self-sends are not assignments.
            yield* send("steer", "Actually use v2", { mode: "steer" });
            yield* call(PEER, "t3_thread_send", {
              threadId: CHILD,
              message: "x",
              clientRequestId: "c",
            });
            yield* call(OWNER, "t3_thread_send", {
              threadId: OWNER,
              message: "x",
              clientRequestId: "s",
            });
            const listed = structured<WorkList>(yield* call(OWNER, "t3_work_list"));
            assert.deepStrictEqual(
              listed.open.map((entry) => entry.id),
              [item("a"), item("b")],
            );
            assert.deepStrictEqual(ownerDispatches(fixture), []);

            // Authority comes from the caller: a peer cannot complete the owner's item.
            assert.include(
              errorText(
                yield* call(PEER, "task_completed", { itemId: item("a"), evidence: "done" }),
              ),
              "No such work item",
            );
            assert.include(
              errorText(yield* call(OWNER, "task_completed", { itemId: item("a"), evidence: " " })),
              "evidence",
            );
            assert.include(
              errorText(yield* call(OWNER, "task_completed", { itemId: item("b"), evidence: "x" })),
              "not this thread's active item",
            );

            const done = structured(
              yield* call(OWNER, "task_completed", {
                itemId: item("a"),
                evidence: "CI green at abc",
              }),
            );
            assert.deepStrictEqual(done, {
              changed: {
                id: item("a"),
                seq: 1,
                title: "Fix flaky login test",
                status: "completed",
                waitsOn: null,
              },
              started: {
                id: item("b"),
                seq: 2,
                title: "Add audit log",
                status: "active",
                waitsOn: null,
              },
              duplicate: false,
              counts: { open: 1, blocked: 0, queued: 0 },
            });
            const sql = yield* SqlClient.SqlClient;
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            yield* Effect.flip(
              sql.withTransaction(
                Effect.gen(function* () {
                  yield* sql`UPDATE owner_work_items SET status = 'cancelled' WHERE item_id = ${item("b")}`;
                  assert.isTrue(yield* store.hasAssigner(OWNER, PEER));
                  yield* sql`UPDATE owner_work_items SET accepted_at = '2000-01-01T00:00:00.000Z' WHERE item_id = ${item("a")}`;
                  assert.isFalse(yield* store.hasAssigner(OWNER, PEER));
                  return yield* Effect.fail("restore queue");
                }),
              ),
            );
            // A reported mid-turn: B is reserved but not dispatched while A's run is still live.
            yield* settle;
            assert.isFalse(fixture.accepted.includes("command:b"));
            yield* PubSub.publish(fixture.events, {
              type: "run.updated",
              threadId: OWNER,
              payload: { id: "run:a", threadId: OWNER, status: "running" },
            } as unknown as OrchestrationV2DomainEvent);
            yield* settle;
            assert.isFalse(fixture.accepted.includes("command:b"));
            // A's run exits: B's held message is delivered once, from its preserved envelope and IDs.
            yield* PubSub.publish(fixture.events, {
              type: "run.updated",
              threadId: OWNER,
              payload: { id: "run:a", threadId: OWNER, status: "completed" },
            } as unknown as OrchestrationV2DomainEvent);
            yield* awaitDispatchSent(`${item("b")}#1`);
            assert.deepStrictEqual(ownerDispatches(fixture), []);
            assert.deepStrictEqual(
              fixture.accepted.filter((id) => id === "command:b"),
              ["command:b"],
            );
            assert.strictEqual(
              (fixture.sent.get("command:b") as { text: string }).text,
              "Add audit log",
            );
            const replay = structured(
              yield* call(OWNER, "task_completed", {
                itemId: item("a"),
                evidence: "CI green at abc",
              }),
            );
            assert.deepStrictEqual(replay, { ...done, duplicate: true, started: null });
            assert.deepStrictEqual(ownerDispatches(fixture), []);
            assert.strictEqual(fixture.accepted.filter((id) => id === "command:b").length, 1);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live("binds task_completed to the live run's receipts, or its settled read-only answer", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        fixture.live.runStatuses.set("run:message:a", "running");
        const runEnded = (runId: string, status = "completed") => {
          fixture.live.runStatuses.set(runId, status);
          return fixture.publishAndDrain({
            type: "run.updated",
            threadId: OWNER,
            payload: { id: runId, threadId: OWNER, status },
          } as unknown as OrchestrationV2DomainEvent);
        };
        yield* Effect.gen(function* () {
          yield* send("a", "Audit the release notes");
          yield* send("b", "Task B");
          // A run started before delivery cannot report A, even with a real receipt.
          fixture.live.override = "message:other";
          assert.include(
            errorText(
              yield* call(OWNER, "task_completed", {
                itemId: item("a"),
                evidence: "CI green at abc",
              }),
            ),
            "its delivered turn or a later running turn",
          );
          fixture.live.override = null;
          // A's own run, but the claim is in none of its receipts.
          assert.include(
            errorText(
              yield* call(OWNER, "task_completed", {
                itemId: item("a"),
                evidence: "all 40 tests pass",
              }),
            ),
            "must quote output",
          );
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");

          // Read-only: the claim waits for the run's settled answer; nothing advances meanwhile.
          const pending = structured(
            yield* call(OWNER, "task_completed", {
              itemId: item("a"),
              evidence: "release notes match the changelog",
              readOnly: true,
            }),
          );
          assert.isNull(pending.started);
          assert.strictEqual(pending.changed.status, "active");
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
          // The claiming run is interrupted: dropped, and A continues rather than completing.
          yield* runEnded("run:message:a", "interrupted");
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
          assert.isFalse(fixture.accepted.includes("command:b"));
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          fixture.live.message = "message:later";
          fixture.live.runStatuses.set("run:message:later", "running");
          structured(
            yield* call(OWNER, "task_completed", {
              itemId: item("a"),
              evidence: "release notes match the changelog",
              readOnly: true,
            }),
          );
          // A completed run closes the accepted claim even when its answer omits the evidence.
          fixture.live.finalAnswer = "Diagnosis closed.";
          yield* runEnded("run:message:later");
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "completed");
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "active");
          assert.strictEqual(fixture.accepted.filter((id) => id === "command:b").length, 1);
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          assert.deepStrictEqual(acceptedCompletion(yield* store.load(OWNER), item("a")), {
            itemId: item("a"),
            revision: 1,
            dispatchId: `${item("a")}#1`,
            evidence: "release notes match the changelog",
            runId: "run:message:later",
            proof: "response",
          });
          // B's own run completes it from a trusted receipt.
          structured(
            yield* call(OWNER, "task_completed", {
              itemId: item("b"),
              evidence: "CI green at abc",
            }),
          );
          assert.strictEqual(
            acceptedCompletion(yield* store.load(OWNER), item("b"))?.proof,
            "receipt",
          );
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("holds B behind an unfinished A, even when A's run ends without completing", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          yield* send("b", "Task B");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        // A's run ends with no `task_completed`; a restart runs every startup wake.
        yield* settle.pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        yield* Effect.gen(function* () {
          yield* settle;
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "ready");
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          assert.deepStrictEqual(yield* store.pendingDispatches(), []);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.deepStrictEqual(fixture.accepted, ["command:a"]);
        assert.deepStrictEqual(fixture.turns, ["command:a"]);
      }),
    ),
  );

  it.live(
    "keeps a completion's reservation through a failed dispatch or crash, then delivers once",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            yield* send("a", "Task A");
            yield* send("b", "Task B");
            fixture.failing.value = true;
            const done = structured(
              yield* call(OWNER, "task_completed", { itemId: item("a"), evidence: "CI green" }),
            );
            assert.strictEqual(done.started?.id, item("b"));
            // The dispatch failed: B is reserved, not lost, and its turn never reached the owner.
            assert.isFalse(fixture.accepted.includes("command:b"));
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            assert.deepStrictEqual(
              (yield* store.pendingDispatches()).map((d) => d.id),
              [`${item("b")}#1`],
            );
            // A forged completion for B before its turn was delivered is rejected.
            assert.include(
              errorText(
                yield* call(OWNER, "task_completed", { itemId: item("b"), evidence: "done" }),
              ),
              "not been delivered",
            );
            assert.include(
              errorText(yield* call(PEER, "task_completed", { itemId: item("b"), evidence: "x" })),
              "No such work item",
            );
            assert.strictEqual(yield* statusOf(OWNER, item("b")), "active");
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));

          // Restart: recovery delivers B's original message exactly once, and again never.
          fixture.failing.value = false;
          yield* awaitRecovered(OWNER).pipe(
            Effect.provide(serverLayer(fixture, dbPath, "runtime")),
          );
          yield* settle.pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
          assert.deepStrictEqual(
            fixture.accepted.filter((id) => id === "command:b"),
            ["command:b"],
          );
          assert.strictEqual((fixture.sent.get("command:b") as { text: string }).text, "Task B");
          yield* Effect.gen(function* () {
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            assert.deepStrictEqual(yield* store.pendingDispatches(), []);
            // Now delivered, B's own run may complete it.
            structured(
              yield* call(OWNER, "task_completed", {
                itemId: item("b"),
                evidence: "CI green at abc",
              }),
            );
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        }),
      ),
  );

  it.live("acknowledges a delivery that landed before a crash without sending it again", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          yield* send("b", "Task B");
          fixture.failing.value = true;
          yield* call(OWNER, "task_completed", { itemId: item("a"), evidence: "CI green" });
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        // The send applied (its receipt exists) but the process died before the acknowledgement.
        fixture.failing.value = false;
        fixture.receipts.set("command:b", "Task B");
        const turnsBefore = fixture.turns.length;
        yield* Effect.gen(function* () {
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          const pending = yield* store
            .pendingDispatches()
            .pipe(Effect.repeat({ while: (entries) => entries.length > 0, times: 200 }));
          assert.deepStrictEqual(pending, []);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.strictEqual(fixture.turns.length, turnsBefore);
        assert.isFalse(fixture.accepted.includes("command:b"));
      }),
    ),
  );

  it.live("resumes only once on delegate settlement and accepts a later owner receipt", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        const runEnded = (runId: string, status = "completed") =>
          PubSub.publish(fixture.events, {
            type: "run.updated",
            threadId: OWNER,
            payload: { id: runId, threadId: OWNER, status },
          } as unknown as OrchestrationV2DomainEvent);
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          yield* send("b", "Task B");
          const origins = fixture.live.origins;
          // An unrelated run (a steer's) ends: it cannot wake A.
          origins.set("run:steer", "message:steer");
          yield* runEnded("run:steer");
          yield* settle;
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          // A's turn ends with only a proposal: no completion, no dependency.
          origins.set("run:1", "message:a");
          yield* runEnded("run:1");
          yield* settle;
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          // The same run end again (replayed event) adds nothing; a failed turn never continues.
          yield* runEnded("run:1");
          yield* runEnded("run:x", "failed");
          yield* runEnded("run:y", "interrupted");
          yield* settle;
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "ready");
          assert.isFalse(fixture.accepted.includes("command:b"));

          for (const [dependency, message] of [
            [{ kind: "task", taskId: "run:thread:other" }, "delegate task ID"],
            [{ kind: "approval", requestId: "missing" }, "pending runtime request"],
          ] as const) {
            assert.include(
              errorText(yield* call(OWNER, "task_blocked", { itemId: item("a"), dependency })),
              message,
            );
          }
          // A genuine dependency: unrelated status events neither wake nor displace A.
          structured(
            yield* call(OWNER, "task_blocked", {
              itemId: item("a"),
              dependency: { kind: "task", taskId: "task-1" },
            }),
          );
          yield* PubSub.publish(fixture.events, subagentDone("task-9", "completed"));
          yield* PubSub.publish(fixture.events, subagentDone("task-1", "running"));
          yield* runEnded("run:2");
          yield* settle;
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "blocked");
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          // The matched wake resumes A itself, never B.
          fixture.live.subagents.push({ id: "task-1", status: "completed" });
          yield* fixture.publishAndDrain(subagentDone("task-1", "completed"));
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "ready");
          yield* PubSub.publish(fixture.events, subagentDone("task-1", "completed"));
          yield* runEnded(`run:owner-work-message:${item("a")}#2`);
          yield* settle;
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          fixture.live.override = "message:later";
          const complete = () =>
            call(OWNER, "task_completed", { itemId: item("a"), evidence: "CI green at abc" });
          // A prior run's tool output cannot supply the later run's proof.
          assert.include(errorText(yield* complete()), "must quote output");
          fixture.live.message = "message:later";
          structured(yield* complete());
          yield* runEnded("run:message:later");
          yield* PubSub.publish(fixture.events, subagentDone("task-1", "completed"));
          yield* runEnded("run:message:later");
          yield* awaitDispatchSent(`${item("b")}#1`);
          yield* settle;
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "completed");
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          assert.strictEqual(fixture.accepted.filter((id) => id === "command:b").length, 1);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("withdraws a failed send and replays a persisted admission after a crash", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          fixture.failing.value = true;
          yield* send("lost", "Never delivered");
          assert.strictEqual(yield* statusOf(OWNER, item("lost")), "cancelled");
          fixture.failing.value = false;
          // Crash between the durable admission and its send: admit without acknowledging.
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          yield* loop.admit({
            ownerThreadId: OWNER,
            ingress: { kind: "user" },
            commandId: "command:crash",
            messageId: "message:crash",
            message: "Run the fixture suite",
            envelope: JSON.stringify(crashCommand),
          });
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));

        // Restart: recovery replays the original envelope, attachments and model included.
        yield* awaitRecovered(OWNER).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.deepStrictEqual(fixture.accepted, ["command:crash"]);
        assert.deepStrictEqual(fixture.sent.get("command:crash"), crashCommand);
        yield* settle.pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.deepStrictEqual(fixture.accepted, ["command:crash"]);
      }),
    ),
  );

  it.live.each([false, true])(
    "parks on a block until the delegate settles (stale event: %s)",
    (stale) =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            yield* send("a", "Task A");
            yield* send("b", "Task B");
            const task = { id: "task-1", status: "running" };
            fixture.live.subagents.push(task);
            const blocked = structured(
              yield* call(OWNER, "task_blocked", {
                itemId: item("a"),
                dependency: { kind: "task", taskId: "task-1" },
              }),
            );
            // A hold never advances: B waits until A completes.
            assert.deepStrictEqual(blocked, {
              changed: {
                id: item("a"),
                seq: 1,
                title: "Task A",
                status: "blocked",
                waitsOn: "task:task-1",
              },
              started: null,
              duplicate: false,
              counts: { open: 2, blocked: 1, queued: 1 },
            });
            assert.strictEqual(yield* statusOf(OWNER, item("b")), "ready");
            assert.include(
              errorText(
                yield* call(OWNER, "task_blocked", {
                  itemId: item("b"),
                  dependency: { kind: "approval", requestId: "req-1" },
                }),
              ),
              "not this thread's active item",
            );

            yield* fixture.finish(OWNER, "message:a", "completed", { drain: true });
            yield* fixture.publishAndDrain(subagentDone("task-9", "completed"));
            yield* fixture.publishAndDrain(subagentDone("task-8", "completed"));
            if (stale) yield* fixture.publishAndDrain(subagentDone("task-1", "completed"));
            assert.strictEqual(yield* statusOf(OWNER, item("a")), "blocked");
            assert.deepStrictEqual(ownerDispatches(fixture), []);
            task.status = "completed";
            yield* fixture.publishAndDrain(subagentDone("task-1", "completed"));
            assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
            assert.deepStrictEqual(ownerDispatches(fixture), []);
            yield* fixture.publishAndDrain(subagentDone("task-1", "completed"));
            assert.strictEqual(ownerDispatches(fixture).length, 0);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live.each([false, true])("recovers a claimed resume once (already delivered: %s)", (sent) =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        const dependency = { kind: "approval", requestId: "request-1" } as const;
        const reservation = `${item("a")}#2`;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          yield* call(OWNER, "task_blocked", { itemId: item("a"), dependency });
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          yield* store.resolveDependency(dependency, { kind: "system" });
          yield* store.apply(OWNER, (s) => claimDispatch(s, reservation));
          if (sent) {
            fixture.receipts.set(`server:owner-work:${reservation}`, "already queued");
            fixture.live.message = `owner-work-message:${reservation}`;
          }
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        yield* awaitRecovered(OWNER).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        yield* awaitDispatchSent(reservation).pipe(
          Effect.provide(serverLayer(fixture, dbPath, "runtime")),
        );
        assert.deepStrictEqual(
          ownerDispatches(fixture),
          sent ? [] : [`server:owner-work:${reservation}`],
        );
      }),
    ),
  );

  it.live("holds a wake while the owner is archived and delivers on unarchive", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "Task A");
          structured(
            yield* call(OWNER, "task_blocked", {
              itemId: item("a"),
              dependency: { kind: "approval", requestId: "request-1" },
            }),
          );
          const live = fixture.shells.get(OWNER)!;
          fixture.shells.set(OWNER, {
            ...live,
            archivedAt: DateTime.makeUnsafe("2026-12-11T00:00:00.000Z"),
          });
          yield* (yield* OwnerWorkStore.OwnerWorkStore).resolveDependency(
            { kind: "approval", requestId: "request-1" },
            { kind: "system" },
          );
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
          const wakeId = `${item("a")}#2`;
          assert.deepStrictEqual(
            (yield* (yield* OwnerWorkStore.OwnerWorkStore).pendingDispatches()).map(
              (dispatch) => dispatch.id,
            ),
            [wakeId],
          );
          assert.deepStrictEqual(ownerDispatches(fixture), []);

          fixture.shells.set(OWNER, live);
          yield* fixture.publishAndDrain({
            type: "thread.unarchived",
            threadId: OWNER,
          } as unknown as OrchestrationV2DomainEvent);
          const dispatches = yield* ownerDispatchesOf(OWNER);
          assert.strictEqual(dispatches.find((entry) => entry.id === wakeId)?.status, "sent");
          assert.deepStrictEqual(ownerDispatches(fixture), [`server:owner-work:${wakeId}`]);
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("Stop pauses the active assignment and preserves queued work", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          yield* send("a", "First assignment");
          yield* send("b", "Next assignment");
          yield* OwnerWorkIngress.withUserIngress(
            yield* Effect.serviceOption(OwnerWorkLoop.OwnerWorkLoop),
            { type: "thread.stop", commandId: "stop", threadId: OWNER } as never,
            () => Effect.void,
            () => undefined,
          );
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "paused");
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "ready");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
      }),
    ),
  );

  it.live(
    "delivers authenticated text, Telegram photos and corrections with active and blocked owner work",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          yield* Effect.gen(function* () {
            const loop = yield* Effect.serviceOption(OwnerWorkLoop.OwnerWorkLoop);
            const threads = yield* ThreadManagementService.ThreadManagementService;
            yield* send("a", "Existing owner assignment");
            const userSend = (
              messageId: string,
              text: string,
              extra: Record<string, unknown> = {},
            ) => {
              const command = {
                ...crashCommand,
                commandId: `command:${messageId}`,
                messageId,
                text,
                attachments: [],
                deliveryIntent: "auto",
                ...extra,
              } as never;
              return OwnerWorkIngress.withUserIngress(
                loop,
                command,
                (input) => threads.dispatch(input).pipe(Effect.as("dispatched")),
                () => "controlled",
              );
            };

            assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
            assert.strictEqual(
              yield* userSend("active", "Add this too", { stack: true }),
              "dispatched",
            );
            assert.include(fixture.sent.get("command:active"), {
              stack: true,
              deliveryIntent: "auto",
            });
            assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");
            yield* call(OWNER, "task_blocked", {
              itemId: item("a"),
              dependency: { kind: "task", taskId: "task-1" },
            });
            assert.strictEqual(
              yield* userSend("text", "Check the fixture", { stack: true }),
              "dispatched",
            );
            assert.include(fixture.sent.get("command:text"), {
              stack: true,
              deliveryIntent: "auto",
            });
            for (const deliveryIntent of ["auto", "steer"]) {
              const messageId = `photo-${deliveryIntent}`;
              assert.strictEqual(
                yield* userSend(messageId, "", {
                  attachments: crashCommand.attachments,
                  deliveryIntent,
                  creationSource: "web",
                }),
                "dispatched",
              );
              assert.include(fixture.sent.get(`command:${messageId}`), { deliveryIntent });
              assert.deepStrictEqual(
                (fixture.sent.get(`command:${messageId}`) as typeof crashCommand).attachments,
                crashCommand.attachments,
              );
            }
            assert.strictEqual(yield* statusOf(OWNER, item("a")), "blocked");
            assert.strictEqual(
              yield* userSend("cancel", "!work cancel #1", {
                attachments: crashCommand.attachments,
              }),
              "controlled",
            );
            assert.strictEqual(yield* statusOf(OWNER, item("a")), "cancelled");
            fixture.live.message = null;
            assert.strictEqual(
              yield* userSend("correction", "Correction: check the other fixture"),
              "dispatched",
            );
            assert.deepStrictEqual(fixture.accepted, [
              "command:a",
              "command:active",
              "command:text",
              "command:photo-auto",
              "command:photo-steer",
              "command:correction",
            ]);
            assert.strictEqual(fixture.live.message, "correction");
            const store = yield* OwnerWorkStore.OwnerWorkStore;
            assert.deepStrictEqual(
              (yield* store.load(OWNER)).items.map(({ id }) => id),
              [item("a")],
            );
          }).pipe(
            Effect.provide(
              Layer.mergeAll(fixture.threads, serverLayer(fixture, dbPath, "service")),
            ),
          );
        }),
      ),
  );

  it.live(
    "keeps dependent PR work across Stop and restart until the watched prerequisite merges",
    () =>
      withTempDb((dbPath) =>
        Effect.gen(function* () {
          const fixture = yield* makeFixture;
          const url = "https://github.com/fixture/repo/pull/1";
          const shell = fixture.shells.get(OWNER)!;
          fixture.shells.set(OWNER, {
            ...shell,
            pullRequests: [{ url, watch: { headSha: "pr1-head" } }],
          } as never);
          const layer = serverLayer(fixture, dbPath, "service");
          const next = workItemId(OWNER, "deferred:pr2");
          yield* Effect.gen(function* () {
            const result = structured(
              yield* call(OWNER, "task_blocked", {
                task: { key: "pr2", title: "PR2", nextStep: "Start PR2 after PR1 merges" },
                dependency: { kind: "pull_request_merge", url },
              }),
            );
            assert.deepStrictEqual(result.changed, {
              id: next,
              seq: 1,
              title: "PR2",
              status: "blocked",
              waitsOn: `pr-merge:${url}`,
            });
            assert.isNull(result.started);
            yield* send("unrelated", "Run an independent check");
            assert.strictEqual(yield* statusOf(OWNER, item("unrelated")), "active");
            const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
            yield* loop.stoppedByUser(OWNER);
            assert.strictEqual(yield* statusOf(OWNER, item("unrelated")), "paused");
            assert.strictEqual(yield* statusOf(OWNER, next), "blocked");
          }).pipe(Effect.provide(layer));

          yield* Effect.gen(function* () {
            const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
            assert.strictEqual(yield* statusOf(OWNER, next), "blocked");
            yield* loop.pullRequestSettled({ url, headSha: "pr1-head" });
            yield* loop.pullRequestSettled({ url: `${url}0`, headSha: "other", merged: true });
            assert.strictEqual(yield* statusOf(OWNER, next), "blocked");
            assert.deepStrictEqual(ownerDispatches(fixture), []);
            yield* loop.pullRequestSettled({ url, headSha: "pr1-merged-head", merged: true });
            assert.strictEqual(yield* statusOf(OWNER, next), "active");
            yield* loop.pullRequestSettled({ url, headSha: "pr1-merged-head", merged: true });
            assert.deepStrictEqual(ownerDispatches(fixture), [`server:owner-work:${next}#1`]);
          }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        }),
      ),
  );

  it.live("replays a peer handover unchanged and refuses an envelope that names another send", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        const handover = {
          projectId: fixture.shells.get(OWNER)!.projectId,
          commandId: CommandId.make("command:peer-crash"),
          threadId: OWNER,
          senderThreadId: PEER,
          messageId: MessageId.make("message:peer-crash"),
          text: "Take over the release\n\nHandover: branch dev/x, tests green at abc",
          attachments: [],
          mode: "queue",
          outputSchema: { type: "object" },
          createdBy: "agent",
          creationSource: "mcp",
        } as const;
        yield* Effect.gen(function* () {
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          yield* loop.admit({
            ownerThreadId: OWNER,
            ingress: { kind: "peer", senderThreadId: PEER },
            commandId: handover.commandId,
            messageId: handover.messageId,
            message: "Take over the release",
            envelope: JSON.stringify(handover),
          });
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        yield* awaitRecovered(OWNER).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.deepStrictEqual(fixture.sent.get("command:peer-crash"), handover);

        // A stored envelope that does not match its source is never sent and stays pending.
        const forged = { ...handover, commandId: "command:other", createdBy: "user" };
        const other = ThreadId.make("thread:fixture-other");
        fixture.shells.set(other, liveThreadShell(other));
        yield* Effect.gen(function* () {
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          yield* loop.admit({
            ownerThreadId: other,
            ingress: { kind: "peer", senderThreadId: PEER },
            commandId: "command:forged",
            messageId: "message:forged",
            message: "Forged",
            envelope: JSON.stringify(forged),
          });
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "service")));
        yield* Effect.gen(function* () {
          yield* settle;
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          const pending = yield* store.pendingDispatches();
          assert.deepStrictEqual(
            pending.map((dispatch) => dispatch.ownerThreadId),
            [other],
          );
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
        assert.isFalse(fixture.accepted.includes("command:other"));
        assert.isFalse(fixture.accepted.includes("command:forged"));
      }),
    ),
  );

  it.live("keeps a held upload through a failure between admission and owner retention", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        const attachmentsDir = NodePath.join(NodePath.dirname(dbPath), "attachments");
        NodeFS.mkdirSync(attachmentsDir);
        const upload = "pending-00000000-0000-4000-8000-000000000009";
        const uploadPath = NodePath.join(attachmentsDir, `${upload}.png`);
        NodeFS.writeFileSync(uploadPath, "pixels");
        const uploadedAt = 1_800_000_000;
        const sweepAt = (uploadedAt + 2 * 24 * 60 * 60) * 1000;
        NodeFS.utimesSync(uploadPath, uploadedAt, uploadedAt);
        const heldDir = NodePath.join(attachmentsDir, ".held");
        const recordOf = (key: string) =>
          NodePath.join(
            heldDir,
            `${NodeCrypto.createHash("sha256").update(key).digest("hex").slice(0, 32)}.json`,
          );
        const admit = (messageId: string, envelope: string) =>
          Effect.gen(function* () {
            const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
            return yield* loop.admit({
              ownerThreadId: OWNER,
              ingress: { kind: "user" },
              commandId: `command:${messageId}`,
              messageId,
              message: `Task ${messageId}`,
              envelope,
            });
          });
        const layer = OwnerWorkLoop.layerService.pipe(
          Layer.provide(ServerSettingsService.layerTest()),
          Layer.provideMerge(
            OwnerWorkStore.layer.pipe(
              Layer.provide(SqlitePersistence.layerFromPath(dbPath)),
              Layer.provide(NodeServices.layer),
            ),
          ),
          Layer.provide(
            Layer.mergeAll(
              fixture.threads,
              fixture.orchestrator,
              fixture.projections,
              Layer.mock(ServerConfig.ServerConfig)({ attachmentsDir } as never),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          yield* admit("message:a", "{}");
          // The owner's own record cannot be written: the process "dies" right after the commit.
          NodeFS.mkdirSync(recordOf(`owner-work:${OWNER}`), { recursive: true });
          NodeFS.writeFileSync(NodePath.join(recordOf(`owner-work:${OWNER}`), "x"), "");
          const held = yield* admit("message:b", JSON.stringify({ attachments: [{ id: upload }] }));
          assert.isTrue(held?.queued === true);
          // The pin written before the commit still protects it from a restart's sweep.
          sweepStalePendingAttachments({ attachmentsDir, nowMs: sweepAt });
          assert.isTrue(NodeFS.existsSync(uploadPath));
          // Once the owner's record is written, it takes over and the pin is released.
          NodeFS.rmSync(recordOf(`owner-work:${OWNER}`), { recursive: true, force: true });
          yield* admit("message:b", JSON.stringify({ attachments: [{ id: upload }] }));
          assert.isFalse(
            NodeFS.existsSync(recordOf(`owner-work-item:${workItemId(OWNER, "message:b")}`)),
          );
          sweepStalePendingAttachments({ attachmentsDir, nowMs: sweepAt });
          assert.isTrue(NodeFS.existsSync(uploadPath));
        }).pipe(Effect.provide(layer));
        // A pin that cannot be written refuses the admission before anything commits.
        NodeFS.rmSync(heldDir, { recursive: true, force: true });
        NodeFS.writeFileSync(heldDir, "");
        const refused = yield* admit(
          "message:c",
          JSON.stringify({ attachments: [{ id: upload }] }),
        ).pipe(Effect.provide(layer), Effect.flip);
        assert.include(refused.message, "retention failed");
        const state = yield* Effect.gen(function* () {
          return yield* (yield* OwnerWorkStore.OwnerWorkStore).load(OWNER);
        }).pipe(Effect.provide(layer));
        assert.isUndefined(state.items.find((i) => i.id === workItemId(OWNER, "message:c")));
      }),
    ),
  );

  it.live("retries an initial send interrupted before its receipt, once, without a restart", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const loop = yield* Effect.serviceOption(OwnerWorkLoop.OwnerWorkLoop);
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const command = {
            type: "message.dispatch",
            commandId: "command:i1",
            threadId: OWNER,
            messageId: "i1",
            text: "Fix the flaky test",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "queue_after_active" },
          } as never;
          const ingress = <E>(send: (owned: OrchestrationV2Command) => Effect.Effect<string, E>) =>
            OwnerWorkIngress.withUserIngress(loop, command, send, () => "controlled");
          // The first send is interrupted before it applies: no receipt or owner reservation.
          const first = yield* Effect.exit(ingress(() => Effect.interrupt));
          assert.isTrue(first._tag === "Failure");
          assert.isFalse(fixture.accepted.includes("command:i1"));
          assert.isUndefined(yield* statusOf(OWNER, workItemId(OWNER, "i1")));
          // The same command retried on the idle owner sends it now, exactly once.
          const dispatch = (owned: OrchestrationV2Command) =>
            threads.dispatch(owned).pipe(Effect.as("dispatched"));
          assert.strictEqual(yield* ingress(dispatch), "dispatched");
          yield* settle;
          // A further retry after it was delivered is the ordinary, deduped send.
          yield* ingress(dispatch);
          yield* settle;
          assert.deepStrictEqual(
            fixture.turns.filter((id) => id === "command:i1"),
            ["command:i1"],
          );
          assert.deepStrictEqual(ownerDispatches(fixture), []);
          assert.isUndefined(yield* statusOf(OWNER, workItemId(OWNER, "i1")));
        }).pipe(
          Effect.provide(Layer.mergeAll(fixture.threads, serverLayer(fixture, dbPath, "service"))),
        );
      }),
    ),
  );
  it.live("holds a first send the user cancels while its retention is awaited", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        const attachmentsDir = NodePath.join(NodePath.dirname(dbPath), "attachments");
        NodeFS.mkdirSync(attachmentsDir);
        const reached = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        let armed = false;
        // A barrier inside admission's awaited retention, after the admission snapshot committed.
        const gatedStore = Layer.effect(
          OwnerWorkStore.OwnerWorkStore,
          Effect.map(OwnerWorkStore.OwnerWorkStore, (store) =>
            OwnerWorkStore.OwnerWorkStore.of({
              ...store,
              load: (ownerThreadId) =>
                armed
                  ? Effect.sync(() => {
                      armed = false;
                    }).pipe(
                      Effect.andThen(Deferred.succeed(reached, undefined)),
                      Effect.andThen(Deferred.await(release)),
                      Effect.andThen(store.load(ownerThreadId)),
                    )
                  : store.load(ownerThreadId),
            }),
          ),
        ).pipe(
          Layer.provideMerge(
            OwnerWorkStore.layer.pipe(
              Layer.provide(SqlitePersistence.layerFromPath(dbPath)),
              Layer.provide(NodeServices.layer),
            ),
          ),
        );
        const layer = OwnerWorkLoop.layerService.pipe(
          Layer.provide(ServerSettingsService.layerTest()),
          Layer.provideMerge(gatedStore),
          Layer.provideMerge(
            Layer.mergeAll(
              fixture.threads,
              fixture.orchestrator,
              fixture.projections,
              Layer.mock(ServerConfig.ServerConfig)({ attachmentsDir } as never),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          const command = {
            type: "message.dispatch",
            commandId: "command:r1",
            threadId: OWNER,
            messageId: "r1",
            text: "Rotate the keys",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "queue_after_active" },
          } as never;
          armed = true;
          const fiber = yield* Effect.forkChild(
            loop.admit({
              ownerThreadId: OWNER,
              ingress: { kind: "user" },
              commandId: "command:r1",
              messageId: "r1",
              message: "Rotate the keys",
              envelope: JSON.stringify(command),
            }),
          );
          yield* Deferred.await(reached);
          // The user's cancel commits while admission still awaits its retention write.
          const cancelled = yield* (yield* OwnerWorkLoop.OwnerWorkLoop).control({
            ownerThreadId: OWNER,
            ref: workItemId(OWNER, "r1"),
            action: "cancel",
          });
          assert.isTrue(cancelled.ok);
          yield* Deferred.succeed(release, undefined);
          assert.isTrue((yield* Fiber.join(fiber))?.closed);
          assert.isFalse(fixture.accepted.includes("command:r1"));
          assert.strictEqual(yield* statusOf(OWNER, workItemId(OWNER, "r1")), "cancelled");
          // Recovery has nothing to start: the cancelled reservation was never claimed.
          const store = yield* OwnerWorkStore.OwnerWorkStore;
          assert.deepStrictEqual(yield* store.pendingDispatches(), []);
        }).pipe(Effect.provide(layer));
      }),
    ),
  );

  it.live("holds replays of a reservation that A's live run has not yet delivered", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          yield* send("a", "Task A");
          yield* send("b", "Add audit log");
          // A reports while its run is still live: B is reserved but not yet sent.
          yield* call(OWNER, "task_completed", { itemId: item("a"), evidence: "CI green at abc" });
          yield* PubSub.publish(fixture.events, {
            type: "run.updated",
            threadId: OWNER,
            payload: { id: "run:a", threadId: OWNER, status: "running" },
          } as unknown as OrchestrationV2DomainEvent);
          yield* settle;
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "active");
          // A replay of B's original send before A exits stays held.
          yield* send("b", "Add audit log");
          yield* settle;
          assert.isFalse(fixture.accepted.includes("command:b"));
          // Cancelled during the window, a replay still stays held, even after A exits.
          yield* loop.control({ ownerThreadId: OWNER, ref: item("b"), action: "cancel" });
          yield* send("b", "Add audit log");
          yield* PubSub.publish(fixture.events, {
            type: "run.updated",
            threadId: OWNER,
            payload: { id: "run:a", threadId: OWNER, status: "completed" },
          } as unknown as OrchestrationV2DomainEvent);
          yield* settle;
          yield* send("b", "Add audit log");
          yield* settle;
          assert.isFalse(fixture.accepted.includes("command:b"));
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "cancelled");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("resumes a paused undelivered reservation with its original message", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          yield* send("a", "Task A");
          yield* send("b", "Add audit log");
          yield* call(OWNER, "task_completed", { itemId: item("a"), evidence: "CI green at abc" });
          yield* loop.control({ ownerThreadId: OWNER, ref: item("b"), action: "pause" });
          yield* loop.control({ ownerThreadId: OWNER, ref: item("b"), action: "resume" });
          yield* PubSub.publish(fixture.events, {
            type: "run.updated",
            threadId: OWNER,
            payload: { id: "run:a", threadId: OWNER, status: "completed" },
          } as unknown as OrchestrationV2DomainEvent);
          yield* settle;
          // Delivered once, as the original source message, never as a resume summary prompt.
          assert.deepStrictEqual(
            fixture.accepted.filter(
              (id) => id.startsWith("command:b") || id.includes("owner-work"),
            ),
            ["command:b"],
          );
          assert.strictEqual(
            (fixture.sent.get("command:b") as { text: string }).text,
            "Add audit log",
          );
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );

  it.live("keeps queued bodies opaque, holds a cancelled replay, and fences waits", () =>
    withTempDb((dbPath) =>
      Effect.gen(function* () {
        const fixture = yield* makeFixture;
        yield* Effect.gen(function* () {
          const loop = yield* OwnerWorkLoop.OwnerWorkLoop;
          yield* send("a", "Task A");
          yield* send("b", "Secret plan for B");
          yield* settle;
          // A later queued item's title and body are not readable by A's turn.
          const active = { id: item("a"), title: "Task A", status: "active", waitsOn: null };
          const queued = { id: item("b"), title: QUEUED_TITLE, status: "ready", waitsOn: null };
          assert.deepStrictEqual(structured<WorkList>(yield* call(OWNER, "t3_work_list")), {
            open: [
              { ...active, nextStep: "Task A" },
              { ...queued, nextStep: "" },
            ],
          });
          assert.deepStrictEqual(
            structured<WorkList>(yield* call(OWNER, "t3_work_list", { compact: true })),
            {
              open: [
                { ...active, seq: 1 },
                { ...queued, seq: 2 },
              ],
            },
          );

          // The user cancels B before delivery; a replay of the same send stays held.
          yield* loop.control({ ownerThreadId: OWNER, ref: item("b"), action: "cancel" });
          yield* send("b", "Secret plan for B");
          yield* settle;
          assert.isFalse(fixture.accepted.includes("command:b"));
          assert.strictEqual(yield* statusOf(OWNER, item("b")), "cancelled");

          // A wait on a task that already finished resumes A as soon as it is registered.
          fixture.live.subagents.push({ id: "task-done", status: "completed" });
          yield* call(OWNER, "task_blocked", {
            itemId: item("a"),
            dependency: { kind: "task", taskId: "task-done" },
          });
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "active");

          // Stop pauses a blocked current item; its later wake does not resume it.
          yield* call(OWNER, "task_blocked", {
            itemId: item("a"),
            dependency: { kind: "task", taskId: "task-2" },
          });
          yield* loop.stoppedByUser(OWNER);
          fixture.live.subagents.push({ id: "task-2", status: "completed" });
          yield* PubSub.publish(fixture.events, subagentDone("task-2", "completed"));
          yield* settle;
          assert.strictEqual(yield* statusOf(OWNER, item("a")), "paused");
        }).pipe(Effect.provide(serverLayer(fixture, dbPath, "runtime")));
      }),
    ),
  );
});
