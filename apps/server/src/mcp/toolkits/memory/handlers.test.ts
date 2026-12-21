import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  MessageId,
  RunId,
  ThreadId,
  type OrchestrationV2Run,
  type OrchestrationV2ConversationMessage,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { McpSchema, McpServer } from "effect/ai";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import * as Memory from "../../../orchestratorMemory/OrchestratorMemoryStore.ts";
import * as Sqlite from "../../../persistence/Sqlite.ts";
import * as Settings from "../../../serverSettings.ts";
import * as Server from "../../McpHttpServer.ts";
import * as Invocation from "../../McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "../../McpToolAccess.testkit.ts";
import * as Handlers from "./handlers.ts";
import { MemoryToolkit } from "./tools.ts";

const owner = ThreadId.make("main");
const source = MessageId.make("user:1");
const runId = RunId.make("run:1");
const shell = liveThreadShell(owner, { activeRunId: runId });
const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "memory-test", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "memory-test", version: "1" },
  },
  getClient: Effect.die("unused"),
});
const thread = {
  threadId: owner,
  providerSessionId: "session",
  providerInstanceId: shell.providerInstanceId,
};
const makeServer = (
  continuation?:
    | "manualContinuationOfRunId"
    | "restartContinuationOfRunId"
    | "usageLimitContinuationOfRunId",
  text?: string,
) =>
  Server.toolkitRegistration(MemoryToolkit, Handlers.layer).pipe(
    Layer.provideMerge(Server.layerInProcessMcpServer),
    Layer.provideMerge(Memory.layer.pipe(Layer.provide(Sqlite.layerMemory))),
    Layer.provide(Settings.layerTest({ globalMainThreadId: owner })),
    Layer.provide(
      Layer.mock(ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed(liveThreadShell(id, { activeRunId: runId })),
        getThreadRecords: (_id, _records, options) =>
          Effect.succeed({
            ...idleThreadProjection(shell),
            runs: [
              {
                id: options?.runIds?.[0] ?? runId,
                threadId: owner,
                ordinal: 1,
                providerInstanceId: shell.providerInstanceId,
                modelSelection: shell.modelSelection,
                providerThreadId: null,
                userMessageId:
                  continuation && options?.runIds?.[0] === runId
                    ? MessageId.make("resume")
                    : source,
                ...(continuation && options?.runIds?.[0] === runId
                  ? { [continuation]: RunId.make("original") }
                  : {}),
                rootNodeId: null,
                activeAttemptId: null,
                status: "running",
                requestedAt: shell.createdAt,
                startedAt: shell.createdAt,
                completedAt: null,
                checkpointId: null,
                contextHandoffId: null,
              } satisfies OrchestrationV2Run,
            ],
          }),
        getMessagesById: () =>
          Effect.succeed(
            new Map(
              text === undefined
                ? []
                : [
                    [
                      source,
                      {
                        id: source,
                        threadId: owner,
                        role: "user",
                        createdBy: "user",
                        creationSource: "web",
                        text,
                        runId: null,
                        nodeId: null,
                        streaming: false,
                        attachments: [],
                        createdAt: shell.createdAt,
                        updatedAt: shell.createdAt,
                      } satisfies OrchestrationV2ConversationMessage,
                    ],
                  ],
            ),
          ),
      }),
    ),
  );
const server = makeServer();

const call = (
  name: string,
  args: Record<string, unknown>,
  caller: Invocation.McpThreadCaller | null = thread,
) =>
  McpServer.McpServer.pipe(
    Effect.flatMap((mcp) => mcp.callTool({ name, arguments: args })),
    Effect.provideService(Invocation.McpInvocationContext, {
      environmentId: EnvironmentId.make("local"),
      capabilities: new Set<Invocation.McpCapability>(["orchestration"]),
      issuedAt: 0,
      requestNamespace: "memory",
      thread: caller ?? undefined,
      client: caller ? undefined : { sessionId: "client", label: "outside", access: "full-access" },
    }),
    Effect.provideService(McpSchema.McpServerClient, client),
  );

it.effect("only an authenticated orchestrator can read or save its memory", () =>
  Effect.gen(function* () {
    for (const caller of [
      { ...thread, threadId: ThreadId.make("worker") },
      { ...thread, subagent: true },
      null,
    ]) {
      for (const tool of ["t3_memory_save", "t3_memory_list"]) {
        const attempt = call(tool, tool === "t3_memory_save" ? { subject: "test" } : {}, caller);
        if (caller === null || "subagent" in caller) {
          assert.include((yield* Effect.flip(attempt)).message, "not found");
        } else {
          const result = yield* attempt;
          assert.isTrue(result.isError);
          assert.include(JSON.stringify(result.content), "Only orchestrators");
        }
      }
    }
    assert.deepEqual(yield* (yield* Memory.OrchestratorMemoryStore).list(owner), []);
  }).pipe(Effect.provide(server)),
);

it.effect(
  "uses the active message, rejects past dates and forged citations, deduplicates and filters",
  () =>
    Effect.gen(function* () {
      const store = yield* Memory.OrchestratorMemoryStore;
      yield* store.captureRequest({
        ownerThreadId: owner,
        sourceMessageId: source,
        subject: "Send deck",
      });
      const save = (args: Record<string, unknown>) => call("t3_memory_save", args);
      assert.isTrue((yield* save({ dueAt: "1969-12-31T23:59:59Z" })).isError);
      assert.isTrue(
        (yield* save({ status: "cancelled", evidence: { kind: "response", ref: "fake" } })).isError,
      );
      const forged = yield* Effect.flip(save({ sourceMessageId: "fake", ownerThreadId: "worker" }));
      assert.include(forged.message, "Unknown arguments");
      const input = {
        recipient: "Aki",
        dueAt: "2026-12-22T13:00:00+08:00",
        condition: "unless Cognition replies",
      };
      const result = yield* save(input);
      assert.isNotTrue(result.isError, JSON.stringify(result));
      const summary = { seq: 1, status: "requested", subject: "Send deck" };
      assert.deepEqual(result.structuredContent, summary);
      const entries = yield* store.list(owner);
      assert.equal(entries.length, 1);
      assert.equal(entries[0]?.sourceMessageId, source);
      assert.deepEqual((yield* save(input)).structuredContent, result.structuredContent);
      assert.deepEqual(yield* store.list(owner), entries);
      yield* store.captureRequest({
        ownerThreadId: owner,
        sourceMessageId: MessageId.make("user:2"),
        subject: "Other",
      });
      const list = (status: string) => call("t3_memory_list", { query: "aki", status });
      const found = yield* list("requested");
      assert.deepEqual(found.structuredContent, {
        entries: [
          {
            ...summary,
            action: "",
            project: null,
            recipient: "Aki",
            dueAt: "2026-12-22T05:00:00.000Z",
            condition: input.condition,
            statusReason: null,
            evidence: null,
          },
        ],
      });
      assert.deepEqual((yield* list("done")).structuredContent, { entries: [] });
    }).pipe(Effect.provide(server)),
);

it.effect.each([
  "manualContinuationOfRunId",
  "restartContinuationOfRunId",
  "usageLimitContinuationOfRunId",
] as const)("resumed saves reuse the source request for %s", (continuation) =>
  Effect.gen(function* () {
    const store = yield* Memory.OrchestratorMemoryStore;
    const first = yield* store.captureRequest({
      ownerThreadId: owner,
      sourceMessageId: source,
      subject: "Send deck",
    });
    for (let index = 0; index < 2; index++) {
      const saved = yield* call("t3_memory_save", { subject: "Send deck", project: "Atlantis" });
      assert.isNotTrue(saved.isError, JSON.stringify(saved));
    }
    const entries = yield* store.list(owner);
    assert.equal(entries.length, 1);
    assert.equal(entries[0]?.id, first.id);
    assert.equal(entries[0]?.sourceMessageId, source);
    const listed = yield* call("t3_memory_list", {});
    assert.isNotTrue(listed.isError);
    assert.equal(JSON.stringify(listed.structuredContent).match(/"seq":/gu)?.length, 1);
  }).pipe(Effect.provide(makeServer(continuation))),
);

it.effect("saving a status question cannot recreate requested work", () =>
  Effect.gen(function* () {
    const result = yield* call("t3_memory_save", { subject: "Send deck" });
    assert.isTrue(result.isError);
    assert.include(JSON.stringify(result.content), "not requested work");
    assert.deepEqual(yield* (yield* Memory.OrchestratorMemoryStore).list(owner), []);
  }).pipe(Effect.provide(makeServer(undefined, "did we send the deck?"))),
);
