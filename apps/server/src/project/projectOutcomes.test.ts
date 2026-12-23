import * as Ref from "effect/Ref";
import {
  makeCapturingCodexAdapter,
  type CapturedTurn,
} from "../orchestration-v2/testkit/CapturingCodexAdapter.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  EnvironmentId,
  MessageId,
  ThreadId,
  ProjectId,
  ProviderInstanceId,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import { layerFromAdapters } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { layerWithRegistry } from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as Events from "../persistence/OrchestrationEventStore.ts";
import { layerFromPath } from "../persistence/Sqlite.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as FileSystem from "effect/FileSystem";
import * as Settings from "../serverSettings.ts";
import { TextGeneration } from "../textGeneration/TextGeneration.ts";
import { saveOutcome } from "./outcomeReport.ts";
import { classify, phoneText, startProjectOutcomes } from "./projectOutcomes.ts";

it("keeps the decision after long formatted details", () => {
  const text = phoneText(
    "**Blocked**. [Build](t3://thread/x) failed. " + "Details. ".repeat(150) + "Can you approve?",
  );
  assert.isTrue(text.startsWith("Blocked. Build failed."));
  assert.isTrue(text.endsWith("Can you approve?"));
  assert.isAtMost(text.length, 600);
});

it("prioritizes failures, questions and unfinished results over low-signal replies", () => {
  for (const answer of ["not fixed yet", "No changes. Still blocked.", "Can you confirm?"])
    assert.isTrue(classify("completed", answer)?.handOver);
  for (const answer of ["OK!", "Thanks", "No changes.", "Nothing new"])
    assert.isFalse(classify("completed", answer)?.handOver);
  for (const status of ["failed", "waiting"]) assert.isTrue(classify(status, "ok")?.handOver);
});

it.effect("replays a missed result once and ignores an unchanged watch", () =>
  Effect.gen(function* () {
    let calls = 0;
    const directory = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const databaseLayer = layerFromPath(directory + "/statev2.sqlite").pipe(
      Layer.provide(NodeServices.layer),
    );
    yield* Effect.gen(function* () {
      const engine = yield* OrchestratorV2;
      const sink = yield* EventSinkV2;
      const events = yield* Events.OrchestrationEventStore;
      const settings = yield* Settings.ServerSettingsService;
      const sql = yield* SqlClient.SqlClient;
      const projectId = ProjectId.make("outcome-fixture");
      const main = ThreadId.make("fixture-main");
      const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "fixture" };
      const create = (threadId: ThreadId) =>
        engine.dispatch({
          type: "thread.create",
          threadId,
          projectId,
          title: threadId,
          commandId: CommandId.make("create-" + threadId),
          modelSelection,
          runtimeMode: "approval-required",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
      yield* create(main);
      yield* sql`INSERT INTO owner_work_items(item_id,owner_thread_id,source_id,seq,title,next_step,status,revision,accepted_at,created_at,updated_at) VALUES ('stuck',${main},'fixture',1,'Stuck','wait','active',1,'2026-01-01','2026-01-01','2026-01-01')`;
      yield* settings.updateSettings({ projectMainThreadIds: { [projectId]: main } });
      const finish = Effect.fnUntraced(function* (
        id: string,
        text: string,
        reply = false,
        outcome?: string,
        status: "completed" | "waiting" | "failed" = "completed",
      ) {
        const threadId = reply ? main : ThreadId.make(id);
        if (!reply) yield* create(threadId);
        if (!reply)
          yield* engine.dispatch({
            type: "message.dispatch",
            threadId,
            commandId: CommandId.make("start-" + id),
            messageId: MessageId.make("start-" + id),
            text: "Check the fix",
            attachments: [],
            createdBy: "user",
            creationSource: "web",
            dispatchMode: { type: "queue_after_active" },
            modelSelection,
          });
        const run = (yield* engine.getThreadProjection(threadId)).runs.at(-1)!;
        if (outcome) {
          yield* saveOutcome(threadId, run.id, "blocked", "superseded");
          yield* saveOutcome(threadId, run.id, outcome, "receipt " + id);
        }
        const now = yield* DateTime.now;
        const base = { threadId, runId: run.id, occurredAt: now };
        yield* sink.write({
          commandId: CommandId.make("finish-" + id),
          events: [
            {
              ...base,
              id: EventId.make("reply-" + id),
              type: "message.updated",
              payload: {
                threadId,
                runId: run.id,
                id: MessageId.make("reply-" + id),
                nodeId: null,
                role: "assistant",
                text,
                attachments: [],
                streaming: false,
                createdBy: "agent",
                creationSource: "provider",
                createdAt: now,
                updatedAt: now,
              },
            },
            {
              ...base,
              id: EventId.make("end-" + id),
              type: "run.updated",
              payload: { ...run, status, completedAt: now },
            },
          ],
        });
      });
      const start = startProjectOutcomes(EnvironmentId.make("fixture"));
      yield* finish("history", "Not fixed yet");
      yield* Effect.scoped(start);
      yield* sql`CREATE TEMP TABLE fixture_cursor AS SELECT seq FROM project_outcome_cursor`;
      yield* finish("task", "The issue is not fixed yet.");
      yield* finish("watch", "No changes.");
      const replay = Effect.fnUntraced(function* (count: number) {
        const done = yield* Deferred.make<void>();
        yield* start.pipe(
          Effect.provideService(Events.OrchestrationEventStore, {
            ...events,
            streamProjectedApplicationEvents: (input) =>
              events
                .streamProjectedApplicationEvents(input)
                .pipe(
                  Stream.take(count),
                  Stream.concat(Stream.fromEffectDrain(Deferred.succeed(done, undefined))),
                ),
          }),
        );
        yield* Deferred.await(done);
      });
      yield* Effect.scoped(replay(2));
      const received = (yield* engine.getThreadProjection(main)).messages;
      assert.lengthOf(received, 1);
      assert.deepEqual(yield* sql`SELECT item_id FROM owner_work_items`, [{ item_id: "stuck" }]);
      assert.notEqual((yield* engine.getThreadProjection(main)).runs[0]?.status, "queued");
      assert.include(received[0]!.text, "not fixed yet");
      assert.equal(received[0]!.notification?.source.kind, "system");
      const task = ThreadId.make("task");
      yield* engine.dispatch({
        type: "message.dispatch",
        threadId: task,
        commandId: CommandId.make("continue-task"),
        messageId: MessageId.make("continue-task"),
        text: "Continue the unfinished fix",
        createdBy: "agent",
        creationSource: "mcp",
        senderThreadId: main,
        dispatchMode: { type: "queue_after_active" },
        attachments: [],
        modelSelection,
      });
      assert.equal(
        (yield* engine.getThreadProjection(task)).messages.find((m) => m.id === "continue-task")
          ?.senderThreadId,
        main,
      );
      yield* sql`UPDATE project_outcomes SET delivered=0`;
      yield* sql`UPDATE project_outcome_cursor SET seq=(SELECT seq FROM fixture_cursor)`;
      yield* Effect.scoped(replay(2));
      assert.lengthOf((yield* engine.getThreadProjection(main)).messages, 1);
      yield* sql`UPDATE fixture_cursor SET seq=(SELECT seq FROM project_outcome_cursor WHERE id=1)`;
      const before = calls;
      for (const status of ["done", "unfinished", "blocked", "needs_user", "no_change"])
        yield* finish(status, "An ambiguous answer", false, status);
      yield* finish("failed", "Everything worked", false, "done", "failed");
      yield* finish("waiting", "Nothing new", false, "no_change", "waiting");
      yield* Effect.scoped(replay(7));
      assert.equal(calls, before);
      const results = (yield* engine.getThreadProjection(main)).messages.filter(
        (m) => m.id !== received[0]!.id,
      );
      assert.lengthOf(results, 6);
      for (const id of ["done", "unfinished", "blocked", "needs_user", "failed", "waiting"])
        assert.isTrue(
          results.some((m) => m.text.includes("receipt " + id)),
          JSON.stringify(results.map((m) => m.text)),
        );
      assert.lengthOf(
        yield* sql`SELECT id FROM project_outcomes WHERE decision_source='report'`,
        7,
      );
      yield* sql`UPDATE project_outcomes SET delivered=0 WHERE decision_source='report'`;
      yield* sql`UPDATE project_outcome_cursor SET seq=(SELECT seq FROM fixture_cursor) WHERE id=1`;
      yield* Effect.scoped(replay(7));
      assert.lengthOf((yield* engine.getThreadProjection(main)).messages, 7);
      assert.equal(calls, before);
      yield* finish("fallback", "An ambiguous answer");
      yield* Effect.scoped(replay(1));
      assert.equal(calls, before + 1);
      assert.lengthOf(
        yield* sql`SELECT id FROM project_outcomes WHERE source='fallback' AND decision_source='fallback'`,
        1,
      );
      const sent = new Map<number, string>();
      const poll = Effect.fnUntraced(function* () {
        const rows = yield* sql<{
          id: number;
          text: string;
        }>`SELECT id, text FROM latest_owner_work_notices
          WHERE channel = 'telegram' AND created_at >= ${"1970-01-01T00:00:00.000Z"} ORDER BY id`;
        for (const row of rows) if (!sent.has(row.id)) sent.set(row.id, row.text);
        assert.equal(rows.length, 1);
        assert.deepEqual([...sent.values()], ["fixture-main: Blocked. Can you approve?"]);
      });
      yield* sql`UPDATE fixture_cursor SET seq=(SELECT seq FROM project_outcome_cursor)`;
      yield* finish("main-report", "**Blocked**. Can you approve?", true);
      yield* Effect.scoped(replay(1));
      yield* poll();
      yield* sql`UPDATE project_outcome_cursor SET seq=(SELECT seq FROM fixture_cursor)`;
      yield* Effect.scoped(replay(1));
      yield* poll();
      yield* finish("covered", "Blocked on access.");
      yield* Effect.scoped(replay(1));
      yield* sql`UPDATE owner_work_items SET owner_thread_id='covered', status='blocked',completed_run_id=(SELECT source_run FROM project_outcomes WHERE source='covered') WHERE item_id='stuck'`;
      yield* sql`INSERT INTO owner_work_notices(channel,item_id,transition,sha,text,created_at) VALUES ('telegram','stuck','blocked','','Already reported','1970-01-01T00:00:00.000Z')`;
      yield* finish("covered-report", "Blocked on access. Please approve.", true);
      yield* Effect.scoped(replay(1));
      assert.lengthOf(
        yield* sql`SELECT id FROM latest_owner_work_notices WHERE channel='telegram'`,
        2,
      );
      yield* sql`UPDATE owner_work_items SET status='paused' WHERE item_id='stuck'`;
      for (const [id, answer] of [
        ["quiet", "No changes."],
        ["global", "Blocked. Need approval."],
      ] as const) {
        yield* finish(id, "Blocked on " + id);
        yield* Effect.scoped(replay(1));
        if (id === "global") yield* settings.updateSettings({ globalMainThreadId: main });
        yield* finish(id + "-report", answer, true);
        yield* Effect.scoped(replay(1));
        yield* poll();
      }
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          databaseLayer,
          Settings.layerTest(),
          Events.layer.pipe(Layer.provide(databaseLayer)),
          Layer.mock(TextGeneration)({
            generateTranscriptionPostProcessing: () =>
              Effect.sync(() => {
                calls++;
                return { transcription: "HANDOVER: result" };
              }),
          }),
          layerWithRegistry(
            { name: "project-outcome-fixture" },
            layerFromAdapters([
              makeCapturingCodexAdapter(Ref.makeUnsafe<ReadonlyArray<CapturedTurn>>([]), {
                response: "fixture",
                modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "fixture" },
              }),
            ]),
            {
              runEffectWorker: false,
              databaseLayer,
            },
          ),
        ),
      ),
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
