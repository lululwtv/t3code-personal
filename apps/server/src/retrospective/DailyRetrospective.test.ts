import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2AppThread,
  type OrchestrationV2Run,
  ProjectId,
  ProviderInstanceId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeSqlite from "node:sqlite";

import {
  buildDailyRetrospective,
  formatDailyRetrospective,
  isoAt,
  localDate,
  readRunEventRows,
  readRunEvidence,
  resolveDayWindow,
  resolveTimeZone,
  type RunEventRow,
} from "./DailyRetrospective.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as TestClock from "effect/testing/TestClock";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";

const SECRET = "SECRET-PROMPT-TEXT";

let sequence = 0;
const runEvent = (
  runId: string,
  status: string,
  completedAt: string | null,
  extra: { threadId?: string; provider?: string } = {},
): RunEventRow => {
  sequence += 1;
  return {
    sequence,
    eventId: `event-${sequence}`,
    occurredAt: completedAt ?? "2026-12-10T12:00:00.000Z",
    payload: JSON.stringify({
      id: runId,
      threadId: extra.threadId ?? "thread-a",
      status,
      providerInstanceId: extra.provider ?? "codex",
      completedAt,
      modelSelection: { model: SECRET },
      outputSchema: { description: SECRET },
    }),
  };
};

it.effect("resolves local days, including DST changes, and rejects bad input", () =>
  Effect.gen(function* () {
    const singapore = yield* resolveDayWindow("2026-12-10", "Asia/Singapore");
    assert.strictEqual(isoAt(singapore.startMs), "2026-12-09T16:00:00.000Z");
    assert.strictEqual(isoAt(singapore.endMs), "2026-12-10T16:00:00.000Z");
    const springForward = yield* resolveDayWindow("2026-03-08", "America/New_York");
    assert.strictEqual(springForward.endMs - springForward.startMs, 23 * 3_600_000);
    const fallBack = yield* resolveDayWindow("2026-11-01", "America/New_York");
    assert.strictEqual(fallBack.endMs - fallBack.startMs, 25 * 3_600_000);
    const monthEnd = yield* resolveDayWindow("2026-12-31", "UTC");
    assert.strictEqual(isoAt(monthEnd.endMs), "2027-01-01T00:00:00.000Z");
    // A skipped midnight starts the day after the gap, not on the previous local day.
    const saoPaulo = yield* resolveDayWindow("2018-11-04", "America/Sao_Paulo");
    assert.strictEqual(isoAt(saoPaulo.startMs), "2018-11-04T03:00:00.000Z");
    assert.strictEqual(saoPaulo.endMs - saoPaulo.startMs, 23 * 3_600_000);
    const beforeGap = yield* resolveDayWindow("2018-11-03", "America/Sao_Paulo");
    assert.strictEqual(beforeGap.endMs, saoPaulo.startMs);
    // A repeated midnight (Havana falls back at 01:00 to 00:00) starts at its first occurrence.
    const havana = yield* resolveDayWindow("2020-11-01", "America/Havana");
    assert.strictEqual(isoAt(havana.startMs), "2020-11-01T04:00:00.000Z");
    assert.strictEqual(havana.endMs - havana.startMs, 25 * 3_600_000);
    assert.strictEqual(
      (yield* resolveDayWindow("2020-10-31", "America/Havana")).endMs,
      havana.startMs,
    );
    // Samoa skipped 2011-12-30: that day is empty and 12-29 runs straight into 12-31.
    const skipped = yield* resolveDayWindow("2011-12-30", "Pacific/Apia");
    assert.strictEqual(skipped.endMs, skipped.startMs);
    const dayBefore = yield* resolveDayWindow("2011-12-29", "Pacific/Apia");
    const dayAfter = yield* resolveDayWindow("2011-12-31", "Pacific/Apia");
    assert.strictEqual(dayBefore.endMs, skipped.startMs);
    assert.strictEqual(dayAfter.startMs, skipped.endMs);
    assert.strictEqual(isoAt(dayAfter.startMs), "2011-12-30T10:00:00.000Z");
    // Two-digit years stay literal.
    const ancient = yield* resolveDayWindow("0099-01-01", "UTC");
    assert.strictEqual(isoAt(ancient.startMs), "0099-01-01T00:00:00.000Z");
    assert.strictEqual(localDate(ancient.startMs, yield* resolveTimeZone("UTC")), "0099-01-01");
    assert.strictEqual(
      localDate(Date.parse("2026-12-10T16:30:00.000Z"), yield* resolveTimeZone("Asia/Singapore")),
      "2026-12-11",
    );
    assert.strictEqual(
      (yield* Effect.flip(resolveTimeZone("Not/AZone")))._tag,
      "RetrospectiveDateError",
    );
    for (const [date, zone] of [
      ["2026-02-29", "UTC"],
      ["2026-02-30", "UTC"],
      ["yesterday", "UTC"],
      ["2026-12-10", "Not/AZone"],
    ]) {
      const error = yield* Effect.flip(resolveDayWindow(date!, zone!));
      assert.strictEqual(error._tag, "RetrospectiveDateError");
    }
  }),
);

it.effect("keeps runs that finished inside the day, once each, without payload text", () =>
  Effect.gen(function* () {
    const window = yield* resolveDayWindow("2026-12-10", "Asia/Singapore");
    const rows = [
      runEvent("before", "completed", "2026-12-09T15:59:59.999Z"),
      runEvent("at-start", "completed", "2026-12-09T16:00:00.000Z"),
      runEvent("retried", "running", null),
      runEvent("retried", "failed", "2026-12-10T01:00:00.000Z"),
      runEvent("retried", "completed", "2026-12-10T02:00:00.000Z"),
      // A replayed copy of an older event does not override the later outcome.
      { ...runEvent("retried", "failed", "2026-12-10T01:00:00.000Z"), sequence: 4 },
      runEvent("fault-1", "failed", "2026-12-10T03:00:00.000Z", { threadId: "thread-b" }),
      runEvent("fault-2", "interrupted", "2026-12-10T04:00:00.000Z", { threadId: "thread-b" }),
      runEvent("cancelled", "cancelled", "2026-12-10T05:00:00.000Z"),
      runEvent("last-ms", "completed", "2026-12-10T15:59:59.999Z"),
      runEvent("at-end", "failed", "2026-12-10T16:00:00.000Z"),
      { sequence: 99, eventId: "broken", occurredAt: "2026-12-10T05:00:00.000Z", payload: "{" },
    ];
    const report = buildDailyRetrospective(window, rows);
    assert.deepStrictEqual(
      report.successes.map((run) => run.runId),
      ["at-start", "retried", "last-ms"],
    );
    assert.deepStrictEqual(
      report.faults.map((run) => run.runId),
      ["fault-1", "fault-2"],
    );
    assert.strictEqual(report.otherCount, 1);
    assert.strictEqual(report.skippedEventCount, 1);
    assert.strictEqual(report.applied, false);
    assert.match(report.faults[0]!.evidence, /^orchestration_events#\d+ \(event event-\d+/);
    assert.deepStrictEqual(
      report.proposedLessons.map((lesson) => [lesson.status, lesson.evidence.length]),
      [
        ["proposed", 2],
        ["proposed", 2],
      ],
    );
    // Replaying the same events gives the same report.
    assert.deepStrictEqual(buildDailyRetrospective(window, [...rows, ...rows]), report);
    const text = formatDailyRetrospective(report);
    for (const output of [text, JSON.stringify(report)]) {
      assert.notInclude(output, SECRET);
    }
    assert.include(text, "Proposed lessons (not applied):");
  }),
);

it.effect("reports an empty day plainly", () =>
  Effect.gen(function* () {
    const report = buildDailyRetrospective(yield* resolveDayWindow("2026-12-10", "UTC"), []);
    assert.deepStrictEqual(
      [report.successes, report.faults, report.proposedLessons, report.otherCount],
      [[], [], [], 0],
    );
    assert.include(formatDailyRetrospective(report), "Proposed lessons (not applied):\n  None.");
  }),
);

// Canonical-format row with an arbitrary payload, for shapes the production writer refuses
// (malformed JSON, other aggregates, project events).
const insertCanonical = (
  row: RunEventRow,
  options: { eventType?: string; aggregateKind?: string; version?: number } = {},
) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`INSERT INTO orchestration_events (
        event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at,
        command_id, causation_event_id, correlation_id, actor_kind, payload_json, metadata_json,
        application_event_version)
      VALUES (${row.eventId}, ${options.aggregateKind ?? "thread"}, ${row.eventId}, 0,
        ${options.eventType ?? "run.updated"}, ${row.occurredAt}, NULL, NULL, NULL, 'server',
        ${row.payload}, '{}', ${options.version ?? 2})`;
  });

const now = "2026-12-10T10:00:00.000Z";
const providerInstanceId = ProviderInstanceId.make("codex");
const runPayload = (
  runId: string,
  status: OrchestrationV2Run["status"],
  completedAt: string | null,
) =>
  ({
    id: RunId.make(runId),
    threadId: ThreadId.make("thread:retro"),
    ordinal: 1,
    providerInstanceId,
    modelSelection: { instanceId: providerInstanceId, model: SECRET },
    providerThreadId: null,
    userMessageId: MessageId.make(`message:${runId}`),
    rootNodeId: NodeId.make(`node:${runId}`),
    activeAttemptId: null,
    status,
    requestedAt: DateTime.makeUnsafe(now),
    startedAt: DateTime.makeUnsafe(now),
    completedAt: completedAt === null ? null : DateTime.makeUnsafe(completedAt),
    checkpointId: null,
    contextHandoffId: null,
  }) satisfies OrchestrationV2Run;

const appendRunUpdate = (
  runId: string,
  status: OrchestrationV2Run["status"],
  completedAt: string | null,
  occurredAt = completedAt ?? now,
) =>
  Effect.gen(function* () {
    const store = yield* OrchestrationEventStore.OrchestrationEventStore;
    sequence += 1;
    const [stored] = yield* store.appendAgentEvents({
      events: [
        {
          id: EventId.make(`event:retro:${runId}:${sequence}`),
          type: "run.updated",
          threadId: ThreadId.make("thread:retro"),
          runId: RunId.make(runId),
          occurredAt: DateTime.makeUnsafe(occurredAt),
          payload: runPayload(runId, status, completedAt),
        },
      ],
    });
    return stored!;
  });

const migratedStore = OrchestrationEventStore.layer.pipe(
  Layer.provideMerge(SqlitePersistence.layerMemory),
);

it.effect("reads run updates the production event store appends, and nothing else", () =>
  Effect.gen(function* () {
    const window = yield* resolveDayWindow("2026-12-10", "UTC");
    const sql = yield* SqlClient.SqlClient;
    assert.deepStrictEqual(yield* readRunEventRows(window), []);
    const stored = yield* appendRunUpdate("run:in-day", "completed", now);
    yield* appendRunUpdate("run:far", "completed", "2026-12-20T10:00:00.000Z");
    // Same payload shape under another type, aggregate or application version is ignored.
    yield* insertCanonical(runEvent("other-type", "completed", now), {
      eventType: "thread.created",
    });
    yield* insertCanonical(runEvent("project", "completed", now), { aggregateKind: "project" });
    yield* insertCanonical(runEvent("v1", "completed", now), { version: 1 });
    // A stale legacy copy left behind by the ApplicationEventSource migration is not read twice.
    yield* sql`CREATE TABLE IF NOT EXISTS orchestration_v2_events (
      sequence INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE,
      thread_id TEXT NOT NULL, event_type TEXT NOT NULL, occurred_at TEXT NOT NULL,
      payload_json TEXT NOT NULL)`;
    yield* sql`INSERT INTO orchestration_v2_events (event_id, thread_id, event_type, occurred_at, payload_json)
      SELECT event_id || ':legacy', stream_id, event_type, occurred_at, payload_json
      FROM orchestration_events WHERE event_id = ${stored.event.id}`;
    const report = buildDailyRetrospective(window, yield* readRunEventRows(window));
    assert.deepStrictEqual(
      report.successes.map((run) => [run.runId, run.evidence]),
      [
        [
          "run:in-day",
          `orchestration_events#${stored.sequence} (event ${stored.event.id}, thread thread:retro, run run:in-day)`,
        ],
      ],
    );
    assert.notInclude(formatDailyRetrospective(report), SECRET);
  }).pipe(Effect.provide(migratedStore)),
);

it.effect("follows a run's later outcome even when it was written outside the margin", () =>
  Effect.gen(function* () {
    const window = yield* resolveDayWindow("2026-12-10", "UTC");
    yield* appendRunUpdate("rolled", "completed", now);
    yield* appendRunUpdate("kept", "completed", "2026-12-10T11:00:00.000Z");
    yield* insertCanonical({ ...runEvent("broken", "completed", null), payload: "{not json" });
    // Written days later, outside the occurred_at margin: the rollback is the run's outcome.
    yield* appendRunUpdate("rolled", "rolled_back", now, "2026-12-20T00:00:00.000Z");
    // The only terminal event of a run, written days after its recorded completedAt.
    yield* appendRunUpdate("delayed", "running", null, "2026-12-10T12:00:00.000Z");
    yield* appendRunUpdate(
      "delayed",
      "failed",
      "2026-12-10T12:00:00.000Z",
      "2026-12-25T00:00:00.000Z",
    );
    const report = buildDailyRetrospective(window, yield* readRunEventRows(window));
    assert.deepStrictEqual(
      report.successes.map((run) => run.runId),
      ["kept"],
    );
    assert.deepStrictEqual(
      report.faults.map((run) => run.runId),
      ["delayed"],
    );
    assert.strictEqual(report.otherCount, 1);
    assert.strictEqual(report.skippedEventCount, 1);
  }).pipe(Effect.provide(migratedStore)),
);

it.effect("a read-only connection sees uncheckpointed WAL writes and changes no content", () =>
  Effect.gen(function* () {
    const dir = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const filename = (yield* Path.Path).join(dir, "state.sqlite");
    // Real migrations create the production schema.
    yield* Effect.scoped(
      Layer.build(SqlitePersistence.layerFromPath(filename)).pipe(Effect.asVoid),
    );
    const writer = new NodeSqlite.DatabaseSync(filename);
    try {
      writer.exec("PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0;");
      const row = runEvent("live", "completed", now);
      writer
        .prepare(
          `INSERT INTO orchestration_events (event_id, aggregate_kind, stream_id, stream_version,
            event_type, occurred_at, actor_kind, payload_json, metadata_json, application_event_version)
           VALUES (?, 'thread', 'thread-a', 0, 'run.updated', ?, 'server', ?, '{}', 2)`,
        )
        .run(row.eventId, row.occurredAt, row.payload);
      const count = () => writer.prepare("SELECT COUNT(*) AS n FROM orchestration_events").get();
      const before = count();
      const window = yield* resolveDayWindow("2026-12-10", "UTC");
      // The evidence read runs inside one read-only snapshot transaction.
      const evidence = yield* readRunEvidence(window).pipe(
        Effect.provide(NodeSqliteClient.layer({ filename, readonly: true })),
      );
      assert.deepStrictEqual(
        buildDailyRetrospective(window, evidence.events, evidence.projected).successes.map(
          (run) => run.runId,
        ),
        ["live"],
      );
      assert.deepStrictEqual(count(), before);
    } finally {
      writer.close();
    }
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

const maintainedDatabase = SqlitePersistence.layerMemory;
const maintainedStores = Layer.mergeAll(
  maintainedDatabase,
  EventStore.layer.pipe(Layer.provideMerge(maintainedDatabase)),
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provideMerge(maintainedDatabase),
  ),
);
const maintainedLayer = Layer.mergeAll(
  maintainedStores,
  OrchestrationEventStore.layer.pipe(Layer.provide(maintainedDatabase)),
  EventSink.layer.pipe(Layer.provide(maintainedStores)),
  ProjectionMaintenance.layer.pipe(Layer.provide(maintainedStores)),
);

it.effect("reads runs whose settling event maintenance pruned from the run projection", () =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
    const sql = yield* SqlClient.SqlClient;
    const threadId = ThreadId.make("thread:retro");
    const at = DateTime.makeUnsafe(now);
    const thread: OrchestrationV2AppThread = {
      id: threadId,
      projectId: ProjectId.make("project:retro"),
      title: "Retro",
      providerInstanceId,
      modelSelection: { instanceId: providerInstanceId, model: SECRET },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: { rootThreadId: threadId, parentThreadId: null, relationshipToParent: null },
      forkedFrom: null,
      createdBy: "user",
      creationSource: "web",
      createdAt: at,
      updatedAt: at,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    };
    const ordinals: Record<string, number> = { "run:settled": 1, "run:faulted": 2, "run:later": 3 };
    const runUpdate = (runId: string, status: OrchestrationV2Run["status"], key: string) => ({
      id: EventId.make(`event:retro:${runId}:${key}`),
      type: "run.updated" as const,
      threadId,
      runId: RunId.make(runId),
      occurredAt: at,
      payload: {
        ...runPayload(runId, status, status === "running" ? null : now),
        ordinal: ordinals[runId]!,
      },
    });
    yield* sink.write({
      events: [
        {
          id: EventId.make("event:retro:thread"),
          type: "thread.created",
          threadId,
          providerInstanceId,
          occurredAt: at,
          payload: thread,
        },
      ],
    });
    yield* sink.write({ events: [runUpdate("run:settled", "running", "start")] });
    yield* sink.write({ events: [runUpdate("run:settled", "completed", "end")] });
    yield* sink.write({ events: [runUpdate("run:faulted", "failed", "end")] });
    // The first pass marks the head; the pass a day later prunes through that mark.
    yield* maintenance.pruneEventStore();
    yield* sink.write({ events: [runUpdate("run:later", "completed", "end")] });
    yield* TestClock.adjust("1 day");
    assert.isAbove((yield* maintenance.pruneEventStore()).deletedEventCount, 0);
    const remaining = (yield* sql<{ readonly id: string }>`
      SELECT event_id AS id FROM orchestration_events ORDER BY sequence`).map((row) => row.id);
    assert.notInclude(remaining, "event:retro:run:settled:end");
    assert.notInclude(remaining, "event:retro:run:faulted:end");
    assert.include(remaining, "event:retro:run:later:end");

    const window = yield* resolveDayWindow("2026-12-10", "UTC");
    const evidence = yield* readRunEvidence(window);
    assert.isAbove(evidence.eventLogPrunedThroughSequence, 0);
    const report = buildDailyRetrospective(
      window,
      evidence.events,
      evidence.projected,
      evidence.eventLogPrunedThroughSequence,
    );
    assert.deepStrictEqual(
      report.successes.map((run) => run.runId),
      ["run:settled", "run:later"],
    );
    assert.match(
      report.successes[0]!.evidence,
      /^orchestration_v2_projection_runs\[run_id=run:settled\]/,
    );
    assert.match(
      report.successes[1]!.evidence,
      /^orchestration_events#\d+ \(event event:retro:run:later:end/,
    );
    assert.deepStrictEqual(
      report.faults.map((run) => [run.runId, run.evidence]),
      [
        [
          "run:faulted",
          "orchestration_v2_projection_runs[run_id=run:faulted] (thread thread:retro; no usable settling event in orchestration_events)",
        ],
      ],
    );
    // Without the projection the pruned runs would silently drop out.
    assert.deepStrictEqual(
      buildDailyRetrospective(window, evidence.events).successes.map((run) => run.runId),
      ["run:later"],
    );
    const text = formatDailyRetrospective(report);
    assert.include(
      text,
      `Coverage: Event log pruned through orchestration_events#${evidence.eventLogPrunedThroughSequence}; runs without a usable settling event in orchestration_events are read from orchestration_v2_projection_runs. Runs purged from storage are unavailable.`,
    );
    assert.notInclude(text, SECRET);
    // Replaying the evidence twice counts each run once.
    assert.deepStrictEqual(
      buildDailyRetrospective(
        window,
        [...evidence.events, ...evidence.events],
        [...evidence.projected, ...evidence.projected],
        evidence.eventLogPrunedThroughSequence,
      ),
      report,
    );
  }).pipe(Effect.provide(maintainedLayer)),
);
