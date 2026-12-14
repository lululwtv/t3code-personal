// `t3 retrospective` reads finished runs from the local event log and run projection through a read-only connection.
// The connection never changes database content; SQLite may still create WAL sidecar files so it
// can see writes a running server has not checkpointed yet.
// It reports ids, statuses and timestamps only, and proposes lessons without applying any.
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Runtime from "effect/Runtime";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { EVENT_LOG_PRUNED_THROUGH } from "../persistence/OrchestrationEventStore.ts";

export class RetrospectiveDateError extends Schema.TaggedError<RetrospectiveDateError>()(
  "RetrospectiveDateError",
  { detail: Schema.String },
) {
  // The CLI prints it as one line itself.
  override readonly [Runtime.errorReported] = false;
  override get message(): string {
    return this.detail;
  }
}

const DAY_MS = 86_400_000;

/** An instant as an ISO-8601 UTC string. */
export const isoAt = (ms: number) => DateTime.formatIso(DateTime.makeUnsafe(ms));

export interface DayWindow {
  readonly date: string;
  readonly timeZone: string;
  readonly startMs: number;
  readonly endMs: number;
}

/** Validates an IANA zone name; unknown names fail before any date is derived from them. */
export const resolveTimeZone = Effect.fn("DailyRetrospective.resolveTimeZone")(function* (
  timeZone: string,
) {
  return yield* Effect.fromOption(DateTime.zoneMakeNamed(timeZone)).pipe(
    Effect.mapError(() => new RetrospectiveDateError({ detail: `Unknown time zone: ${timeZone}` })),
  );
});

/**
 * Epoch milliseconds of UTC midnight for a proleptic Gregorian date (Howard Hinnant's
 * days_from_civil). Pure arithmetic keeps years 0000-0099 literal.
 */
const utcMidnightMs = (year: number, month: number, day: number) => {
  const y = month <= 2 ? year - 1 : year;
  const era = Math.floor(y / 400);
  const yearOfEra = y - era * 400;
  const dayOfYear = Math.floor((153 * (month + (month > 2 ? -3 : 9)) + 2) / 5) + day - 1;
  const dayOfEra =
    yearOfEra * 365 + Math.floor(yearOfEra / 4) - Math.floor(yearOfEra / 100) + dayOfYear;
  return (era * 146_097 + dayOfEra - 719_468) * DAY_MS;
};

/**
 * The first instant of the local calendar day: a skipped midnight starts after the gap, and a
 * repeated midnight starts at its first occurrence.
 */
const startOfLocalDay = (utcMidnight: number, zone: DateTime.TimeZone) =>
  DateTime.toEpochMillis(
    DateTime.makeZonedUnsafe(utcMidnight, {
      timeZone: zone,
      adjustForTimeZone: true,
      disambiguation: "compatible",
    }),
  );

/**
 * The local calendar day [start, end) in the zone. DST days are 23 or 25 hours, and a day the
 * zone skipped entirely (Pacific/Apia, 2011-12-30) is empty.
 */
export const resolveDayWindow = Effect.fn("DailyRetrospective.resolveDayWindow")(function* (
  date: string,
  timeZone: string,
) {
  const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(date);
  const year = Number(match?.[1]);
  const month = Number(match?.[2]);
  const day = Number(match?.[3]);
  const utcMidnight = utcMidnightMs(year, month, day);
  const parts = match === null ? undefined : DateTime.toParts(DateTime.makeUnsafe(utcMidnight));
  if (parts?.year !== year || parts.month !== month || parts.day !== day) {
    return yield* new RetrospectiveDateError({ detail: `Not a calendar date: ${date}` });
  }
  const zone = yield* resolveTimeZone(timeZone);
  return {
    date,
    timeZone,
    startMs: startOfLocalDay(utcMidnight, zone),
    endMs: startOfLocalDay(utcMidnight + DAY_MS, zone),
  } satisfies DayWindow;
});

/** Today's date in the zone, as YYYY-MM-DD. */
export const localDate = (nowMs: number, zone: DateTime.TimeZone) =>
  DateTime.formatIsoDate(DateTime.makeZonedUnsafe(nowMs, { timeZone: zone }));

export interface RunEventRow {
  readonly sequence: number;
  readonly eventId: string;
  readonly occurredAt: string;
  readonly payload: string;
}

// Only these fields are read; everything else in the payload, such as prompts, stays unread.
const decodeRun = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      id: Schema.String,
      threadId: Schema.String,
      status: Schema.String,
      providerInstanceId: Schema.optional(Schema.String),
      completedAt: Schema.optional(Schema.NullOr(Schema.String)),
    }),
  ),
);

const OUTCOME = {
  completed: "success",
  failed: "fault",
  interrupted: "fault",
  cancelled: "other",
  rolled_back: "other",
} as const satisfies Record<string, "success" | "fault" | "other">;

export interface RetrospectiveOutcome {
  readonly runId: string;
  readonly threadId: string;
  readonly status: keyof typeof OUTCOME;
  readonly providerInstanceId: string | null;
  readonly completedAt: string;
  /** Where to verify it: the event log row that settled the run. */
  readonly evidence: string;
}

export interface ProposedLesson {
  readonly status: "proposed";
  readonly lesson: string;
  readonly evidence: ReadonlyArray<string>;
}

export interface DailyRetrospective {
  readonly date: string;
  readonly timeZone: string;
  readonly window: { readonly start: string; readonly end: string };
  readonly successes: ReadonlyArray<RetrospectiveOutcome>;
  readonly faults: ReadonlyArray<RetrospectiveOutcome>;
  readonly otherCount: number;
  readonly skippedEventCount: number;
  readonly proposedLessons: ReadonlyArray<ProposedLesson>;
  /** Present once maintenance has pruned the event log; says what the report can and cannot see. */
  readonly coverage?: { readonly eventLogPrunedThroughSequence: number; readonly note: string };
  readonly applied: false;
}

/** A settled run as the durable run projection records it. */
export interface ProjectedRunRow {
  readonly runId: string;
  readonly threadId: string;
  readonly status: string;
  readonly providerInstanceId: string | null;
  readonly completedAt: string;
}

export interface RunEvidence {
  readonly events: ReadonlyArray<RunEventRow>;
  readonly projected: ReadonlyArray<ProjectedRunRow>;
  readonly eventLogPrunedThroughSequence: number;
}

const PROJECTED_RUNS_TABLE = "orchestration_v2_projection_runs";

const groupBy = <T>(items: ReadonlyArray<T>, key: (item: T) => string | null) => {
  const groups = new Map<string, T[]>();
  for (const item of items) {
    const value = key(item);
    if (value === null) continue;
    groups.set(value, [...(groups.get(value) ?? []), item]);
  }
  return groups;
};

const proposeLessons = (
  successes: ReadonlyArray<RetrospectiveOutcome>,
  faults: ReadonlyArray<RetrospectiveOutcome>,
): ProposedLesson[] => {
  const lessons: ProposedLesson[] = [];
  for (const [provider, runs] of groupBy(faults, (run) => run.providerInstanceId)) {
    if (runs.length < 2) continue;
    lessons.push({
      status: "proposed",
      lesson: `Provider ${provider} faulted on ${runs.length} runs; check its setup or limits before relying on it.`,
      evidence: runs.map((run) => run.evidence),
    });
  }
  for (const [thread, runs] of groupBy(faults, (run) => run.threadId)) {
    if (runs.length < 2) continue;
    lessons.push({
      status: "proposed",
      lesson: `Thread ${thread} faulted ${runs.length} times; review how it is handed work before its next run.`,
      evidence: runs.map((run) => run.evidence),
    });
  }
  if (faults.length > successes.length && faults.length + successes.length >= 3) {
    lessons.push({
      status: "proposed",
      lesson: `Faults (${faults.length}) outnumbered successful runs (${successes.length}); look for a shared cause.`,
      evidence: faults.map((run) => run.evidence),
    });
  }
  return lessons;
};

/**
 * Settles each run on its latest terminal event, so replayed or repeated events count once, and
 * keeps runs that finished inside the window.
 */
export const buildDailyRetrospective = (
  window: DayWindow,
  rows: ReadonlyArray<RunEventRow>,
  projected: ReadonlyArray<ProjectedRunRow> = [],
  eventLogPrunedThroughSequence = 0,
): DailyRetrospective => {
  const skipped = new Set<number>();
  const latest = new Map<string, RetrospectiveOutcome & { readonly sequence: number }>();
  for (const row of rows) {
    const run = Option.getOrUndefined(decodeRun(row.payload));
    if (run === undefined) {
      skipped.add(row.sequence);
      continue;
    }
    if (!Object.hasOwn(OUTCOME, run.status)) continue;
    const existing = latest.get(run.id);
    if (existing !== undefined && existing.sequence >= row.sequence) continue;
    latest.set(run.id, {
      sequence: row.sequence,
      runId: run.id,
      threadId: run.threadId,
      status: run.status as keyof typeof OUTCOME,
      providerInstanceId: run.providerInstanceId ?? null,
      completedAt: run.completedAt ?? row.occurredAt,
      evidence: `orchestration_events#${row.sequence} (event ${row.eventId}, thread ${run.threadId}, run ${run.id})`,
    });
  }
  // Maintenance prunes settled run events after a day; the run projection keeps the outcome.
  // Projection rows fill only runs with no terminal event left, so nothing counts twice.
  for (const run of projected) {
    if (latest.has(run.runId) || !Object.hasOwn(OUTCOME, run.status)) continue;
    latest.set(run.runId, {
      sequence: 0,
      runId: run.runId,
      threadId: run.threadId,
      status: run.status as keyof typeof OUTCOME,
      providerInstanceId: run.providerInstanceId,
      completedAt: run.completedAt,
      evidence: `${PROJECTED_RUNS_TABLE}[run_id=${run.runId}] (thread ${run.threadId}; no usable settling event in orchestration_events)`,
    });
  }
  const inWindow = [...latest.values()]
    .filter((run) => {
      const at = Date.parse(run.completedAt);
      return at >= window.startMs && at < window.endMs;
    })
    .toSorted((a, b) => a.sequence - b.sequence || a.completedAt.localeCompare(b.completedAt))
    .map(({ sequence: _sequence, ...run }) => run);
  const successes = inWindow.filter((run) => OUTCOME[run.status] === "success");
  const faults = inWindow.filter((run) => OUTCOME[run.status] === "fault");
  return {
    date: window.date,
    timeZone: window.timeZone,
    window: {
      start: isoAt(window.startMs),
      end: isoAt(window.endMs),
    },
    successes,
    faults,
    otherCount: inWindow.length - successes.length - faults.length,
    skippedEventCount: skipped.size,
    proposedLessons: proposeLessons(successes, faults),
    ...(eventLogPrunedThroughSequence > 0
      ? {
          coverage: {
            eventLogPrunedThroughSequence,
            note: `Event log pruned through orchestration_events#${eventLogPrunedThroughSequence}; runs without a usable settling event in orchestration_events are read from ${PROJECTED_RUNS_TABLE}. Runs purged from storage are unavailable.`,
          },
        }
      : {}),
    applied: false,
  };
};

const RUN_ID_CHUNK = 500;

// Run updates in the canonical orchestration_events store (v2 agent events), since shortly before
// the window, then every later update of those runs: a terminal event can land long after its
// completedAt. Legacy orchestration_v2_events rows were copied in by the ApplicationEventSource
// migration; that stale table is not read, so nothing counts twice.
export const readRunEventRows = Effect.fn("DailyRetrospective.readRunEventRows")(function* (
  window: DayWindow,
) {
  const sql = yield* SqlClient.SqlClient;
  const [table] = yield* sql<{ readonly count: number }>`
      SELECT COUNT(*) AS count FROM sqlite_schema
      WHERE type = 'table' AND name = 'orchestration_events'`;
  if ((table?.count ?? 0) === 0) return [];
  const candidates = yield* sql<{ readonly runId: string | null }>`
      SELECT DISTINCT json_extract(payload_json, '$.id') AS "runId"
      FROM orchestration_events
      WHERE application_event_version = 2
        AND aggregate_kind = 'thread'
        AND event_type = 'run.updated'
        AND json_valid(payload_json)
        AND occurred_at >= ${isoAt(window.startMs - DAY_MS)}`;
  const runIds = candidates.flatMap((row) => (typeof row.runId === "string" ? [row.runId] : []));
  const rows: Array<RunEventRow> = [];
  for (let index = 0; index < runIds.length; index += RUN_ID_CHUNK) {
    const chunk = yield* sql<RunEventRow>`
      SELECT sequence, event_id AS "eventId", occurred_at AS "occurredAt", payload_json AS payload
      FROM orchestration_events
      WHERE application_event_version = 2
        AND aggregate_kind = 'thread'
        AND event_type = 'run.updated'
        AND json_valid(payload_json)
        AND json_extract(payload_json, '$.id') IN ${sql.in(runIds.slice(index, index + RUN_ID_CHUNK))}
      ORDER BY sequence`;
    rows.push(...chunk);
  }
  // Undecodable rows inside the margin still count as skipped.
  const malformed = yield* sql<RunEventRow>`
      SELECT sequence, event_id AS "eventId", occurred_at AS "occurredAt", payload_json AS payload
      FROM orchestration_events
      WHERE application_event_version = 2
        AND aggregate_kind = 'thread'
        AND event_type = 'run.updated'
        AND NOT json_valid(payload_json)
        AND occurred_at >= ${isoAt(window.startMs - DAY_MS)}
        AND occurred_at < ${isoAt(window.endMs + DAY_MS)}`;
  return [...rows, ...malformed].toSorted((a, b) => a.sequence - b.sequence);
});

/** Event rows, plus the durable projection of settled runs and the event log's prune boundary. */
export const readRunEvidence = Effect.fn("DailyRetrospective.readRunEvidence")(function* (
  window: DayWindow,
) {
  const sql = yield* SqlClient.SqlClient;
  // One read transaction: events, projection and prune mark come from the same snapshot even if
  // maintenance prunes and projects while the report runs.
  return yield* sql.withTransaction(
    Effect.gen(function* () {
      const events = yield* readRunEventRows(window);
      const tables = yield* sql<{ readonly name: string }>`
      SELECT name FROM sqlite_schema
      WHERE type = 'table'
        AND name IN (${PROJECTED_RUNS_TABLE}, 'orchestration_v2_projection_metadata')`;
      const has = (name: string) => tables.some((table) => table.name === name);
      const projected = has(PROJECTED_RUNS_TABLE)
        ? yield* sql<ProjectedRunRow>`
        SELECT run_id AS "runId", thread_id AS "threadId", status,
          provider_instance_id AS "providerInstanceId", completed_at AS "completedAt"
        FROM orchestration_v2_projection_runs
        WHERE status IN ${sql.in(Object.keys(OUTCOME))}
          AND completed_at >= ${isoAt(window.startMs)}
          AND completed_at < ${isoAt(window.endMs)}
        ORDER BY completed_at, run_id`
        : [];
      const [mark] = has("orchestration_v2_projection_metadata")
        ? yield* sql<{ readonly sequence: number }>`
        SELECT last_sequence AS sequence FROM orchestration_v2_projection_metadata
        WHERE projection_name = ${EVENT_LOG_PRUNED_THROUGH}`
        : [];
      return {
        events,
        projected,
        eventLogPrunedThroughSequence: mark?.sequence ?? 0,
      } satisfies RunEvidence;
    }),
  );
});

export const formatDailyRetrospective = (report: DailyRetrospective) => {
  const lines = [
    `Retrospective for ${report.date} (${report.timeZone}, ${report.window.start} to ${report.window.end})`,
    `Successful runs: ${report.successes.length}. Faults: ${report.faults.length}. Cancelled or rolled back: ${report.otherCount}.`,
  ];
  if (report.skippedEventCount > 0) {
    lines.push(`Unreadable run events skipped: ${report.skippedEventCount}.`);
  }
  if (report.coverage !== undefined) lines.push(`Coverage: ${report.coverage.note}`);
  const section = (title: string, runs: ReadonlyArray<RetrospectiveOutcome>) => {
    if (runs.length === 0) return;
    lines.push("", `${title}:`);
    for (const run of runs) {
      lines.push(
        `  ${run.completedAt}  ${run.status}  ${run.providerInstanceId ?? "-"}  ${run.evidence}`,
      );
    }
  };
  section("Faults", report.faults);
  section("Successful runs", report.successes);
  lines.push("", "Proposed lessons (not applied):");
  if (report.proposedLessons.length === 0) lines.push("  None.");
  for (const lesson of report.proposedLessons) {
    lines.push(`  - ${lesson.lesson}`);
    for (const evidence of lesson.evidence) lines.push(`      ${evidence}`);
  }
  lines.push(
    "",
    "Nothing was changed. Applying a lesson to policy or memory needs explicit authorization.",
  );
  return lines.join("\n");
};
