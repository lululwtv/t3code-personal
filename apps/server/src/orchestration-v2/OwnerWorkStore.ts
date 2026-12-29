import { deliveryBase, startDelivery } from "./DelegateDelivery.ts";
import {
  ThreadId,
  type RoadmapEvent,
  type ProjectId,
  type RoadmapItem,
  type ServerSettings,
} from "@t3tools/contracts";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";

import * as DueHint from "../scheduling/DueHint.ts";
import { PersistenceDecodeError, PersistenceSqlError } from "../persistence/Errors.ts";
import {
  CI_POLL_LIMIT,
  DeliveryLoop,
  reduceDeliveryLoop,
  type DeliveryEvent,
  requiredStep,
  type DeliveryResult,
} from "./DeliveryLoop.ts";
import { clearNotices, ownerWorkNotice, slackNotice } from "./OwnerWorkNotice.ts";
import {
  dependencyKey,
  dependencyResolved,
  ownerWorkCheckpoint,
  recoverUndispatched,
  type OwnerWorkState,
  type WorkActor,
  type WorkDependency,
  type WorkDispatch,
  type WorkItem,
  type WorkResult,
} from "./OwnerWork.ts";

interface ItemRow {
  readonly slack_workspace: string | null;
  readonly slack_channel: string | null;
  readonly slack_thread_ts: string | null;
  readonly loop_json: string | null;
  readonly item_id: string;
  readonly owner_thread_id: string;
  readonly source_id: string;
  readonly seq: number;
  readonly title: string;
  readonly updated_at: string;
  readonly next_step: string;
  readonly status: WorkItem["status"];
  readonly held_status: WorkItem["status"] | null;
  readonly dependency_json: string | null;
  readonly evidence: string | null;
  readonly completed_run_id: string | null;
  readonly completion_proof: WorkItem["completionProof"];
  readonly pending_run_id: string | null;
  readonly revision: number;
  readonly source_command_id: string | null;
  readonly source_message_id: string | null;
  readonly source_sender: string | null;
  readonly source_envelope: string | null;
}

interface DispatchRow {
  readonly dispatch_id: string;
  readonly owner_thread_id: string;
  readonly item_id: string;
  readonly revision: number;
  readonly kind: WorkDispatch["kind"];
  readonly status: WorkDispatch["status"];
  readonly initial: number;
  readonly reviewer: string | null;
  readonly ended_run_id: string | null;
  readonly follow_up: string | null;
}

const FollowUp = Schema.fromJsonString(
  Schema.Struct({
    commandId: Schema.String,
    messageId: Schema.String,
    sender: Schema.Struct({ threadId: Schema.String }),
    envelope: Schema.String,
  }),
);
const encodeFollowUp = Schema.encodeEffect(FollowUp);
const decodeFollowUp = Schema.decodeUnknownEffect(FollowUp);

const DependencyJson = Schema.fromJsonString(
  Schema.Union([
    Schema.Struct({
      kind: Schema.Literal("pull_request"),
      url: Schema.String,
      headSha: Schema.String,
    }),
    Schema.Struct({ kind: Schema.Literal("pull_request_merge"), url: Schema.String }),
    Schema.Struct({ kind: Schema.Literal("task"), taskId: Schema.String }),
    Schema.Struct({ kind: Schema.Literal("approval"), requestId: Schema.String }),
    Schema.Struct({ kind: Schema.Literal("user"), reason: Schema.String }),
    Schema.Struct({ kind: Schema.Literal("time"), dueAt: Schema.String }),
    Schema.Struct({ kind: Schema.Literal("access"), ref: Schema.String }),
  ]),
);
const decodeDependency = Schema.decodeUnknownEffect(DependencyJson);
const encodeDependency = Schema.encodeEffect(DependencyJson);
const DependenciesJson = Schema.fromJsonString(Schema.Array(Schema.String));
const encodeDependencies = Schema.encodeEffect(DependenciesJson);
const decodeDependencies = Schema.decodeUnknownEffect(DependenciesJson);
const decodeStages = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.String)),
);
const LoopJson = Schema.fromJsonString(DeliveryLoop);
const decodeLoop = Schema.decodeUnknownEffect(LoopJson);
const encodeLoop = Schema.encodeEffect(LoopJson);
const loopView = ({
  heldStage: _heldStage,
  ownerProgress: _progress,
  pollCount,
  pollAfter: _after,
  ...view
}: DeliveryLoop) => ({
  ...view,
  ...(view.stage === "ci" && view.ciObservation === "none" && (pollCount ?? 0) >= CI_POLL_LIMIT
    ? { noCiConfirmed: true }
    : {}),
  reviewedSha: null,
  verdict: null,
  findings: 0,
});
const readLoop = Effect.fn("OwnerWorkStore.readLoop")(function* (json: string | null) {
  if (json === null) return {};
  const loop = yield* decodeLoop(json).pipe(
    Effect.catch(() => Effect.logWarning("Unreadable delivery loop held")),
  );
  return loop ? { loop } : { loopUnreadable: true as const };
});
type StoreResult = WorkResult | Extract<DeliveryResult, { ok: false }>;

const toItem = (row: ItemRow, dependency: WorkDependency | null): WorkItem => ({
  id: row.item_id,
  ownerThreadId: row.owner_thread_id,
  sourceId: row.source_id,
  seq: row.seq,
  title: row.title,
  nextStep: row.next_step,
  ...(row.status === "blocked" ? { blockedSince: row.updated_at } : {}),
  status: row.status,
  heldStatus: row.held_status,
  dependency,
  evidence: row.evidence,
  completedRunId: row.completed_run_id,
  completionProof: row.completion_proof,
  pendingRunId: row.pending_run_id,
  revision: row.revision,
  source:
    row.source_command_id === null || row.source_message_id === null || row.source_envelope === null
      ? null
      : {
          commandId: row.source_command_id,
          messageId: row.source_message_id,
          sender:
            row.source_sender === null || row.source_sender === "user"
              ? "user"
              : { threadId: row.source_sender },
          envelope: row.source_envelope,
          ...(row.slack_workspace &&
            row.slack_channel &&
            row.slack_thread_ts && {
              slack: {
                workspace: row.slack_workspace,
                channel: row.slack_channel,
                threadTs: row.slack_thread_ts,
              },
            }),
        },
});

const senderColumn = (source: WorkItem["source"]) =>
  source === null ? null : source.sender === "user" ? "user" : source.sender.threadId;

const toDispatch = Effect.fnUntraced(function* (row: DispatchRow) {
  const followUp = row.follow_up === null ? undefined : yield* decodeFollowUp(row.follow_up);
  return {
    id: row.dispatch_id,
    ownerThreadId: row.owner_thread_id,
    itemId: row.item_id,
    revision: row.revision,
    kind: row.kind,
    status: row.status,
    ...(row.initial === 1 && { initial: true }),
    ...(row.reviewer !== null && { reviewer: row.reviewer }),
    ...(row.ended_run_id !== null && { endedRunId: row.ended_run_id }),
    ...(followUp && { followUp }),
  } satisfies WorkDispatch;
});

interface SlackWake {
  readonly id: number;
  readonly projectId: ProjectId;
  readonly channel: string;
  readonly threadTs: string;
  readonly workspace: string;
  readonly transport: "aside" | "connector";
  readonly text: string;
}

export type NoticeOutcome = { readonly ts: string } | { readonly reason: string };

export class OwnerWorkStore extends Context.Service<
  OwnerWorkStore,
  {
    readonly load: (
      ownerThreadId: string,
    ) => Effect.Effect<OwnerWorkState, PersistenceSqlError | PersistenceDecodeError>;
    readonly delegate: (
      owner: string,
      id: string | null,
      dependencies?: readonly string[],
      create?: { childThreadId?: ThreadId | null; title: string; event: DeliveryEvent },
      report?: DeliveryEvent,
    ) => Effect.Effect<DeliveryResult | null, PersistenceSqlError>;
    readonly refreshDelegate: (
      owner: string,
      id: string,
    ) => Effect.Effect<void, PersistenceSqlError>;
    readonly listRoadmap: () => Effect.Effect<ReadonlyArray<RoadmapItem>, PersistenceSqlError>;
    readonly watchRoadmap: Stream.Stream<RoadmapEvent, PersistenceSqlError>;
    /** Load, transition and persist one owner's work in a single transaction. */
    readonly apply: <R extends StoreResult>(
      ownerThreadId: string,
      transition: (state: OwnerWorkState) => R,
      settings?: ServerSettings,
    ) => Effect.Effect<R, PersistenceSqlError | PersistenceDecodeError>;
    readonly pendingClears: (
      owner?: string,
    ) => Effect.Effect<
      ReadonlyArray<{ id: number; threadId: ThreadId; text: string }>,
      PersistenceSqlError
    >;
    readonly pendingSlack: (
      owner?: string,
    ) => Effect.Effect<ReadonlyArray<SlackWake>, PersistenceSqlError>;
    readonly markWoken: (
      id: number,
      threadId: ThreadId,
    ) => Effect.Effect<void, PersistenceSqlError>;
    readonly finishNotice: (
      id: number,
      threadId: ThreadId,
      projectId: ProjectId,
      outcome: NoticeOutcome,
    ) => Effect.Effect<boolean, PersistenceSqlError>;
    readonly applyUserAdmission: (
      ownerThreadId: string,
      transition: (state: OwnerWorkState, idle: boolean) => WorkResult,
    ) => Effect.Effect<WorkResult, PersistenceSqlError | PersistenceDecodeError>;
    /** Owner ids whose work changed, published only after the change committed. */
    readonly changes: Stream.Stream<string>;
    readonly hasAssigner: (
      owner: string,
      sender: string,
    ) => Effect.Effect<boolean, PersistenceSqlError>;
    /** When the item's completion was durably accepted; null when not completed (or unrecorded). */
    readonly acceptedAt: (itemId: string) => Effect.Effect<string | null, PersistenceSqlError>;
    /** Route a server-observed event to every owner blocked on exactly that dependency. */
    readonly resolveDependency: (
      dependency: WorkDependency,
      actor: WorkActor,
      owner?: string,
    ) => Effect.Effect<ReadonlyArray<WorkResult>, PersistenceSqlError | PersistenceDecodeError>;
    readonly dueHint: ReturnType<typeof DueHint.make>;
    readonly timedWaits: Effect.Effect<ReadonlyArray<{ dueAt: string }>, PersistenceSqlError>;
    /** Startup reconciliation: each owner's exact waits, to check against projections. */
    readonly blockedDependencies: () => Effect.Effect<
      ReadonlyArray<{ readonly ownerThreadId: string; readonly dependency: WorkDependency }>,
      PersistenceSqlError | PersistenceDecodeError
    >;
    /** Startup reconciliation: read-only completion claims still waiting on their run's answer. */
    readonly pendingClaims: () => Effect.Effect<
      ReadonlyArray<{ readonly ownerThreadId: string; readonly runId: string }>,
      PersistenceSqlError
    >;
    /** Startup recovery: reservations committed but not yet acknowledged as sent. */
    readonly pendingDispatches: () => Effect.Effect<
      ReadonlyArray<WorkDispatch>,
      PersistenceSqlError | PersistenceDecodeError
    >;
    readonly undispatched: (
      target?: string,
    ) => Effect.Effect<ReadonlyArray<{ owner: string; itemId: string }>, PersistenceSqlError>;
    readonly recoverIdle: (
      owner: string,
      itemId: string,
      settings: ServerSettings,
    ) => Effect.Effect<WorkResult | undefined, PersistenceSqlError | PersistenceDecodeError>;
    readonly activeDeliveries: (target?: string) => Effect.Effect<
      ReadonlyArray<{
        owner: string;
        target: string;
        dispatchId: string;
        messageId: string;
        taskId: string | null;
      }>,
      PersistenceSqlError
    >;
  }
>()("t3/orchestration-v2/OwnerWorkStore") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const dueHint = DueHint.make();
  const committed = yield* PubSub.unbounded<string>();
  const publish = (results: ReadonlyArray<StoreResult>, owners: ReadonlyArray<string>) =>
    results.some((result) => result.ok && !result.duplicate)
      ? Effect.forEach(owners, (owner) => PubSub.publish(committed, owner), { discard: true })
      : Effect.void;

  const loadRaw = Effect.fn("OwnerWorkStore.loadRaw")(function* (ownerThreadId: string) {
    const items = yield* sql<ItemRow>`
        SELECT w.*, l.loop_json FROM owner_work_items w
        LEFT JOIN owner_work_loops l USING (item_id)
        WHERE w.owner_thread_id = ${ownerThreadId} ORDER BY w.seq
      `;
    const dispatches = yield* sql<DispatchRow>`
        SELECT * FROM owner_work_dispatches WHERE owner_thread_id = ${ownerThreadId} ORDER BY rowid
      `;
    return {
      items: yield* Effect.forEach(items, (row) =>
        Effect.gen(function* () {
          const item = toItem(
            row,
            row.dependency_json === null ? null : yield* decodeDependency(row.dependency_json),
          );
          const saved = yield* readLoop(row.loop_json);
          return {
            ...item,
            ...saved,
            nextStep:
              saved.loop && !item.nextStep.startsWith("PR closed unmerged")
                ? requiredStep(saved.loop)
                : item.nextStep,
          };
        }),
      ),
      dispatches: yield* Effect.forEach(dispatches, toDispatch),
    };
  });

  const write = Effect.fn("OwnerWorkStore.write")(function* (
    state: OwnerWorkState,
    previous: OwnerWorkState,
    settings?: ServerSettings,
  ) {
    const now = DateTime.formatIso(yield* DateTime.now);
    const previousItems = new Map(previous.items.map((item) => [item.id, item]));
    for (const item of state.items) {
      const dependencyJson = item.dependency ? yield* encodeDependency(item.dependency) : null;
      const key = item.dependency ? dependencyKey(item.dependency) : null;
      yield* sql`
          INSERT INTO owner_work_items (
            item_id, owner_thread_id, source_id, seq, title, next_step, status, held_status,
            dependency_json, dependency_key, evidence, completed_run_id,
            completion_proof, pending_run_id, revision,
            source_command_id, source_message_id, source_sender, source_envelope, slack_workspace, slack_channel, slack_thread_ts,
            accepted_at, created_at, updated_at
          ) VALUES (
            ${item.id}, ${item.ownerThreadId}, ${item.sourceId}, ${item.seq}, ${item.title},
            ${item.nextStep}, ${item.status}, ${item.heldStatus}, ${dependencyJson}, ${key},
            ${item.evidence}, ${item.completedRunId}, ${item.completionProof},
            ${item.pendingRunId}, ${item.revision}, ${item.source?.commandId ?? null},
            ${item.source?.messageId ?? null}, ${senderColumn(item.source)},
            ${item.source?.envelope ?? null},
            ${item.source?.slack?.workspace ?? null}, ${item.source?.slack?.channel ?? null}, ${item.source?.slack?.threadTs ?? null},
            ${item.status === "completed" ? now : null}, ${now}, ${now}
          )
          ON CONFLICT (item_id) DO UPDATE SET
            next_step = excluded.next_step,
            status = excluded.status,
            held_status = excluded.held_status,
            dependency_json = excluded.dependency_json,
            dependency_key = excluded.dependency_key,
            evidence = excluded.evidence,
            completed_run_id = excluded.completed_run_id,
            completion_proof = excluded.completion_proof,
            pending_run_id = excluded.pending_run_id,
            revision = excluded.revision,
            accepted_at = CASE
              WHEN excluded.status = 'completed' AND owner_work_items.status <> 'completed'
                THEN ${now}
              ELSE owner_work_items.accepted_at
            END,
            updated_at = excluded.updated_at
          WHERE (next_step, status, held_status, dependency_json, evidence, completed_run_id,
                 completion_proof, pending_run_id, revision)
            IS NOT (excluded.next_step, excluded.status, excluded.held_status, excluded.dependency_json,
                    excluded.evidence, excluded.completed_run_id, excluded.completion_proof,
                    excluded.pending_run_id, excluded.revision)
        `;
      const prior = previousItems.get(item.id);
      if (item.dependency?.kind === "time" && prior?.dependency !== item.dependency)
        yield* sql.afterCommit(dueHint.invalidate);
      if (item.loop && !prior?.loopUnreadable && prior?.loop !== item.loop) {
        const json = yield* encodeLoop(item.loop);
        yield* sql`
          INSERT INTO owner_work_loops (item_id, loop_json)
          VALUES (${item.id}, ${json})
          ON CONFLICT (item_id) DO UPDATE SET loop_json = excluded.loop_json
        `;
      }
      const notice = ownerWorkNotice(prior, item, state.dispatches);
      if (notice && !IdAllocator.isDelegatedTaskThread(ThreadId.make(item.ownerThreadId))) {
        yield* sql`
          INSERT INTO owner_work_notices (channel, item_id, transition, sha, text, created_at)
          SELECT 'telegram', ${item.id}, ${notice.transition}, ${notice.sha}, ${notice.text}, ${now}
          FROM orchestration_v2_projection_threads
          WHERE thread_id = ${item.ownerThreadId} AND deleted_at IS NULL
            AND json_extract(payload_json, '$.lineage.relationshipToParent') IS NOT 'subagent'
            AND json_type(payload_json, '$.delegatedFrom') IS NOT 'object'
          ON CONFLICT (channel, item_id, transition, sha) DO NOTHING
        `;
        const slack = settings && item.source?.slack && slackNotice(item, notice.transition);
        if (slack && settings) {
          const [owner] = yield* sql<{ project_id: ProjectId }>`
            SELECT project_id FROM orchestration_v2_projection_threads
            WHERE thread_id = ${item.ownerThreadId} AND deleted_at IS NULL
              AND json_extract(payload_json, '$.lineage.relationshipToParent') IS NOT 'subagent'
              AND json_type(payload_json, '$.delegatedFrom') IS NOT 'object'
          `;
          if (!owner) continue;
          const transport = resolveProjectSettings(settings, owner.project_id).settings
            .slackCompletionPings;
          if (
            transport === "off" ||
            item.source?.slack?.workspace !==
              resolveProjectSettings(settings, owner.project_id).settings.slackCompletionWorkspace
          )
            continue;
          yield* sql`
            INSERT INTO owner_work_notices (channel, item_id, transition, sha, text, created_at, slack_project_id, slack_transport)
            VALUES ('slack', ${item.id}, ${slack.transition}, ${slack.sha}, ${slack.text}, ${now}, ${owner.project_id}, ${transport})
            ON CONFLICT (channel, item_id, transition, sha) DO NOTHING
          `;
        }
      }
    }
    for (const dispatch of state.dispatches) {
      yield* sql`
          INSERT INTO owner_work_dispatches (dispatch_id, owner_thread_id, item_id, revision, kind, status, initial,
            tracked, ended_run_id, reviewer, follow_up)
          VALUES (${dispatch.id}, ${dispatch.ownerThreadId}, ${dispatch.itemId}, ${dispatch.revision}, ${dispatch.kind}, ${dispatch.status}, ${dispatch.initial === true ? 1 : 0},
            1, ${dispatch.endedRunId ?? null}, ${dispatch.reviewer ?? null}, ${dispatch.followUp && dispatch.followUp.sender !== "user" ? yield* encodeFollowUp({ ...dispatch.followUp, sender: dispatch.followUp.sender }) : null})
          ON CONFLICT (dispatch_id) DO UPDATE SET status = excluded.status
        `;
    }
  });

  const sqlError = (operation: string) => (cause: unknown) =>
    Schema.isSchemaError(cause)
      ? PersistenceDecodeError.fromSchemaError(operation, cause)
      : new PersistenceSqlError({ operation, cause });

  const applyRaw = Effect.fn("OwnerWorkStore.applyRaw")(function* <R extends StoreResult>(
    ownerThreadId: string,
    transition: (state: OwnerWorkState) => R,
    settings?: ServerSettings,
  ) {
    const previous = yield* loadRaw(ownerThreadId);
    const result = transition(previous);
    if (result.ok && !result.duplicate) {
      yield* write(result.state, previous, settings);
      if (result.cleared?.length) {
        const now = DateTime.formatIso(yield* DateTime.now);
        for (const notice of clearNotices(result.cleared)) {
          yield* sql`INSERT INTO owner_work_notices(channel,item_id,transition,sha,text,created_at)
            VALUES ('queue-clear',${notice.itemId},'cleared','',${notice.text},${now})`;
        }
      }
    }
    return result;
  });

  // Display-only deliveries never enter the dispatch queue or the owner wake stream.
  const roadmapChanges = yield* PubSub.unbounded<string>();
  const signalDelivery = yield* startDelivery((owner) => PubSub.publish(roadmapChanges, owner));
  const delegate = Effect.fn("OwnerWorkStore.delegate")(
    function* (
      owner: string,
      id: string | null,
      dependencies?: readonly string[],
      create?: { childThreadId?: ThreadId | null; title: string; event: DeliveryEvent },
      report?: DeliveryEvent,
    ) {
      const now = DateTime.formatIso(yield* DateTime.now);
      const [project] =
        create && id
          ? yield* sql<{
              cwd: string;
            }>`SELECT p.workspace_root cwd FROM orchestration_v2_projection_threads t JOIN projection_projects p ON p.project_id=t.project_id WHERE t.thread_id=${owner}`
          : [];
      const base = project ? yield* deliveryBase(project.cwd) : undefined;
      const result = yield* sql.withTransaction(
        Effect.gen(function* () {
          const [row] =
            id === null
              ? []
              : yield* sql<{
                  loop_json: string;
                }>`SELECT loop_json FROM roadmap_delegates WHERE owner_thread_id=${owner} AND item_id=${id}`;
          if (row && create) return null;
          if (dependencies?.length) {
            const edges = yield* sql<{
              item_id: string;
              dependencies: string;
            }>`SELECT item_id,dependencies FROM roadmap_delegates WHERE owner_thread_id=${owner} UNION ALL SELECT item_id,'[]' AS dependencies FROM owner_work_items WHERE owner_thread_id=${owner}`;
            const graph = new Map<string, readonly string[]>();
            for (const edge of edges)
              graph.set(edge.item_id, yield* decodeDependencies(edge.dependencies));
            const seen = new Set<string>();
            const pending = [...dependencies];
            for (const key of pending) {
              if (key === id || !graph.has(key))
                return yield* new PersistenceSqlError({
                  operation: "Unknown, self or cyclic roadmap dependency",
                  cause: key,
                });
              if (seen.has(key)) continue;
              seen.add(key);
              pending.push(...(graph.get(key) ?? []));
            }
          }
          if (id === null || (!row && !create)) return null;
          const event = create?.event ?? report;
          if (!event) return null;
          const loop = row ? yield* decodeLoop(row.loop_json) : null;
          const result =
            event.type === "code_ready" &&
            loop?.headSha === event.sha &&
            (loop.stage === "ci" || loop.stage === "done")
              ? { ok: true as const, duplicate: true, loop, requiredStep: requiredStep(loop) }
              : reduceDeliveryLoop(loop, event, now);
          if (!result.ok) return result;
          const json = yield* encodeLoop(
            base ? { ...result.loop, deliveryBase: base } : result.loop,
          );
          const deps = yield* encodeDependencies([...new Set(dependencies)]);
          if (create) {
            yield* sql`INSERT INTO roadmap_delegates VALUES(${id},${owner},${create.title},${now},${json},${deps},json_object('coding',${now}),${create.childThreadId ?? null})`;
          } else if (!result.duplicate || dependencies !== undefined) {
            yield* sql`UPDATE roadmap_delegates SET loop_json=${json}, dependencies=coalesce(${dependencies === undefined ? null : deps},dependencies),stages=CASE WHEN ${result.duplicate ? 1 : 0}=1 THEN stages ELSE json_set(stages,${"$." + result.loop.stage},${now}) END WHERE item_id=${id} AND owner_thread_id=${owner}`;
          }
          return result;
        }),
      );
      if (result?.ok) {
        yield* PubSub.publish(roadmapChanges, owner);
        if (!result.duplicate) yield* signalDelivery;
      }
      return result;
    },
    Effect.mapError((cause) => new PersistenceSqlError({ operation: "roadmapDelegate", cause })),
  );
  const listRoadmap = Effect.fn("OwnerWorkStore.listRoadmap")(function* (owner?: string) {
    const rows = yield* sql<
      Omit<
        RoadmapItem,
        "dependsOn" | "project" | "ticket" | "ownerArchived" | "loop" | "loopUnreadable"
      > & {
        loopJson: string | null;
        ownerArchived: 0 | 1;
        projectId: ProjectId | null;
        projectTitle: string | null;
        ticketKey: string | null;
        ticketUrl: string | null;
      }
    >`
        SELECT w.item_id AS id, w.title, w.status, w.dependency_key AS "waitsOn",
          l.loop_json AS "loopJson",
          t.thread_id AS "threadId", (t.archived_at IS NOT NULL) AS "ownerArchived",
          t.project_id AS "projectId", p.title AS "projectTitle",
          COALESCE(w.created_at, m.created_at) AS "createdAt", w.updated_at AS "updatedAt",
          COALESCE(json_extract(k.record_json, '$.displayKey'), json_extract(k.record_json, '$.key')) AS "ticketKey",
          json_extract(k.record_json, '$.url') AS "ticketUrl"
        FROM owner_work_items w
        LEFT JOIN owner_work_loops l USING (item_id)
        LEFT JOIN orchestration_v2_projection_threads t ON t.thread_id = w.owner_thread_id
        LEFT JOIN projection_projects p ON p.project_id = t.project_id
        LEFT JOIN orchestration_v2_projection_messages m
          ON m.message_id = w.source_message_id AND m.thread_id = w.owner_thread_id
        LEFT JOIN task_tickets k ON k.task_id = json_array(t.project_id, w.item_id)
        WHERE t.deleted_at IS NULL
          ${owner === undefined ? sql`` : sql`AND w.owner_thread_id = ${owner}`}
        ORDER BY p.title, w.owner_thread_id, w.seq
      `.pipe(
      Effect.mapError((cause) => new PersistenceSqlError({ operation: "listRoadmap", cause })),
    );
    const delegates = yield* sql<{
      id: string;
      title: string;
      threadId: ThreadId;
      createdAt: string;
      loopJson: string;
      dependencies: string;
      stages: string;
      childThreadId: ThreadId | null;
      childStatus: string | null;
      archived: number;
      projectId: ProjectId | null;
      projectTitle: string | null;
    }>`
 SELECT d.item_id AS id,d.title,d.owner_thread_id AS "threadId",d.created_at AS "createdAt",d.loop_json AS "loopJson",d.dependencies,d.stages,coalesce(s.child_thread_id,d.child_thread_id) AS "childThreadId",s.status AS "childStatus", (t.archived_at IS NOT NULL) AS archived,t.project_id AS "projectId",p.title AS "projectTitle"
 FROM roadmap_delegates d LEFT JOIN orchestration_v2_projection_subagents s ON s.subagent_id=d.item_id AND s.thread_id=d.owner_thread_id
 LEFT JOIN orchestration_v2_projection_threads t ON t.thread_id=d.owner_thread_id LEFT JOIN projection_projects p ON p.project_id=t.project_id
 WHERE t.deleted_at IS NULL ${owner === undefined ? sql`` : sql`AND d.owner_thread_id=${owner}`}`.pipe(
      Effect.mapError((cause) => new PersistenceSqlError({ operation: "roadmapDelegates", cause })),
    );
    const passive = yield* Effect.forEach(
      delegates,
      ({ dependencies, stages, loopJson, archived, projectId, projectTitle, ...row }) =>
        Effect.gen(function* () {
          const { loop, ...marker } = yield* readLoop(loopJson);
          return {
            ...row,
            ...marker,
            ownerArchived: !!archived,
            project: projectId ? { id: projectId, title: projectTitle ?? projectId } : null,
            waitsOn: null,
            ticket: null,
            updatedAt: loop?.updatedAt ?? row.createdAt,
            loop: loop ? loopView(loop) : null,
            dependsOn: yield* decodeDependencies(dependencies).pipe(
              Effect.mapError(
                (cause) => new PersistenceSqlError({ operation: "decodeDependencies", cause }),
              ),
            ),
            stageTimestamps: yield* decodeStages(stages).pipe(
              Effect.mapError(
                (cause) => new PersistenceSqlError({ operation: "decodeStages", cause }),
              ),
            ),
            status:
              loop?.stage === "done"
                ? "completed"
                : row.childStatus === "cancelled"
                  ? "cancelled"
                  : !loop || row.childStatus === "failed" || row.childStatus === "interrupted"
                    ? "stalled"
                    : "active",
          } satisfies RoadmapItem;
        }),
    );
    const regular = yield* Effect.forEach(
      rows,
      ({ projectId, projectTitle, ticketKey, ticketUrl, loopJson, ...row }) =>
        Effect.gen(function* () {
          const { loop, ...marker } = yield* readLoop(loopJson);
          return {
            ...row,
            ...marker,
            dependsOn: [],
            loop: loop ? loopView(loop) : null,
            ownerArchived: row.ownerArchived === 1,
            project:
              projectId === null ? null : { id: projectId, title: projectTitle ?? projectId },
            ticket: ticketKey === null ? null : { key: ticketKey, url: ticketUrl },
          };
        }),
    );
    return [...regular, ...passive];
  });

  return OwnerWorkStore.of({
    delegate,
    refreshDelegate: Effect.fn("OwnerWorkStore.refreshDelegate")((owner, id) =>
      sql`SELECT 1 FROM roadmap_delegates WHERE item_id=${id} AND owner_thread_id=${owner}`.pipe(
        Effect.flatMap((rows) =>
          rows.length
            ? PubSub.publish(roadmapChanges, owner).pipe(Effect.andThen(signalDelivery))
            : Effect.void,
        ),
        Effect.asVoid,
        Effect.mapError(
          (cause) => new PersistenceSqlError({ operation: "refreshDelegate", cause }),
        ),
      ),
    ),
    changes: Stream.fromPubSub(committed),
    hasAssigner: Effect.fn("OwnerWorkStore.hasAssigner")(function* (owner, sender) {
      const cutoff = DateTime.formatIso(DateTime.subtract(yield* DateTime.now, { hours: 24 }));
      const rows = yield* sql`
        SELECT 1 FROM owner_work_items
        WHERE owner_thread_id = ${owner} AND source_sender = ${sender}
          AND (status IN ('ready','active','blocked','paused')
            OR (status = 'completed' AND accepted_at >= ${cutoff}))
        LIMIT 1
      `.pipe(
        Effect.mapError(
          (cause) => new PersistenceSqlError({ operation: "ownerWorkAssigner", cause }),
        ),
      );
      return rows.length > 0;
    }),
    acceptedAt: Effect.fn("OwnerWorkStore.acceptedAt")(function* (itemId) {
      const rows = yield* sql<{ readonly accepted_at: string | null }>`
        SELECT accepted_at FROM owner_work_items WHERE item_id = ${itemId} AND status = 'completed'
      `.pipe(
        Effect.mapError(
          (cause) => new PersistenceSqlError({ operation: "ownerWorkAcceptedAt", cause }),
        ),
      );
      return rows[0]?.accepted_at ?? null;
    }),
    listRoadmap,
    watchRoadmap: Stream.unwrap(
      Effect.gen(function* () {
        // Subscribe before reading so a commit during the snapshot cannot be missed.
        const subscription = yield* PubSub.subscribe(committed);
        const extra = yield* PubSub.subscribe(roadmapChanges);
        const items = yield* listRoadmap();
        const previous = Map.groupBy(items, (item) => item.threadId);
        // A missing thread projection leaves only item IDs to match on the first upsert.
        const unlinked = new Map(previous.get(null)?.map((item) => [item.id, item]));
        previous.delete(null);
        return Stream.concat(
          Stream.make({ type: "snapshot" as const, items }),
          Stream.merge(Stream.fromSubscription(subscription), Stream.fromSubscription(extra)).pipe(
            Stream.mapEffect((owner) =>
              Effect.map(listRoadmap(owner), (rows) => ({
                type: "upsert" as const,
                ownerThreadId: ThreadId.make(owner),
                items: rows,
              })),
            ),
            Stream.filter(({ ownerThreadId, items: rows }) => {
              const last = previous.get(ownerThreadId) ?? rows.map((row) => unlinked.get(row.id));
              for (const row of rows) unlinked.delete(row.id);
              if (rows.length === 0) previous.delete(ownerThreadId);
              else previous.set(ownerThreadId, rows);
              return !Equal.equals(last, rows);
            }),
          ),
        );
      }),
    ),
    load: Effect.fn("OwnerWorkStore.load")(function* (ownerThreadId) {
      return yield* loadRaw(ownerThreadId).pipe(Effect.mapError(sqlError("loadOwnerWork")));
    }),
    pendingClears: Effect.fn("OwnerWorkStore.pendingClears")(function* (owner?: string) {
      return yield* sql<{ id: number; threadId: ThreadId; text: string }>`
      SELECT n.id, n.text, w.source_sender AS threadId FROM owner_work_notices n
      JOIN owner_work_items w USING (item_id)
      WHERE n.channel = 'queue-clear' AND n.wake_thread_id IS NULL
        AND w.source_sender <> 'user' AND w.source_sender <> w.owner_thread_id
        ${owner === undefined ? sql`` : sql`AND w.owner_thread_id = ${owner}`}
      ORDER BY n.id`.pipe(
        Effect.mapError((cause) => new PersistenceSqlError({ operation: "pendingClears", cause })),
      );
    }),
    pendingSlack: Effect.fn("OwnerWorkStore.pendingSlack")(function* (owner) {
      return yield* sql<SlackWake>`
        SELECT n.id, n.text, n.slack_transport AS transport, n.slack_project_id AS projectId,
          w.slack_workspace AS workspace, w.slack_channel AS channel, w.slack_thread_ts AS threadTs
        FROM latest_owner_work_notices n JOIN owner_work_items w USING (item_id)
        WHERE n.channel = 'slack' AND n.wake_thread_id IS NULL AND n.sent_ts IS NULL AND n.refusal_reason IS NULL
          ${owner === undefined ? sql`` : sql`AND w.owner_thread_id = ${owner}`}
        ORDER BY n.id
      `.pipe(
        Effect.mapError((cause) => new PersistenceSqlError({ operation: "pendingSlack", cause })),
      );
    }),
    markWoken: Effect.fn("OwnerWorkStore.markWoken")(function* (id, threadId) {
      yield* sql`UPDATE owner_work_notices SET wake_thread_id = ${threadId}
        WHERE channel IN ('slack','queue-clear') AND id = ${id} AND wake_thread_id IS NULL`.pipe(
        Effect.mapError((cause) => new PersistenceSqlError({ operation: "markWoken", cause })),
      );
    }),
    finishNotice: Effect.fn("OwnerWorkStore.finishNotice")(
      function* (id, threadId, projectId, outcome) {
        const ts = "ts" in outcome ? outcome.ts : null;
        const reason = "reason" in outcome ? outcome.reason : null;
        const rows = yield* sql`
        UPDATE owner_work_notices SET sent_ts = ${ts}, refusal_reason = ${reason}
        WHERE channel = 'slack' AND id = ${id} AND wake_thread_id = ${threadId} AND slack_project_id = ${projectId}
          AND ((sent_ts IS NULL AND refusal_reason IS NULL) OR (sent_ts IS ${ts} AND refusal_reason IS ${reason}))
        RETURNING id
      `.pipe(
          Effect.mapError((cause) => new PersistenceSqlError({ operation: "finishNotice", cause })),
        );
        return rows.length === 1;
      },
    ),
    apply: Effect.fn("OwnerWorkStore.apply")(function* (ownerThreadId, transition, settings) {
      const result = yield* sql
        .withTransaction(applyRaw(ownerThreadId, transition, settings))
        .pipe(Effect.mapError(sqlError("applyOwnerWork")));
      yield* publish([result], [ownerThreadId]);
      return result;
    }),
    applyUserAdmission: Effect.fn("OwnerWorkStore.applyUserAdmission")(
      function* (ownerThreadId, transition) {
        const result = yield* sql
          .withTransaction(
            Effect.gen(function* () {
              const busy = yield* sql`
          SELECT 1 FROM orchestration_v2_projection_runs
          WHERE thread_id = ${ownerThreadId}
            AND status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
          LIMIT 1
        `;
              return yield* applyRaw(ownerThreadId, (state) =>
                transition(state, busy.length === 0),
              );
            }),
          )
          .pipe(Effect.mapError(sqlError("applyOwnerWorkUserAdmission")));
        yield* publish([result], [ownerThreadId]);
        return result;
      },
    ),
    resolveDependency: Effect.fn("OwnerWorkStore.resolveDependency")(
      function* (dependency, actor, owner) {
        const resolve = Effect.gen(function* () {
          const items = yield* sql<{ readonly owner_thread_id: string; readonly item_id: string }>`
          SELECT owner_thread_id, item_id FROM owner_work_items
          WHERE (status = 'blocked' OR (status = 'paused' AND held_status = 'blocked'))
            AND dependency_key = ${dependencyKey(dependency)}
            ${owner === undefined ? sql`` : sql`AND owner_thread_id = ${owner}`}
          ORDER BY owner_thread_id, seq
        `;
          const results = yield* Effect.forEach(items, (row) =>
            applyRaw(row.owner_thread_id, (state) =>
              dependencyResolved(state, { actor, dependency, itemId: row.item_id }),
            ),
          );
          return { owners: items.map((row) => row.owner_thread_id), results };
        });
        const { owners, results } = yield* sql
          .withTransaction(resolve)
          .pipe(Effect.mapError(sqlError("resolveOwnerWorkDependency")));
        yield* publish(results, owners);
        return results;
      },
    ),
    dueHint,
    timedWaits: sql<{ dueAt: string }>`
      SELECT DISTINCT substr(dependency_key, 6) AS dueAt FROM owner_work_items
      WHERE dependency_key GLOB 'time:*'
        AND (status = 'blocked' OR (status = 'paused' AND held_status = 'blocked'))
      ORDER BY dueAt
    `.pipe(
      Effect.mapError(
        (cause) => new PersistenceSqlError({ operation: "timedOwnerWorkDependencies", cause }),
      ),
    ),
    blockedDependencies: Effect.fn("OwnerWorkStore.blockedDependencies")(function* () {
      const rows = yield* sql<{
        readonly owner_thread_id: string;
        readonly dependency_json: string;
      }>`
        SELECT owner_thread_id, dependency_json FROM owner_work_items
        WHERE (status = 'blocked' OR (status = 'paused' AND held_status = 'blocked'))
          AND dependency_json IS NOT NULL AND dependency_key NOT LIKE 'user:%' AND dependency_key NOT GLOB 'time:*'
      `.pipe(Effect.mapError(sqlError("blockedOwnerWorkDependencies")));
      return yield* Effect.forEach(rows, (row) =>
        decodeDependency(row.dependency_json).pipe(
          Effect.map((dependency) => ({ ownerThreadId: row.owner_thread_id, dependency })),
          Effect.mapError(sqlError("blockedOwnerWorkDependencies")),
        ),
      );
    }),
    pendingClaims: Effect.fn("OwnerWorkStore.pendingClaims")(function* () {
      const rows = yield* sql<{
        readonly owner_thread_id: string;
        readonly pending_run_id: string;
      }>`
        SELECT owner_thread_id, pending_run_id FROM owner_work_items
        WHERE status IN ('active', 'blocked', 'stalled') AND pending_run_id IS NOT NULL
        ORDER BY owner_thread_id, seq
      `.pipe(
        Effect.mapError(
          (cause) => new PersistenceSqlError({ operation: "pendingOwnerWorkClaims", cause }),
        ),
      );
      return rows.map((row) => ({ ownerThreadId: row.owner_thread_id, runId: row.pending_run_id }));
    }),
    undispatched: Effect.fn("OwnerWorkStore.undispatched")(function* (target) {
      return yield* sql<{ owner: string; itemId: string }>`
        SELECT w.owner_thread_id AS owner, w.item_id AS itemId FROM owner_work_items w
        WHERE w.status = 'active' AND w.dependency_json IS NULL AND w.pending_run_id IS NULL
          ${target === undefined ? sql`` : sql`AND w.owner_thread_id = ${target}`}
          AND NOT EXISTS (SELECT 1 FROM owner_work_dispatches d
            WHERE d.item_id = w.item_id AND d.revision = w.revision)
      `.pipe(
        Effect.mapError((cause) => new PersistenceSqlError({ operation: "undispatched", cause })),
      );
    }),
    recoverIdle: Effect.fn("OwnerWorkStore.recoverIdle")(function* (owner, itemId, settings) {
      const result = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const busy = yield* sql`
          SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ${owner}
            AND status IN ('queued','preparing','starting','running','waiting')
          UNION ALL SELECT 1 FROM orchestration_v2_projection_subagents WHERE thread_id = ${owner}
            AND status NOT IN ('completed','failed','cancelled','interrupted')
          UNION ALL SELECT 1 FROM orchestration_v2_projection_runtime_requests
            WHERE thread_id = ${owner} AND status = 'pending' LIMIT 1
        `;
            if (busy.length) return;
            return yield* applyRaw(owner, (state) => recoverUndispatched(state, itemId), settings);
          }),
        )
        .pipe(Effect.mapError(sqlError("recoverIdle")));
      if (result) yield* publish([result], [owner]);
      return result;
    }),
    activeDeliveries: Effect.fn("OwnerWorkStore.activeDeliveries")(function* (target) {
      return yield* sql<{
        owner: string;
        target: string;
        dispatchId: string;
        messageId: string;
        taskId: string | null;
      }>`
        SELECT d.owner_thread_id AS owner, COALESCE(d.reviewer, d.owner_thread_id) AS target,
          d.dispatch_id AS dispatchId,
          CASE WHEN d.kind = 'task' THEN substr(d.dispatch_id, length(d.item_id || '#' || d.revision || '@task:') + 1) END AS taskId,
          CASE WHEN d.kind = 'source' THEN w.source_message_id
            ELSE COALESCE(json_extract(d.follow_up, '$.messageId'), 'owner-work-message:' || d.dispatch_id)
          END AS messageId
        FROM owner_work_dispatches d JOIN owner_work_items w ON w.item_id = d.item_id
        WHERE w.status = 'active' AND w.revision = d.revision AND d.tracked = 1 AND d.status IN ('sent', 'claimed')
          ${target === undefined ? sql`` : sql`AND COALESCE(d.reviewer, d.owner_thread_id) = ${target}`}
          AND d.rowid = (SELECT MAX(rowid) FROM owner_work_dispatches
                         WHERE item_id = d.item_id AND revision = d.revision)
      `.pipe(
        Effect.mapError(
          (cause) => new PersistenceSqlError({ operation: "activeOwnerDeliveries", cause }),
        ),
      );
    }),
    pendingDispatches: Effect.fn("OwnerWorkStore.pendingDispatches")(function* () {
      const rows = yield* sql<DispatchRow>`
        SELECT * FROM owner_work_dispatches WHERE status IN ('pending', 'claimed')
      `.pipe(
        Effect.mapError(
          (cause) => new PersistenceSqlError({ operation: "pendingOwnerWorkDispatches", cause }),
        ),
      );
      return yield* Effect.forEach(rows, toDispatch).pipe(
        Effect.mapError(sqlError("pendingOwnerWorkDispatches")),
      );
    }),
  });
});

export const layer = Layer.effect(OwnerWorkStore, make);

export const OWNER_WORK_CONTEXT_KEY = "t3_owner_work";

export const checkpointEntries = Effect.fn("OwnerWork.checkpointEntries")(function* (
  store: OwnerWorkStore["Service"],
  threadId: string,
) {
  const state = yield* store
    .load(threadId)
    .pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Failed to read owner work checkpoint", { cause }).pipe(Effect.as(null)),
      ),
    );
  const text = state === null ? "" : ownerWorkCheckpoint(state);
  return text === ""
    ? []
    : [{ key: OWNER_WORK_CONTEXT_KEY, text, updatedAt: DateTime.formatIso(yield* DateTime.now) }];
});
