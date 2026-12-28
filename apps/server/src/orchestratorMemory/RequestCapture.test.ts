import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  MessageId,
  type OrchestrationV2ConversationMessage,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as ApplicationEvents from "../persistence/OrchestrationEventStore.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Memory from "./OrchestratorMemoryStore.ts";
import * as RequestCapture from "./RequestCapture.ts";

const ownerThreadId = ThreadId.make("main");
const project = ThreadId.make("project-main");
const testLayer = Layer.merge(RequestCapture.layer, Memory.layer).pipe(
  Layer.provide(ApplicationEvents.layer),
  Layer.provide(
    ServerSettings.layerTest({
      globalMainThreadId: ownerThreadId,
      projectMainThreadIds: { [ProjectId.make("project")]: project },
    }),
  ),
  Layer.provideMerge(Sqlite.layerMemory),
);

const submit = Effect.fn("test.submit")(function* (
  id: string,
  fields: Partial<OrchestrationV2ConversationMessage> = {},
) {
  const events = yield* EventStore.EventStoreV2;
  const sql = yield* SqlClient.SqlClient;
  const now = yield* DateTime.now;
  const threadId = fields.threadId ?? ownerThreadId;
  yield* sql.withTransaction(
    events.append({
      events: [
        {
          id: EventId.make(id),
          type: "message.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: MessageId.make(id),
            threadId,
            role: "user",
            createdBy: "user",
            creationSource: "web",
            text: "change Atlantis",
            runId: null,
            nodeId: null,
            streaming: false,
            attachments: [],
            createdAt: now,
            updatedAt: now,
            ...fields,
          },
        },
      ],
    }),
  );
});

it.effect(
  "captures accepted user messages once on their owning main and rolls back with intake",
  () =>
    Effect.gen(function* () {
      const memory = yield* Memory.OrchestratorMemoryStore;
      const sql = yield* SqlClient.SqlClient;
      yield* Effect.flip(
        sql.withTransaction(submit("aborted").pipe(Effect.andThen(Effect.fail("abort")))),
      );
      yield* submit("one", { text: "  change   \nAtlantis " + "x".repeat(180) });
      yield* submit("retry", { id: MessageId.make("one") });
      yield* submit("two", {
        threadId: project,
        creationSource: "mobile",
        text: "[T3 Code: agent] hi",
      });
      const [first, ...rest] = yield* memory.list(ownerThreadId);
      assert.deepEqual(rest, []);
      assert.include(first, {
        kind: "request",
        createdBy: "system",
        sourceMessageId: MessageId.make("one"),
        status: "requested",
        subject: "change Atlantis " + "x".repeat(144),
        steeredAt: null,
      });
      assert.deepEqual(
        (yield* memory.list(project)).map((entry) => entry.subject),
        ["[T3 Code: agent] hi"],
      );
    }).pipe(Effect.provide(testLayer)),
);

it.effect("answering a question clears all its automatic steers in the same transaction", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const sql = yield* SqlClient.SqlClient;
    yield* submit("deck", { text: "Send the deck to Aki today unless Cognition replies" });
    yield* memory.save({
      ownerThreadId,
      actor: "agent",
      subject: "other work",
      status: "in_progress",
    });
    yield* submit("question", { text: "Replace #1 with a status check" });
    const before = yield* memory.list(ownerThreadId);
    assert.deepEqual(
      before.map((entry) => entry.steeredToSeq),
      [3, null, null],
    );
    const answer = memory.save({
      ownerThreadId,
      sourceMessageId: MessageId.make("question"),
      actor: "agent",
      status: "done",
      evidence: { kind: "response", ref: "answer" },
    });
    yield* Effect.flip(sql.withTransaction(answer.pipe(Effect.andThen(Effect.fail("abort")))));
    assert.deepEqual(yield* memory.list(ownerThreadId), before);
    yield* answer;
    const after = yield* memory.list(ownerThreadId);
    for (const [index, prior] of before.slice(0, 1).entries()) {
      const cleared = after[index];
      assert.isDefined(cleared);
      assert.notEqual(cleared.updatedAt, prior.updatedAt);
      assert.deepEqual(cleared, {
        ...prior,
        steeredToSeq: null,
        steeredAt: null,
        statusReason: null,
        updatedAt: cleared.updatedAt,
      });
    }
    assert.equal(after[2]?.status, "done");
  }).pipe(Effect.provide(testLayer)),
);

it.effect("dismissal clears automatic steers and preserves manually edited reasons", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const base = { ownerThreadId, actor: "agent" } as const;
    yield* submit("first");
    yield* memory.save({ ...base, subject: "second" });
    yield* submit("thanks");
    const edited = yield* memory.save({ ...base, seq: 1, statusReason: "waiting for Aki" });
    yield* memory.resolve({ ...base, seq: 3, status: "dismissed" });
    const entries = yield* memory.list(ownerThreadId);
    assert.deepEqual(entries[0], edited);
    assert.include(entries[1], { steeredToSeq: null, steeredAt: null, statusReason: null });
  }).pipe(Effect.provide(testLayer)),
);

it.effect(
  "cancelling a question through the user control clears the original request's steer",
  () =>
    Effect.gen(function* () {
      const memory = yield* Memory.OrchestratorMemoryStore;
      yield* submit("deck", { text: "Send the deck to Aki" });
      yield* submit("question", { text: "Replace #1 with a status check" });
      const [deck, question] = yield* memory.list(ownerThreadId);
      assert.equal(deck?.steeredToSeq, 2);
      assert.isDefined(question);
      const cancelled = yield* memory.control({
        threadId: ownerThreadId,
        id: question.id,
        expectedUpdatedAt: question.updatedAt,
        action: { type: "cancel" },
      });
      assert.include(cancelled, { status: "cancelled", statusReason: "cancelled by user" });
      assert.include((yield* memory.list(ownerThreadId))[0], {
        status: "requested",
        steeredToSeq: null,
        steeredAt: null,
        statusReason: null,
      });
    }).pipe(Effect.provide(testLayer)),
);

it.effect("agent cancellation clears automatic steers but retains manual reasons", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const base = { ownerThreadId, actor: "agent" } as const;
    yield* submit("first");
    yield* memory.save({ ...base, subject: "second" });
    yield* submit("question");
    const edited = yield* memory.save({ ...base, seq: 1, statusReason: "waiting for Aki" });
    const citedUserMessageId = MessageId.make("cancel");
    yield* memory.save({
      ...base,
      seq: 3,
      status: "cancelled",
      citedUserMessageId,
      evidence: { kind: "receipt", ref: citedUserMessageId },
    });
    const entries = yield* memory.list(ownerThreadId);
    assert.deepEqual(entries[0], edited);
    assert.include(entries[1], { steeredToSeq: null, steeredAt: null, statusReason: null });
  }).pipe(Effect.provide(testLayer)),
);

it.effect("superseding a request preserves the steer to it", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    yield* submit("original");
    yield* submit("new-work", { text: "Replace #1 with new work" });
    yield* submit("replacement");
    const [steered] = yield* memory.list(ownerThreadId);
    assert.equal(steered?.steeredToSeq, 2);
    yield* memory.resolve({
      ownerThreadId,
      actor: "agent",
      seq: 2,
      status: "superseded",
      links: { supersededBySeq: 3 },
    });
    assert.deepEqual((yield* memory.list(ownerThreadId))[0], steered);
  }).pipe(Effect.provide(testLayer)),
);

it.effect("keeps steers to real requests while open and after completion with a receipt", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    yield* submit("original");
    yield* submit("new-work", { text: "Replace #1 with new work" });
    const [steered] = yield* memory.list(ownerThreadId);
    assert.equal(steered?.steeredToSeq, 2);
    yield* memory.resolve({
      ownerThreadId,
      actor: "agent",
      seq: 2,
      status: "done",
      evidence: { kind: "receipt", ref: "sent" },
    });
    assert.deepEqual((yield* memory.list(ownerThreadId))[0], steered);
  }).pipe(Effect.provide(testLayer)),
);

it.effect("commits messages when a memory statement fails", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const events = yield* EventStore.EventStoreV2;
    const sql = yield* SqlClient.SqlClient;
    yield* sql`
      CREATE TEMP TRIGGER fail_memory BEFORE INSERT ON orchestrator_memory
      WHEN NEW.source_message_id = 'failed'
      BEGIN SELECT RAISE(ABORT, 'injected memory failure'); END
    `;
    yield* submit("failed");
    const stored = yield* events.read({ threadId: ownerThreadId }).pipe(Stream.runCollect);
    assert.deepEqual(
      stored.map(({ event }) => event.id),
      ["failed"],
    );
    assert.deepEqual(yield* memory.list(ownerThreadId), []);

    yield* memory.save({ ownerThreadId, actor: "agent", subject: "first" });
    yield* memory.save({ ownerThreadId, actor: "agent", subject: "second" });
    yield* sql`
      CREATE TEMP TRIGGER fail_steer BEFORE UPDATE ON orchestrator_memory
      WHEN OLD.seq = 1
      BEGIN SELECT RAISE(ABORT, 'injected steer failure'); END
    `;
    yield* submit("next", { text: "Change #1 to next" });
    const entries = yield* memory.list(ownerThreadId);
    assert.deepEqual(
      entries.map((entry) => entry.steeredToSeq),
      [null, null, null],
    );
    assert.equal(entries[2]?.sourceMessageId, "next");
  }).pipe(Effect.provide(testLayer)),
);

it.effect("ignores automation, peers, tool messages, non-owners and controls", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const task = ThreadId.make("task");
    yield* submit("other", { threadId: task });
    yield* submit("agent", { createdBy: "agent", text: "[Telegram] from the user" });
    yield* submit("peer", { senderThreadId: task });
    yield* submit("linked", {
      linkedSender: { threadId: task, environmentId: EnvironmentId.make("other"), title: "peer" },
    });
    yield* submit("tool", { creationSource: "mcp" });
    yield* submit("scheduled", { scheduledTaskId: ScheduledTaskId.make("schedule") });
    yield* submit("wake", { creationSource: "server", createdBy: "system" });
    yield* submit("slash", { text: "  /compact" });
    yield* submit("control", { text: " !work pause 1" });
    assert.deepEqual(yield* memory.list(task), []);
    assert.deepEqual(yield* memory.list(ownerThreadId), []);
  }).pipe(Effect.provide(testLayer)),
);

it.effect("records only the first steer until a save and never changes a status", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    const base = { ownerThreadId, actor: "agent" } as const;
    yield* submit("first");
    yield* memory.save({ ...base, seq: 1, status: "in_progress" });
    yield* memory.save({ ...base, subject: "later", status: "deferred" });
    yield* memory.save({
      ...base,
      subject: "answered",
      status: "done",
      evidence: { kind: "response", ref: "answer" },
    });
    yield* submit("second", { text: "Revise #1 to use v2" });
    yield* submit("third", { text: "Replace #4 with v3" });
    const entries = yield* memory.list(ownerThreadId);
    assert.deepEqual(
      entries.map((entry) => [entry.status, entry.steeredToSeq]),
      [
        ["in_progress", 4],
        ["deferred", null],
        ["done", null],
        ["requested", 5],
        ["requested", null],
      ],
    );
    assert.equal(entries[0]?.statusReason, "steered to #4 on 1970-01-01");
    yield* memory.save({ ...base, seq: 1, action: "edit" });
    yield* submit("duplicate", { id: MessageId.make("third") });
    assert.equal((yield* memory.list(ownerThreadId))[0]?.steeredToSeq, 4);
    yield* submit("fourth", { text: "Change #1 to v4" });
    const after = yield* memory.list(ownerThreadId);
    assert.equal(after[0]?.steeredToSeq, 6);
    assert.equal(after[0]?.status, "in_progress");
    assert.deepEqual(after[3], entries[3]);
  }).pipe(Effect.provide(testLayer)),
);

it.effect("leaves answered requests alone even on explicit replacement", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const memory = yield* Memory.OrchestratorMemoryStore;
    yield* submit("original");
    yield* sql`INSERT INTO orchestration_v2_projection_messages (message_id,thread_id,role,streaming,created_at,updated_at,payload_json) VALUES ('answer',${ownerThreadId},'assistant',0,'1970-01-01T00:00:01.000Z','1970-01-01T00:00:01.000Z','{}')`;
    yield* submit("replacement", { text: "Replace #1 with new work" });
    assert.equal((yield* memory.list(ownerThreadId))[0]?.steeredToSeq, null);
  }).pipe(Effect.provide(testLayer)),
);
it.effect("status questions never create or steer requests, while polite requests do", () =>
  Effect.gen(function* () {
    const memory = yield* Memory.OrchestratorMemoryStore;
    yield* submit("work", { text: "Send the deck to Aki" });
    const before = yield* memory.list(ownerThreadId);
    for (const [index, text] of [
      "ok nice so now this dmg is good to go?",
      "wait what?!",
      "r we done",
      "Back to offline reports. What is still open?",
      "yo, bro any updates?",
      "any updates?",
      "did we send the deck?",
      "have we sent out the stuff to aki",
      "What's the status?",
      "Is it done?",
      "Is the deployment ready?",
      "Can we deploy yet?",
      "thanks!",
      "",
      "   ",
    ].entries())
      yield* submit(`question:${index}`, { text });
    assert.deepEqual(yield* memory.list(ownerThreadId), before);
    for (const [index, text] of [
      "wait what? Build it.",
      "r we done? Send it now.",
      "Back to offline reports. Build it.",
      "ok build it",
      "Can you send the deck?",
      "Could you fix the issue?",
      "Would you deploy it?",
      "Do not deploy until tests pass",
      "Have Alex send the deck",
      "Did we send it? If not, send it now.",
    ].entries())
      yield* submit(`request:${index}`, { text });
    assert.equal((yield* memory.list(ownerThreadId)).length, 11);
    assert.deepEqual((yield* memory.list(ownerThreadId))[0], before[0]);
  }).pipe(Effect.provide(testLayer)),
);
