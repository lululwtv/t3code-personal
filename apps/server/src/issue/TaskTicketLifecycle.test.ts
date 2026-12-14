import { assert, describe, it } from "@effect/vitest";
import { IssueTrackerKind, ProjectId } from "@t3tools/contracts";
import {
  IssueTrackerError,
  type IssueTrackerApi,
  type TrackerIssueDetail,
} from "@t3tools/source-control-core/server/IssueTracker";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as TaskTicketPersistence from "../persistence/TaskTickets.ts";
import * as IssueService from "./IssueService.ts";
import * as TaskTicketLifecycle from "./TaskTicketLifecycle.ts";

const projectId = ProjectId.make("project-synthetic");
const at = "2026-12-11T00:00:00.000Z";
const DEV = "acct-dev";
/** Same login as `dev`, different account: a display name or login never identifies a person. */
const IMPOSTER = "acct-imposter";

interface FakeOptions {
  readonly kind?: string;
  readonly scope?: string;
  readonly scopeId?: string;
  /** Jira-style keys carry their project: `${scope}-${n}`. */
  readonly projectKeys?: boolean;
  /** Jira readback: HTML and wiki-special characters come back escaped. */
  readonly escapeBody?: boolean;
}

/** An in-memory, provider-shaped tracker; nothing leaves the process. */
const fakeTracker = (options: FakeOptions = {}) => {
  const kind = IssueTrackerKind.make(options.kind ?? "synthetic");
  const target = {
    cwd: "/tmp/synthetic",
    host: "tracker.test",
    scope: options.scope ?? "ACME",
  };
  const scopeId = options.scopeId ?? `id-${target.scope}`;
  const issues = new Map<string, TrackerIssueDetail>();
  const calls = { create: 0, setState: 0 };
  const faults = {
    /** The create is accepted, then the caller sees a failure. */
    createFails: false,
    /** When set, runs once as the next issue read begins (another writer between steps). */
    onGetIssue: null as Effect.Effect<void> | null,
    /** Accepted creates stay out of listings, like a lagging index. */
    hideFromListing: false,
    /** The close is applied, then the caller sees a failure. */
    setStateFails: false,
    /** The close is rejected without being applied. */
    setStateRejected: false,
    canClose: true,
    signedOut: false,
    /** When set, a create waits here after it was accepted. */
    createGate: null as Deferred.Deferred<void> | null,
    createEntered: null as Deferred.Deferred<void> | null,
    /** An accepted create that lost its priority label: the readback must reject it. */
    dropLabels: false,
    /** When set, the pre-write destination check waits here (a start still in preflight). */
    candidatesGate: null as Deferred.Deferred<void> | null,
    candidatesEntered: null as Deferred.Deferred<void> | null,
    reportIdentity: true,
    /** The tracker's state writes re-check `expected`; off models an adapter that cannot. */
    verifiesExpected: true,
  };
  const states = [
    { category: "open" as const, name: "Todo" },
    { category: "closed" as const, name: "Done", closeReason: "completed" },
    { category: "closed" as const, name: "Won't do", closeReason: "not planned" },
  ] as unknown as TrackerIssueDetail["states"];
  const escape = (body: string) =>
    options.escapeBody
      ? body
          .replace(/</g, "&lt;")
          .replace(/>/g, "&gt;")
          .replace(/([[\]{}_*-])/g, "\\$1")
      : body;
  const identities = new Map<string, { scopeId: string; issueId: string; assigneeIds: string[] }>();
  let nextIssueId = 0;
  const add = (
    key: string,
    fields: {
      title: string;
      body: string;
      assigneeIds?: string[];
      labels?: string[];
      scopeId?: string;
    },
  ) => {
    const assigneeIds = fields.assigneeIds ?? [DEV];
    identities.set(key, {
      scopeId: fields.scopeId ?? scopeId,
      issueId: `issue-${++nextIssueId}`,
      assigneeIds,
    });
    issues.set(key, {
      key,
      displayKey: options.projectKeys ? key : `#${key}`,
      title: fields.title,
      url: `https://tracker.test/${key}`,
      author: null,
      state: states[0]!,
      createdAt: at,
      updatedAt: at,
      closedAt: null,
      assignees: assigneeIds.map(() => ({ login: "dev", name: "Dev", avatarUrl: null })),
      labels: (fields.labels ?? ["priority: P2"]).map((name) => ({ name, color: null })),
      commentCount: 0,
      body: escape(fields.body),
      viewer: "dev",
      viewerPermissions: {
        setState: true,
        comment: true,
        edit: true,
        labels: true,
        assignees: true,
      },
      states,
      comments: [],
      commentsCursor: null,
      events: [],
      linkedPullRequests: [],
    } as unknown as TrackerIssueDetail);
  };
  const hidden = new Set<string>();
  const error = (operation: string) =>
    new IssueTrackerError({ tracker: kind, operation, reason: "failed", detail: "timeout" });
  const read = (key: string): TrackerIssueDetail => {
    const issue = issues.get(key)!;
    return {
      ...issue,
      viewerPermissions: { ...issue.viewerPermissions, setState: faults.canClose },
      identity: faults.reportIdentity ? identities.get(key) : undefined,
    };
  };
  const api = {
    kind,
    get verifiesExpected() {
      return faults.verifiesExpected ? (true as const) : undefined;
    },
    capabilities: {
      create: true,
      edit: true,
      comment: true,
      labels: true,
      assignees: true,
      search: false,
    },
    getViewer: () => (faults.signedOut ? Effect.fail(error("getViewer")) : Effect.succeed("dev")),
    listIssues: () =>
      Effect.succeed({
        items: [...issues.values()].filter((issue) => !hidden.has(issue.key)).reverse(),
        nextCursor: null,
      }),
    getIssue: (input: { key: string }) =>
      Effect.suspend(() => {
        const hook = faults.onGetIssue;
        faults.onGetIssue = null;
        return hook ?? Effect.void;
      }).pipe(
        Effect.andThen(() =>
          issues.has(input.key)
            ? Effect.succeed(read(input.key))
            : Effect.fail(
                new IssueTrackerError({
                  tracker: kind,
                  operation: "getIssue",
                  reason: "not-found",
                  detail: input.key,
                }),
              ),
        ),
      ),
    listCandidates: () =>
      Effect.gen(function* () {
        if (faults.candidatesEntered) yield* Deferred.succeed(faults.candidatesEntered, undefined);
        if (faults.candidatesGate) yield* Deferred.await(faults.candidatesGate);
        return {
          scopeId,
          labels: [{ name: "priority: P2", color: null, description: null }],
          assignees: [
            { login: "dev", id: DEV, accountId: DEV, name: "Dev", avatarUrl: null },
            { login: "dev", id: IMPOSTER, accountId: IMPOSTER, name: "Dev", avatarUrl: null },
          ],
          truncated: false,
        };
      }),
    create: (input: {
      title: string;
      body: string;
      labels: ReadonlyArray<string>;
      assignees: ReadonlyArray<string>;
    }) =>
      Effect.gen(function* () {
        calls.create += 1;
        const key = options.projectKeys
          ? `${target.scope}-${issues.size + 1}`
          : String(issues.size + 1);
        add(key, {
          title: input.title,
          body: input.body,
          assigneeIds: [...input.assignees],
          labels: faults.dropLabels ? [] : [...input.labels],
        });
        if (faults.hideFromListing) hidden.add(key);
        if (faults.createEntered) yield* Deferred.succeed(faults.createEntered, undefined);
        if (faults.createGate) yield* Deferred.await(faults.createGate);
        if (faults.createFails) {
          faults.createFails = false;
          return yield* error("create");
        }
        return { key, displayKey: read(key).displayKey, url: read(key).url };
      }),
    setState: (input: {
      key: string;
      state: string;
      expected?: { issueId: string; scopeId: string; marker?: string };
    }) =>
      Effect.suspend(() => {
        const identity = identities.get(input.key);
        const expected = input.expected;
        // Like the adapters: re-read and refuse before writing to anything but the exact ticket.
        if (
          expected !== undefined &&
          (identity?.issueId !== expected.issueId ||
            identity.scopeId !== expected.scopeId ||
            (expected.marker !== undefined &&
              !issues.get(input.key)!.body.includes(expected.marker)))
        )
          return Effect.fail(error("setState"));
        calls.setState += 1;
        if (faults.setStateRejected) return Effect.fail(error("setState"));
        const issue = issues.get(input.key)!;
        issues.set(input.key, { ...issue, state: states.find((s) => s.name === input.state)! });
        if (faults.setStateFails) {
          faults.setStateFails = false;
          return Effect.fail(error("setState"));
        }
        return Effect.void;
      }),
  } as unknown as IssueTrackerApi;
  return { kind, target, scopeId, api, issues, hidden, calls, faults, add, identities };
};
type Fake = ReturnType<typeof fakeTracker>;

const bindingOf = (
  tracker: Fake,
  extra: Partial<TaskTicketLifecycle.TaskTicketProjectBinding> = {},
) =>
  ({
    projectId,
    tracker: tracker.kind,
    host: tracker.target.host,
    scope: tracker.target.scope,
    scopeId: tracker.scopeId,
    assigneeId: DEV,
    priority: "P2",
    priorityLabel: "priority: P2",
    ...extra,
  }) satisfies TaskTicketLifecycle.TaskTicketProjectBinding;

/** The project's tracker bindings as IssueService sees them; mutable to model binding changes. */
const projectBindings = (trackers: Array<Fake>) =>
  Layer.succeed(IssueService.IssueService, {
    projectTracker: (id: ProjectId, select: { tracker: string; host: string; scope: string }) => {
      const match = trackers.filter(
        (t) =>
          id === projectId &&
          t.kind === select.tracker &&
          t.target.host === select.host &&
          t.target.scope === select.scope,
      );
      return match.length === 1
        ? Effect.succeed({ api: match[0]!.api, target: match[0]!.target })
        : Effect.fail(new Error("unbound") as never);
    },
  } as unknown as IssueService.IssueService["Service"]);

/** A fresh lifecycle (a process start) over the shared disposable database. */
const withLifecycle =
  (trackers: Array<Fake>, bindings: ReadonlyArray<TaskTicketLifecycle.TaskTicketProjectBinding>) =>
  <A, E, R>(
    f: (lifecycle: TaskTicketLifecycle.TaskTicketLifecycle["Service"]) => Effect.Effect<A, E, R>,
  ) =>
    TaskTicketLifecycle.TaskTicketLifecycle.use(f).pipe(
      Effect.provide(
        TaskTicketLifecycle.layer.pipe(
          Layer.provide(
            Layer.merge(
              Layer.succeed(TaskTicketLifecycle.TaskTicketLifecycleSettings, { bindings }),
              projectBindings(trackers),
            ),
          ),
        ),
      ),
    );

const Db = TaskTicketPersistence.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory));

const started = (itemId: string, extra: Partial<TaskTicketLifecycle.TaskStartedEvent> = {}) => ({
  projectId,
  itemId,
  title: `Item ${itemId}`,
  body: "Do it.",
  ...extra,
});
let transitions = 0;
const completed = (itemId: string) =>
  Option.getOrThrow(
    TaskTicketLifecycle.verifiedCompletionFromTransition({
      projectId,
      itemId,
      transitionId: `transition-${++transitions}`,
      to: "completed",
      accepted: true,
      acceptedAt: at,
    }),
  );

const value = <A>(result: TaskTicketLifecycle.TaskTicketLifecycleResult<A>): A => {
  if (result.status !== "done") assert.fail(`expected done, got ${JSON.stringify(result)}`);
  return result.value;
};
const failure = (result: TaskTicketLifecycle.TaskTicketLifecycleResult<unknown>) =>
  result.status === "failed" ? result.error.reason : result.status;

it.layer(Db)("TaskTicketLifecycle", (it) => {
  it.effect(
    "files once with a verified assignee id and priority; closes once on verified completion",
    () =>
      Effect.gen(function* () {
        const tracker = fakeTracker();
        const run = withLifecycle([tracker], [bindingOf(tracker)]);
        const record = value(yield* run((l) => l.taskStarted(started("a"))));
        assert.strictEqual(record.phase, "open");
        assert.deepStrictEqual(value(yield* run((l) => l.taskStarted(started("a")))), record);
        assert.strictEqual(tracker.calls.create, 1);
        const result = value(yield* run((l) => l.taskCompleted(completed("a"))));
        assert.isTrue(result.closed);
        assert.isTrue(value(yield* run((l) => l.taskCompleted(completed("a")))).closed);
        assert.strictEqual(tracker.calls.setState, 1);
        assert.strictEqual(tracker.issues.get(record.key!)!.state.name, "Done");
      }),
  );

  it.effect("is disabled without a binding and never guesses among trackers", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const other = fakeTracker({ scope: "OTHER" });
      assert.deepStrictEqual(
        yield* withLifecycle([tracker], [])((l) => l.taskStarted(started("b"))),
        {
          status: "disabled",
        },
      );
      assert.strictEqual(
        failure(
          yield* withLifecycle(
            [tracker],
            [bindingOf(tracker), bindingOf(other)],
          )((l) => l.taskStarted(started("b"))),
        ),
        "missing-target",
      );
      // Bound to a scope the project does not have.
      assert.strictEqual(
        failure(
          yield* withLifecycle([tracker], [bindingOf(other)])((l) => l.taskStarted(started("b"))),
        ),
        "missing-target",
      );
      // The project has two trackers at the bound destination: still not chosen.
      assert.strictEqual(
        failure(
          yield* withLifecycle(
            [tracker, fakeTracker()],
            [bindingOf(tracker)],
          )((l) => l.taskStarted(started("b"))),
        ),
        "missing-target",
      );
      assert.strictEqual(tracker.calls.create + other.calls.create, 0);
    }),
  );

  it.effect("validates the assignee by account id and the current sign-in before writing", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      assert.strictEqual(
        failure(
          yield* withLifecycle(
            [tracker],
            [bindingOf(tracker, { assigneeId: "acct-nobody" })],
          )((l) => l.taskStarted(started("c"))),
        ),
        "unverified-assignee",
      );
      tracker.faults.signedOut = true;
      assert.strictEqual(
        failure(
          yield* withLifecycle([tracker], [bindingOf(tracker)])((l) => l.taskStarted(started("c"))),
        ),
        "unauthorized",
      );
      assert.strictEqual(tracker.calls.create, 0);
    }),
  );

  it.effect(
    "Jira: reconciles an accepted create through an escaped body and same-name assignees",
    () =>
      Effect.gen(function* () {
        const tracker = fakeTracker({ kind: "jira", projectKeys: true, escapeBody: true });
        const run = withLifecycle([tracker], [bindingOf(tracker)]);
        // Same title and login, wrong account, no marker: never mistaken for ours.
        tracker.add("ACME-1", { title: "Item d", body: "Do it.", assigneeIds: [IMPOSTER] });
        tracker.faults.createFails = true;
        const record = value(
          yield* run((l) =>
            l.taskStarted(started("d", { body: "Fix <b>x</b> in [docs] snake_case." })),
          ),
        );
        assert.strictEqual(record.key, "ACME-2");
        assert.include(
          tracker.issues.get("ACME-2")!.body,
          "&lt;b&gt;x&lt;/b&gt; in \\[docs\\] snake\\_case",
        );
        assert.strictEqual(tracker.calls.create, 1);
        // Reusing the imposter's ticket is refused even though its login matches.
        assert.strictEqual(
          failure(
            yield* run((l) =>
              l.taskStarted(started("d2", { reuse: { key: "ACME-1", closeOnCompletion: true } })),
            ),
          ),
          "reuse-rejected",
        );
      }),
  );

  it.effect("Linear: reuse requires the exact team identity and fails closed without one", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker({ kind: "linear", projectKeys: true, scopeId: "team-uuid-eng" });
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      // Same `ACME-` key prefix, different team (a renamed or recycled key).
      tracker.add("ACME-7", { title: "Shared", body: "x", scopeId: "team-uuid-other" });
      tracker.add("ACME-8", { title: "Ours", body: "x" });
      const reuse = (key: string) =>
        started(`e-${key}`, { reuse: { key, closeOnCompletion: true } });
      assert.strictEqual(
        failure(yield* run((l) => l.taskStarted(reuse("ACME-7")))),
        "reuse-rejected",
      );
      tracker.faults.reportIdentity = false;
      assert.strictEqual(
        failure(yield* run((l) => l.taskStarted(reuse("ACME-8")))),
        "reuse-rejected",
      );
      tracker.faults.reportIdentity = true;
      assert.strictEqual(value(yield* run((l) => l.taskStarted(reuse("ACME-8")))).key, "ACME-8");
    }),
  );

  it.effect("a completion during the create is kept and closes once the create lands", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      tracker.faults.createGate = yield* Deferred.make<void>();
      tracker.faults.createEntered = yield* Deferred.make<void>();
      const start = yield* run((l) => l.taskStarted(started("f"))).pipe(Effect.forkChild);
      yield* Deferred.await(tracker.faults.createEntered);
      tracker.hidden.add("1"); // Not yet searchable while in flight.
      const early = value(yield* run((l) => l.taskCompleted(completed("f"))));
      assert.deepStrictEqual(
        [early.closed, !early.closed && early.reason],
        [false, "create-pending"],
      );
      assert.strictEqual(tracker.calls.setState, 0);
      yield* Deferred.succeed(tracker.faults.createGate, undefined);
      value(yield* Fiber.join(start));
      assert.strictEqual(tracker.issues.get("1")!.state.name, "Done");
      assert.deepStrictEqual(tracker.calls, { create: 1, setState: 1 });
    }),
  );

  it.effect("an overlapping completion after a close claim never writes blindly", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      value(yield* run((l) => l.taskStarted(started("g"))));
      tracker.faults.setStateRejected = true;
      assert.strictEqual(
        failure(yield* run((l) => l.taskCompleted(completed("g")))),
        "uncertain-write",
      );
      const overlapping = value(yield* run((l) => l.taskCompleted(completed("g"))));
      assert.deepStrictEqual(
        [overlapping.closed, !overlapping.closed && overlapping.reason],
        [false, "close-in-progress"],
      );
      assert.strictEqual(tracker.calls.setState, 1);
      // After the lease, a fresh readback shows it still open, so exactly one more close.
      tracker.faults.setStateRejected = false;
      yield* TestClock.adjust("6 minutes");
      assert.isTrue(value(yield* run((l) => l.taskCompleted(completed("g")))).closed);
      assert.strictEqual(tracker.calls.setState, 2);

      // Concurrent completions: one claim, one write.
      value(yield* run((l) => l.taskStarted(started("g2"))));
      const both = yield* Effect.all(
        [
          run((l) => l.taskCompleted(completed("g2"))),
          run((l) => l.taskCompleted(completed("g2"))),
        ],
        { concurrency: 2 },
      );
      assert.isTrue(both.some((r) => r.status === "done" && r.value.closed));
      assert.strictEqual(tracker.calls.setState, 3);
    }),
  );

  it.effect("an uncertain close that landed is reconciled by readback, not rewritten", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      value(yield* run((l) => l.taskStarted(started("h"))));
      tracker.faults.setStateFails = true;
      assert.strictEqual(
        failure(yield* run((l) => l.taskCompleted(completed("h")))),
        "uncertain-write",
      );
      assert.isTrue(value(yield* run((l) => l.taskCompleted(completed("h")))).closed);
      assert.strictEqual(tracker.calls.setState, 1);
    }),
  );

  it.effect("keeps a ticket in its original destination when the binding changes", () =>
    Effect.gen(function* () {
      const a = fakeTracker({ scope: "ALPHA" });
      const b = fakeTracker({ scope: "BETA" });
      const record = value(
        yield* withLifecycle([a, b], [bindingOf(a)])((l) => l.taskStarted(started("i"))),
      );
      const rebound = withLifecycle([a, b], [bindingOf(b)]);
      assert.deepStrictEqual(value(yield* rebound((l) => l.taskStarted(started("i")))), record);
      // The original binding is gone: nothing is written anywhere, but the completion is kept.
      assert.strictEqual(
        failure(yield* withLifecycle([b], [bindingOf(b)])((l) => l.taskCompleted(completed("i")))),
        "missing-target",
      );
      assert.strictEqual(a.calls.setState + b.calls.setState, 0);
      // Restored: a later start closes it in ALPHA from the stored completion.
      value(yield* rebound((l) => l.taskStarted(started("i"))));
      assert.strictEqual(a.issues.get(record.key!)!.state.name, "Done");
      assert.deepStrictEqual([b.calls.create, b.calls.setState], [0, 0]);
    }),
  );

  it.effect("survives a restart with a pending create and a recorded completion", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const bindings = [bindingOf(tracker)];
      tracker.faults.createFails = true;
      tracker.faults.hideFromListing = true;
      assert.strictEqual(
        failure(yield* withLifecycle([tracker], bindings)((l) => l.taskStarted(started("j")))),
        "uncertain-write",
      );
      const pending = value(
        yield* withLifecycle([tracker], bindings)((l) => l.taskCompleted(completed("j"))),
      );
      assert.isTrue(!pending.closed && pending.reason === "create-pending");
      // Restart: the index caught up.
      tracker.faults.hideFromListing = false;
      tracker.hidden.clear();
      const record = value(
        yield* withLifecycle([tracker], bindings)((l) => l.taskStarted(started("j"))),
      );
      assert.strictEqual(record.phase, "open");
      assert.strictEqual(tracker.issues.get("1")!.state.name, "Done");
      assert.deepStrictEqual(tracker.calls, { create: 1, setState: 1 });
    }),
  );

  it.effect("refuses a reused scope name or key before any write", () =>
    Effect.gen(function* () {
      // The configured ACME now resolves to a different scope than the one bound.
      const tracker = fakeTracker({ scopeId: "id-ACME-recreated" });
      const run = withLifecycle([tracker], [bindingOf(tracker, { scopeId: "id-ACME" })]);
      assert.strictEqual(
        failure(yield* run((l) => l.taskStarted(started("s")))),
        "unverified-scope",
      );
      assert.strictEqual(
        failure(
          yield* run((l) =>
            l.taskStarted(started("s2", { reuse: { key: "1", closeOnCompletion: true } })),
          ),
        ),
        "unverified-scope",
      );
      assert.strictEqual(tracker.calls.create, 0);
      // Nothing was claimed: a corrected binding files normally.
      const fixed = withLifecycle(
        [tracker],
        [bindingOf(tracker, { scopeId: "id-ACME-recreated" })],
      );
      assert.strictEqual(value(yield* fixed((l) => l.taskStarted(started("s")))).phase, "open");
    }),
  );

  it.effect("a rejected readback stays unverified: never returned or closed on replay", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      tracker.faults.dropLabels = true;
      assert.strictEqual(
        failure(yield* run((l) => l.taskStarted(started("u")))),
        "unverified-priority",
      );
      const stored = yield* TaskTicketPersistence.TaskTicketRepository.use((r) =>
        r.get(TaskTicketLifecycle.taskTicketTaskId(projectId, "u")),
      );
      assert.strictEqual(Option.getOrThrow(stored).record.phase, "unverified");
      // Replays re-read and reject again; nothing is refiled.
      assert.strictEqual(
        failure(yield* run((l) => l.taskStarted(started("u")))),
        "unverified-priority",
      );
      assert.strictEqual(
        failure(yield* run((l) => l.taskCompleted(completed("u")))),
        "unverified-priority",
      );
      assert.deepStrictEqual(tracker.calls, { create: 1, setState: 0 });
      // Fixed by hand in the tracker: the next event verifies, opens and closes on the kept completion.
      const issue = tracker.issues.get("1")!;
      tracker.issues.set("1", {
        ...issue,
        labels: [{ name: "priority: P2", color: null }],
      } as never);
      assert.strictEqual(value(yield* run((l) => l.taskStarted(started("u")))).phase, "open");
      assert.strictEqual(tracker.issues.get("1")!.state.name, "Done");
      assert.deepStrictEqual(tracker.calls, { create: 1, setState: 1 });
    }),
  );

  it.effect("a completion before any start claimed the task is kept and closes once linked", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      const early = value(yield* run((l) => l.taskCompleted(completed("p"))));
      assert.deepInclude(early, { closed: false, reason: "no-ticket" });
      value(yield* run((l) => l.taskStarted(started("p"))));
      assert.strictEqual(tracker.issues.get("1")!.state.name, "Done");

      // The race: the completion lands while the start is still checking the destination.
      tracker.faults.candidatesGate = yield* Deferred.make<void>();
      tracker.faults.candidatesEntered = yield* Deferred.make<void>();
      const start = yield* run((l) => l.taskStarted(started("p2"))).pipe(Effect.forkChild);
      yield* Deferred.await(tracker.faults.candidatesEntered);
      value(yield* run((l) => l.taskCompleted(completed("p2"))));
      yield* Deferred.succeed(tracker.faults.candidatesGate, undefined);
      value(yield* Fiber.join(start));
      assert.strictEqual(tracker.issues.get("2")!.state.name, "Done");
      assert.deepStrictEqual(tracker.calls, { create: 2, setState: 2 });
    }),
  );

  it.effect("a close refuses a tracker that cannot verify, or a key now on another issue", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      const record = value(yield* run((l) => l.taskStarted(started("v"))));
      tracker.faults.verifiesExpected = false;
      assert.strictEqual(
        failure(yield* run((l) => l.taskCompleted(completed("v")))),
        "unsupported",
      );
      tracker.faults.verifiesExpected = true;
      // The key now names a different issue (moved or recreated): never closed.
      const identity = tracker.identities.get(record.key!)!;
      tracker.identities.set(record.key!, { ...identity, issueId: "issue-someone-else" });
      assert.deepInclude(value(yield* run((l) => l.taskCompleted(completed("v")))), {
        closed: false,
        reason: "not-owned",
      });
      assert.strictEqual(tracker.calls.setState, 0);
      tracker.identities.set(record.key!, identity);
      assert.isTrue(value(yield* run((l) => l.taskCompleted(completed("v")))).closed);
      assert.strictEqual(tracker.calls.setState, 1);
    }),
  );

  it.effect("a completion that saw no row re-reads after recording and closes a new link", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      const base = yield* TaskTicketPersistence.TaskTicketRepository;
      const entered = yield* Deferred.make<void>();
      const gate = yield* Deferred.make<void>();
      let gated = true;
      const repository = {
        ...base,
        recordCompletion: (
          taskId: string,
          completion: TaskTicketPersistence.TaskTicketCompletion,
        ) =>
          gated
            ? Effect.gen(function* () {
                gated = false;
                yield* Deferred.succeed(entered, undefined);
                yield* Deferred.await(gate);
                return yield* base.recordCompletion(taskId, completion);
              })
            : base.recordCompletion(taskId, completion),
      } as typeof base;
      // The completion reads no row, then stalls before recording; the start links and finishes,
      // its own post-claim read finding no completion yet.
      const completion = yield* run((l) => l.taskCompleted(completed("r"))).pipe(
        Effect.provideService(TaskTicketPersistence.TaskTicketRepository, repository),
        Effect.forkChild,
      );
      yield* Deferred.await(entered);
      assert.strictEqual(value(yield* run((l) => l.taskStarted(started("r")))).phase, "open");
      assert.strictEqual(tracker.calls.setState, 0);
      yield* Deferred.succeed(gate, undefined);
      assert.isTrue(value(yield* Fiber.join(completion)).closed);
      assert.strictEqual(tracker.issues.get("1")!.state.name, "Done");
      assert.deepStrictEqual(tracker.calls, { create: 1, setState: 1 });
    }),
  );

  it.effect(
    "a start that links a pending create re-reads and closes a completion saved meanwhile",
    () =>
      Effect.gen(function* () {
        const tracker = fakeTracker();
        const run = withLifecycle([tracker], [bindingOf(tracker)]);
        const repository = yield* TaskTicketPersistence.TaskTicketRepository;
        tracker.faults.createFails = true;
        tracker.faults.hideFromListing = true;
        assert.strictEqual(
          failure(yield* run((l) => l.taskStarted(started("m")))),
          "uncertain-write",
        );
        tracker.faults.hideFromListing = false;
        tracker.hidden.clear();
        // The completion lands after the start loaded its row but while it links the ticket.
        tracker.faults.onGetIssue = repository
          .recordCompletion(TaskTicketLifecycle.taskTicketTaskId(projectId, "m"), {
            transitionId: "transition-linking",
            acceptedAt: at,
          })
          .pipe(Effect.orDie, Effect.asVoid);
        const record = value(yield* run((l) => l.taskStarted(started("m"))));
        assert.strictEqual(record.phase, "open");
        assert.isNull(tracker.faults.onGetIssue);
        assert.strictEqual(tracker.issues.get("1")!.state.name, "Done");
        assert.deepStrictEqual(tracker.calls, { create: 1, setState: 1 });
      }),
  );

  it.effect("an explicit reuse closes on a completion recorded before it claimed", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker();
      const run = withLifecycle([tracker], [bindingOf(tracker)]);
      tracker.add("9", { title: "Existing", body: "x" });
      assert.deepInclude(value(yield* run((l) => l.taskCompleted(completed("x")))), {
        reason: "no-ticket",
      });
      const record = value(
        yield* run((l) =>
          l.taskStarted(started("x", { reuse: { key: "9", closeOnCompletion: true } })),
        ),
      );
      assert.strictEqual(record.key, "9");
      assert.strictEqual(tracker.issues.get("9")!.state.name, "Done");
      assert.deepStrictEqual(tracker.calls, { create: 0, setState: 1 });
    }),
  );

  it.effect("only an accepted completed transition converts into a completion", () =>
    Effect.sync(() => {
      const base = {
        projectId,
        itemId: "k",
        transitionId: "t",
        to: "completed",
        accepted: true,
        acceptedAt: at,
      };
      const convert = (input: object) =>
        Option.isSome(
          TaskTicketLifecycle.verifiedCompletionFromTransition(
            input as TaskTicketLifecycle.AcceptedCompletionTransition,
          ),
        );
      assert.isTrue(convert(base));
      assert.isFalse(convert({ ...base, accepted: false }));
      assert.isFalse(convert({ ...base, to: "held" }));
      assert.isFalse(convert({ ...base, transitionId: " " }));
      assert.isFalse(convert({ ...base, accepted: "true" }));
    }),
  );

  /** The production settings layer, read from a synthetic environment. */
  const withConfiguredLifecycle =
    (trackers: Array<Fake>, env: Record<string, string>) =>
    <A, E, R>(
      f: (lifecycle: TaskTicketLifecycle.TaskTicketLifecycle["Service"]) => Effect.Effect<A, E, R>,
    ) =>
      TaskTicketLifecycle.TaskTicketLifecycle.use(f).pipe(
        Effect.provide(
          TaskTicketLifecycle.layer.pipe(
            Layer.provide(
              Layer.merge(
                TaskTicketLifecycle.layerSettingsFromConfig.pipe(
                  Layer.provide(ConfigProvider.layer(ConfigProvider.fromEnv({ env }))),
                ),
                projectBindings(trackers),
              ),
            ),
          ),
        ),
      );
  const ENV = TaskTicketLifecycle.TASK_TICKET_BINDINGS_ENV;

  it.effect("configured bindings file and close through the production settings layer", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker({ scope: "CFG", scopeId: "scope-cfg" });
      const run = withConfiguredLifecycle([tracker], {
        [ENV]: JSON.stringify([bindingOf(tracker)]),
      });
      const record = value(yield* run((l) => l.taskStarted(started("cfg-a"))));
      assert.strictEqual(record.taskId, TaskTicketLifecycle.taskTicketTaskId(projectId, "cfg-a"));
      assert.strictEqual(tracker.calls.create, 1);
      assert.isTrue(value(yield* run((l) => l.taskCompleted(completed("cfg-a")))).closed);
    }),
  );

  it.effect("unset, invalid or duplicate configuration stays inert", () =>
    Effect.gen(function* () {
      const tracker = fakeTracker({ scope: "INERT", scopeId: "scope-inert" });
      const good = bindingOf(tracker);
      for (const env of [
        {},
        { [ENV]: "" },
        { [ENV]: "not json" },
        { [ENV]: JSON.stringify(good) },
        { [ENV]: JSON.stringify([{ ...good, assigneeId: " " }]) },
        { [ENV]: JSON.stringify([{ ...good, successTransition: { transitionId: "31" } }]) },
        { [ENV]: JSON.stringify([good, { ...good, scope: "OTHER" }]) },
      ]) {
        const run = withConfiguredLifecycle([tracker], env);
        const result = yield* run((l) => l.taskStarted(started("inert")));
        assert.strictEqual(result.status, "disabled");
      }
      assert.strictEqual(tracker.calls.create, 0);
    }),
  );
});

describe("parseTaskTicketBindings", () => {
  it("keeps a Jira success transition and names the refused entry", () => {
    const entry = {
      projectId: "p",
      tracker: "jira",
      host: "h",
      scope: "S",
      scopeId: "1",
      assigneeId: "a",
      priority: "P1",
      priorityLabel: "Highest",
    };
    const ok = TaskTicketLifecycle.parseTaskTicketBindings(
      JSON.stringify([{ ...entry, successTransition: { transitionId: "31", statusId: "10002" } }]),
    );
    assert.deepStrictEqual("bindings" in ok && ok.bindings[0]!.successTransition, {
      transitionId: "31",
      statusId: "10002",
    });
    assert.deepStrictEqual(
      TaskTicketLifecycle.parseTaskTicketBindings(JSON.stringify([entry, entry])),
      { error: "project p is bound more than once." },
    );
    // Padded text would never match the tracker's host or scope, so it binds nothing.
    assert.deepStrictEqual(
      TaskTicketLifecycle.parseTaskTicketBindings(JSON.stringify([{ ...entry, host: " h" }])),
      { error: "entry 0 needs a non-empty, unpadded host." },
    );
    assert.deepStrictEqual(
      TaskTicketLifecycle.parseTaskTicketBindings(
        JSON.stringify([{ ...entry, successTransition: { transitionId: "31 ", statusId: "1" } }]),
      ),
      { error: "entry 0 has an incomplete successTransition." },
    );
  });
});
