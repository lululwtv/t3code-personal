/**
 * The real Jira and Linear adapters, over in-memory HTTP fakes, feeding the task ticket lifecycle.
 * Nothing leaves the process.
 */
import { assert, it } from "@effect/vitest";
import { ProjectId } from "@t3tools/contracts";
import * as JiraDriver from "@t3tools/issue-tracker-jira/server/driver";
import * as LinearDriver from "@t3tools/issue-tracker-linear/server/driver";
import {
  IssueTrackerError,
  type IssueTrackerApi,
} from "@t3tools/source-control-core/server/IssueTracker";
import * as IssueTrackerHost from "@t3tools/source-control-core/server/IssueTrackerHost";
import * as Effect from "effect/Effect";
import { HttpClient, HttpClientResponse } from "effect/http";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as TaskTicketPersistence from "../persistence/TaskTickets.ts";
import * as IssueService from "./IssueService.ts";
import * as TaskTicketLifecycle from "./TaskTicketLifecycle.ts";

const projectId = ProjectId.make("project-adapters");
const at = "2026-12-11T00:00:00.000Z";

const http = (answer: (request: { method: string; url: URL; body: unknown }) => Response) =>
  Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make((request) =>
      Effect.sync(() => {
        const url = new URL(request.url);
        for (const [key, value] of request.urlParams.params)
          if (typeof value === "string") url.searchParams.append(key, value);
        const body =
          request.body._tag === "Uint8Array"
            ? JSON.parse(new TextDecoder().decode(request.body.body))
            : null;
        return HttpClientResponse.fromWeb(request, answer({ method: request.method, url, body }));
      }),
    ),
  );

const host = (fields: Record<string, string>) =>
  Layer.succeed(
    IssueTrackerHost.IssueTrackerHost,
    IssueTrackerHost.IssueTrackerHost.of({
      credentials: { get: () => Effect.succeedSome({ token: "tok", fields }) },
    }),
  );

// --- Jira: an in-memory site --------------------------------------------------------------------

const jiraUser = (accountId: string, displayName: string) => ({ accountId, displayName });
const JIRA_ME = jiraUser("acc_me", "Me");
/** Two people with one display name: only the account id tells them apart. */
const JIRA_DEV = jiraUser("acc_dev", "Dev");
const JIRA_TWIN = jiraUser("acc_twin", "Dev");
const TODO = { id: "10000", name: "To Do", statusCategory: { key: "new" } };
const DONE = { id: "10002", name: "Done", statusCategory: { key: "done" } };
/** Also in Jira's Done category: a category alone never proves the work was done. */
const CANCELLED = { id: "10003", name: "Cancelled", statusCategory: { key: "done" } };
const JIRA_MOVES = [
  { id: "31", name: "Finish", to: DONE },
  { id: "41", name: "Cancel", to: CANCELLED },
];

const fakeJira = () => {
  const issues = new Map<string, Record<string, any>>();
  const creates: unknown[] = [];
  const moves: string[] = [];
  /** The path segment each move was sent to: a key there is a write through a mutable locator. */
  const moveTargets: string[] = [];
  const answer = ({ method, url, body }: { method: string; url: URL; body: any }) => {
    const path = url.pathname;
    const json = (value: unknown) => Response.json(value);
    const first = (url.searchParams.get("startAt") ?? "0") === "0";
    if (path === "/rest/api/3/myself") return json(JIRA_ME);
    if (path === "/rest/api/3/label") return json({ values: first ? ["priority-P2"] : [] });
    if (path === "/rest/api/3/user/assignable/search")
      return json(first ? [JIRA_DEV, JIRA_TWIN] : []);
    if (path === "/rest/api/3/project/ENG") return json({ id: "10001", key: "ENG" });
    // An exact create addresses the project by its stable id, as Jira also accepts.
    if (
      path === "/rest/api/3/issue/createmeta/ENG/issuetypes" ||
      path === "/rest/api/3/issue/createmeta/10001/issuetypes"
    )
      return json({ issueTypes: [{ id: "3", name: "Task" }] });
    if (path === "/rest/api/3/mypermissions")
      return json({
        permissions: Object.fromEntries(
          (url.searchParams.get("permissions") ?? "")
            .split(",")
            .map((name) => [name, { havePermission: true }]),
        ),
      });
    if (path === "/rest/api/3/search/jql")
      return json({ issues: [...issues.values()].reverse(), nextPageToken: null });
    if (method === "POST" && path === "/rest/api/3/issue") {
      creates.push(body);
      const key = `ENG-${issues.size + 1}`;
      const assignee = [JIRA_DEV, JIRA_TWIN].find(
        (user) => user.accountId === body.fields.assignee?.accountId,
      );
      issues.set(key, {
        id: `id_${key}`,
        key,
        fields: {
          summary: body.fields.summary,
          status: TODO,
          // The project's stable id beside its renameable key.
          project: { id: "10001", key: "ENG" },
          reporter: JIRA_ME,
          assignee: assignee ?? null,
          labels: body.fields.labels ?? [],
          created: at,
          updated: at,
          resolutiondate: null,
          description: body.fields.description,
        },
      });
      return json({ id: `id_${key}`, key });
    }
    const match = /^\/rest\/api\/3\/issue\/((?:id_)?[A-Z]+-\d+)(\/comment|\/transitions)?$/.exec(
      path,
    );
    // Jira addresses an issue by its key or its stable id alike.
    const issue = match
      ? (issues.get(match[1]!) ?? [...issues.values()].find((each) => each.id === match[1]))
      : undefined;
    if (issue && match![2] === "/comment") return json({ comments: [], total: 0 });
    if (issue && match![2] === "/transitions" && method === "POST") {
      const move = JIRA_MOVES.find((candidate) => candidate.id === body.transition.id);
      if (move === undefined || issue.fields.status !== TODO)
        return Response.json({ errorMessages: ["Transition not offered"] }, { status: 400 });
      moves.push(move.id);
      moveTargets.push(match![1]!);
      issue.fields.status = move.to;
      return new Response(null, { status: 204 });
    }
    if (issue && match![2] === undefined)
      return json({ ...issue, transitions: issue.fields.status === TODO ? JIRA_MOVES : [] });
    return Response.json({ errorMessages: [`No answer for ${method} ${path}`] }, { status: 404 });
  };
  // The driver the server builds the tracker from.
  const api = JiraDriver.make.pipe(
    Effect.provide(Layer.merge(http(answer), host({ site: "acme", email: "me@acme.test" }))),
  );
  return { api, issues, creates, moves, moveTargets };
};

// --- Linear: an in-memory workspace -------------------------------------------------------------

const linearUser = (id: string, displayName: string) => ({
  id,
  name: displayName,
  displayName,
  email: `${id}@acme.test`,
  avatarUrl: null,
});
const LINEAR_ME = linearUser("usr_me", "me");
const LINEAR_DEV = linearUser("usr_dev", "dev");
/** Shares `dev`'s display name: only the id tells them apart. */
const LINEAR_TWIN = { ...linearUser("usr_twin", "dev"), email: "twin@acme.test" };
const linearState = (name: string, type: string, position: number) => ({
  id: `st_${name.toLowerCase()}`,
  name,
  type,
  position,
});
const LINEAR_STATES = [
  linearState("Todo", "unstarted", 0),
  linearState("Done", "completed", 1),
  linearState("Canceled", "canceled", 2),
];
const P2 = { id: "lbl_p2", name: "priority: P2", color: "#888", description: null };
const page = { hasNextPage: false, endCursor: null };

const fakeLinear = () => {
  const issues = new Map<string, Record<string, any>>();
  const creates: Array<Record<string, any>> = [];
  const updateTargets: string[] = [];
  const faults = { createResponseLost: false };
  const row = (issue: Record<string, any>) => {
    const { teamStates: _states, description: _description, ...rest } = issue;
    return { ...rest, team: { id: "team_eng", key: "ENG" } };
  };
  const data = (value: unknown) => Response.json({ data: value });
  const answer = ({ body }: { body: any }) => {
    const operation = /^(?:query|mutation) (\w+)/.exec(body.query)?.[1];
    const variables = body.variables;
    switch (operation) {
      case "T3Viewer":
        return data({ viewer: LINEAR_ME, organization: { urlKey: "acme" }, teams: { nodes: [] } });
      case "T3Team":
        return data({
          teams: {
            nodes: [
              {
                id: "team_eng",
                key: "ENG",
                name: "Engineering",
                states: { nodes: LINEAR_STATES, pageInfo: page },
                labels: { nodes: [P2], pageInfo: page },
                members: { nodes: [LINEAR_ME, LINEAR_DEV, LINEAR_TWIN], pageInfo: page },
                templates: { nodes: [] },
              },
            ],
          },
          issueLabels: { nodes: [], pageInfo: page },
        });
      case "T3IssueCreate": {
        const input = variables.input;
        creates.push(input);
        // Linear's own uniqueness on the client-supplied id.
        if (input.id !== undefined && [...issues.values()].some((issue) => issue.id === input.id))
          return Response.json({ errors: [{ message: "Entity already exists" }] });
        const identifier = `ENG-${issues.size + 1}`;
        issues.set(identifier, {
          id: input.id ?? `iss_${identifier}`,
          identifier,
          number: issues.size + 1,
          title: input.title,
          url: `https://linear.app/acme/issue/${identifier}`,
          createdAt: at,
          updatedAt: at,
          completedAt: null,
          canceledAt: null,
          state: LINEAR_STATES[0],
          creator: LINEAR_ME,
          botActor: null,
          assignee:
            [LINEAR_ME, LINEAR_DEV, LINEAR_TWIN].find((user) => user.id === input.assigneeId) ??
            null,
          labels: { nodes: input.labelIds.includes(P2.id) ? [P2] : [] },
          description: input.description,
        });
        if (faults.createResponseLost) {
          faults.createResponseLost = false;
          return new Response("upstream reset", { status: 502 });
        }
        return data({
          issueCreate: {
            success: true,
            issue: { identifier, url: issues.get(identifier)!.url },
          },
        });
      }
      case "T3Issues":
        return data({ issues: { nodes: [...issues.values()].reverse().map(row), pageInfo: page } });
      case "T3Issue": {
        const issue = issues.get(String(variables.id).toUpperCase());
        if (issue === undefined) return data({ issue: null });
        return data({
          issue: {
            ...row(issue),
            description: issue.description,
            team: { id: "team_eng", key: "ENG", states: { nodes: LINEAR_STATES } },
            comments: { nodes: [], pageInfo: page },
            reactions: [],
            attachments: { nodes: [] },
            history: { nodes: [] },
          },
        });
      }
      case "T3IssueUpdate": {
        updateTargets.push(String(variables.id));
        // Linear takes an identifier or the stable id; the fake answers both like Linear does.
        const issue =
          issues.get(String(variables.id).toUpperCase()) ??
          [...issues.values()].find((each) => each.id === variables.id)!;
        issue.state = LINEAR_STATES.find((state) => state.id === variables.input.stateId);
        return data({ issueUpdate: { success: true } });
      }
      default:
        return Response.json({ errors: [{ message: `No answer for ${operation}` }] });
    }
  };
  const api = LinearDriver.make.pipe(Effect.provide(Layer.merge(http(answer), host({}))));
  return { api, issues, creates, faults, updateTargets };
};

// --- Lifecycle wiring ---------------------------------------------------------------------------

const lifecycle = (
  api: IssueTrackerApi,
  target: { cwd: string; host: string; scope: string },
  binding: Omit<
    TaskTicketLifecycle.TaskTicketProjectBinding,
    "projectId" | "tracker" | "host" | "scope"
  >,
) => {
  const issueService = Layer.succeed(IssueService.IssueService, {
    projectTracker: () => Effect.succeed({ api, target }),
  } as unknown as IssueService.IssueService["Service"]);
  const settings = Layer.succeed(TaskTicketLifecycle.TaskTicketLifecycleSettings, {
    bindings: [
      { projectId, tracker: api.kind, host: target.host, scope: target.scope, ...binding },
    ],
  });
  return <A, E, R>(
    f: (service: TaskTicketLifecycle.TaskTicketLifecycle["Service"]) => Effect.Effect<A, E, R>,
  ) =>
    TaskTicketLifecycle.TaskTicketLifecycle.use(f).pipe(
      Effect.provide(
        TaskTicketLifecycle.layer.pipe(Layer.provide(Layer.merge(settings, issueService))),
      ),
    );
};

const started = (itemId: string) => ({
  projectId,
  itemId,
  title: `Item ${itemId}`,
  body: "Do it.",
});
let transitions = 0;
const completed = (itemId: string) =>
  Option.getOrThrow(
    TaskTicketLifecycle.verifiedCompletionFromTransition({
      projectId,
      itemId,
      transitionId: `adapter-transition-${++transitions}`,
      to: "completed",
      accepted: true,
      acceptedAt: at,
    }),
  );
const value = <A>(result: TaskTicketLifecycle.TaskTicketLifecycleResult<A>): A => {
  if (result.status !== "done") assert.fail(`expected done, got ${JSON.stringify(result)}`);
  return result.value;
};
const reason = (result: TaskTicketLifecycle.TaskTicketLifecycleResult<unknown>) =>
  result.status === "failed" ? result.error.reason : result.status;

const Db = TaskTicketPersistence.layer.pipe(Layer.provideMerge(SqlitePersistence.layerMemory));
const JIRA_TARGET = { cwd: "/tmp/adapters", host: "atlassian.net", scope: "ENG" };
const LINEAR_TARGET = { cwd: "/tmp/adapters", host: "linear.app", scope: "ENG" };
const JIRA_BINDING = {
  scopeId: "10001",
  assigneeId: JIRA_DEV.accountId,
  priority: "P2",
  priorityLabel: "priority-P2",
};
const SUCCESS = { successTransition: { transitionId: "31", statusId: DONE.id } };
const LINEAR_BINDING = {
  scopeId: "team_eng",
  assigneeId: LINEAR_DEV.id,
  priority: "P2",
  priorityLabel: P2.name,
};

it.layer(Db)("Task tickets through the real tracker adapters", (it) => {
  it.effect("Jira: files by account id, and the marker survives ADF both ways", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      const run = lifecycle(api, JIRA_TARGET, JIRA_BINDING);
      const record = value(yield* run((l) => l.taskStarted(started("jira-a"))));
      assert.strictEqual(record.phase, "open");
      assert.strictEqual(record.key, "ENG-1");
      // Not the twin who shares the display name.
      assert.deepStrictEqual((jira.creates[0] as any).fields.assignee, { accountId: "acc_dev" });
      // No native idempotency in Jira: nothing pretends a key was honoured.
      assert.notProperty((jira.creates[0] as any).fields, "idempotencyKey");
      const detail = yield* api.getIssue({ ...JIRA_TARGET, key: "ENG-1" });
      assert.include(detail.body, record.marker);
      assert.deepStrictEqual(detail.identity, {
        scopeId: "10001",
        issueId: "id_ENG-1",
        assigneeIds: ["acc_dev"],
        stateId: TODO.id,
        transitions: [
          { id: "31", toStateId: DONE.id },
          { id: "41", toStateId: CANCELLED.id },
        ],
      });
      // A restart re-reads by the stored record and never refiles.
      assert.deepStrictEqual(value(yield* run((l) => l.taskStarted(started("jira-a")))), record);
      assert.strictEqual(jira.creates.length, 1);
    }),
  );

  it.effect("Jira: a lost create response is reconciled by marker, never refiled", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      // Jira accepted the create; the response was lost on the way back.
      const lost = new IssueTrackerError({
        tracker: api.kind,
        operation: "create",
        reason: "failed",
        detail: "connection reset",
      });
      const flaky: IssueTrackerApi = {
        ...api,
        create: (input) => api.create!(input).pipe(Effect.flatMap(() => Effect.fail(lost))),
      };
      const run = lifecycle(flaky, JIRA_TARGET, JIRA_BINDING);
      const record = value(yield* run((l) => l.taskStarted(started("jira-b"))));
      assert.strictEqual(record.phase, "open");
      assert.strictEqual(jira.creates.length, 1);
    }),
  );

  it.effect("Jira: without a configured success move, completion stays pending", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      const run = lifecycle(api, JIRA_TARGET, JIRA_BINDING);
      const record = value(yield* run((l) => l.taskStarted(started("jira-d"))));
      const result = value(yield* run((l) => l.taskCompleted(completed("jira-d"))));
      assert.deepInclude(result, { closed: false, reason: "awaiting-success-transition" });
      // Neither Done nor Cancelled is picked for being in the Done category.
      assert.deepStrictEqual(jira.moves, []);
      assert.strictEqual(jira.issues.get(record.key!)!.fields.status.name, "To Do");

      // The completion was durable: once configured, the next event closes with exactly that move.
      const configured = lifecycle(api, JIRA_TARGET, { ...JIRA_BINDING, ...SUCCESS });
      const again = value(yield* configured((l) => l.taskStarted(started("jira-d"))));
      assert.strictEqual(again.key, record.key);
      assert.deepStrictEqual(jira.moves, ["31"]);
      assert.deepStrictEqual(jira.moveTargets, [`id_${record.key}`]);
      assert.strictEqual(jira.issues.get(record.key!)!.fields.status.id, DONE.id);
    }),
  );

  it.effect("Jira: closes once through the configured move, verified by destination id", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      const run = lifecycle(api, JIRA_TARGET, { ...JIRA_BINDING, ...SUCCESS });
      const record = value(yield* run((l) => l.taskStarted(started("jira-e"))));
      const result = value(yield* run((l) => l.taskCompleted(completed("jira-e"))));
      assert.isTrue(result.closed);
      assert.strictEqual(result.record?.phase, "closed");
      // A replayed completion does not move it again.
      assert.isTrue(value(yield* run((l) => l.taskCompleted(completed("jira-e")))).closed);
      assert.deepStrictEqual(jira.moves, ["31"]);
      assert.deepStrictEqual(jira.moveTargets, [`id_${record.key}`]);
      assert.strictEqual(jira.issues.get(record.key!)!.fields.status.id, DONE.id);
    }),
  );

  it.effect("Jira: a configured move that lands elsewhere is never made", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      // Move 41 exists but reaches Cancelled, not the configured destination.
      const run = lifecycle(api, JIRA_TARGET, {
        ...JIRA_BINDING,
        successTransition: { transitionId: "41", statusId: DONE.id },
      });
      value(yield* run((l) => l.taskStarted(started("jira-f"))));
      const result = value(yield* run((l) => l.taskCompleted(completed("jira-f"))));
      assert.deepInclude(result, { closed: false, reason: "awaiting-success-transition" });
      assert.deepStrictEqual(jira.moves, []);
    }),
  );

  it.effect("Jira: a ticket cancelled in Jira is closed elsewhere, not completed", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      const run = lifecycle(api, JIRA_TARGET, { ...JIRA_BINDING, ...SUCCESS });
      const record = value(yield* run((l) => l.taskStarted(started("jira-g"))));
      jira.issues.get(record.key!)!.fields.status = CANCELLED;
      const result = value(yield* run((l) => l.taskCompleted(completed("jira-g"))));
      assert.deepInclude(result, { closed: false, reason: "closed-elsewhere" });
      assert.deepStrictEqual(jira.moves, []);
    }),
  );

  it.effect("Jira: a project id that does not match the binding fails closed", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      // The project key is not its identity.
      const run = lifecycle(api, JIRA_TARGET, { ...JIRA_BINDING, scopeId: "ENG" });
      assert.strictEqual(
        reason(yield* run((l) => l.taskStarted(started("jira-c")))),
        "unverified-scope",
      );
    }),
  );

  it.effect("Linear: files with the team id and a stable issue id, then closes once", () =>
    Effect.gen(function* () {
      const linear = fakeLinear();
      const api = yield* linear.api;
      const run = lifecycle(api, LINEAR_TARGET, LINEAR_BINDING);
      const record = value(yield* run((l) => l.taskStarted(started("linear-a"))));
      assert.strictEqual(record.phase, "open");
      assert.strictEqual(linear.creates[0]!.teamId, "team_eng");
      assert.strictEqual(linear.creates[0]!.assigneeId, "usr_dev");
      assert.match(
        linear.creates[0]!.id,
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
      );
      const closed = value(yield* run((l) => l.taskCompleted(completed("linear-a"))));
      assert.isTrue(closed.closed);
      assert.strictEqual(linear.issues.get(record.key!)!.state.name, "Done");
      // The close is sent to the verified stable id, never the movable identifier.
      assert.deepStrictEqual(linear.updateTargets, [record.issueId]);
      assert.isTrue(value(yield* run((l) => l.taskCompleted(completed("linear-a")))).closed);
    }),
  );

  it.effect("Linear: a retried create with the same key is refused by Linear itself", () =>
    Effect.gen(function* () {
      const linear = fakeLinear();
      const api = yield* linear.api;
      const input = {
        ...LINEAR_TARGET,
        title: "Once",
        body: "b",
        labels: [],
        assignees: [],
        idempotencyKey: "t3ttsame",
      };
      yield* api.create!(input);
      const again = yield* Effect.flip(api.create!(input));
      assert.strictEqual(again._tag, "IssueTrackerError");
      assert.strictEqual(linear.issues.size, 1);
      assert.strictEqual(linear.creates[0]!.id, linear.creates[1]!.id);
    }),
  );

  it.effect("Linear: a lost create response reconciles to the one ticket", () =>
    Effect.gen(function* () {
      const linear = fakeLinear();
      linear.faults.createResponseLost = true;
      const api = yield* linear.api;
      const run = lifecycle(api, LINEAR_TARGET, LINEAR_BINDING);
      const record = value(yield* run((l) => l.taskStarted(started("linear-b"))));
      assert.strictEqual(record.phase, "open");
      assert.strictEqual(linear.issues.size, 1);
    }),
  );

  it.effect("Jira: the verified account id is what the create writes, never a same-name twin", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      const run = lifecycle(api, JIRA_TARGET, { ...JIRA_BINDING, assigneeId: JIRA_TWIN.accountId });
      const record = value(yield* run((l) => l.taskStarted(started("jira-twin"))));
      assert.strictEqual(record.phase, "open");
      assert.deepStrictEqual((jira.creates[0] as any).fields.assignee, { accountId: "acc_twin" });
      // A display name shared by two accounts is refused, not resolved to the first.
      const ambiguous = yield* Effect.flip(
        api.create!({ ...JIRA_TARGET, title: "x", body: "y", labels: [], assignees: ["Dev"] }),
      );
      assert.include(ambiguous.message, "more than one account");
      assert.strictEqual(jira.creates.length, 1);
    }),
  );

  it.effect(
    "Linear: the verified member id is what the create writes, never a same-name twin",
    () =>
      Effect.gen(function* () {
        const linear = fakeLinear();
        const api = yield* linear.api;
        const run = lifecycle(api, LINEAR_TARGET, {
          ...LINEAR_BINDING,
          assigneeId: LINEAR_TWIN.id,
        });
        const record = value(yield* run((l) => l.taskStarted(started("linear-twin"))));
        assert.strictEqual(record.phase, "open");
        assert.strictEqual(linear.creates[0]!.assigneeId, "usr_twin");
        const ambiguous = yield* Effect.flip(
          api.create!({ ...LINEAR_TARGET, title: "x", body: "y", labels: [], assignees: ["dev"] }),
        );
        assert.include(ambiguous.message, "more than one Linear member");
        assert.strictEqual(linear.creates.length, 1);
      }),
  );

  it.effect("Jira: a reused project key with a new id is refused before any write", () =>
    Effect.gen(function* () {
      const jira = fakeJira();
      const api = yield* jira.api;
      // ENG was deleted and recreated: same key, new id.
      const run = lifecycle(api, JIRA_TARGET, { ...JIRA_BINDING, scopeId: "10000" });
      assert.strictEqual(
        reason(yield* run((l) => l.taskStarted(started("jira-reused")))),
        "unverified-scope",
      );
      assert.strictEqual(jira.creates.length, 0);
    }),
  );

  it.effect("Linear: the team key is never taken for the team's identity", () =>
    Effect.gen(function* () {
      const linear = fakeLinear();
      const api = yield* linear.api;
      const run = lifecycle(api, LINEAR_TARGET, { ...LINEAR_BINDING, scopeId: "ENG" });
      assert.strictEqual(
        reason(yield* run((l) => l.taskStarted(started("linear-c")))),
        "unverified-scope",
      );
      assert.strictEqual(linear.creates.length, 0);
    }),
  );
});
