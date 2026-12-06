import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ThreadId,
  type TerminalOpenInput,
  type TerminalSessionSnapshot,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { McpSchema, McpServer } from "effect/ai";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import { ProjectService } from "../../../project/ProjectService.ts";
import { TerminalManager } from "../../../terminal/Manager.ts";
import { ThreadWorktreeRestore } from "../../../workspace/restoreMissingWorktree.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as Invocation from "../../McpInvocationContext.ts";
import { liveThreadShell } from "../../McpToolAccess.testkit.ts";
import * as TerminalHandlers from "./handlers.ts";
import { TerminalToolkit } from "./tools.ts";

const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "terminal-test", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "terminal-test", version: "1" },
  },
  getClient: Effect.die("unused"),
});

it.effect(
  "binds terminal operations to the active caller and checks authority again before writing",
  () =>
    Effect.gen(function* () {
      const child = liveThreadShell(ThreadId.make("thread:delegated-task:child"));
      let live = { ...child, worktreePath: "/work/child" };
      const scope: Invocation.McpInvocationScope = {
        environmentId: EnvironmentId.make("local"),
        capabilities: new Set(["orchestration"]),
        issuedAt: 0,
        requestNamespace: "child-session",
        client: undefined,
        thread: {
          threadId: child.id,
          providerSessionId: "child-session",
          providerInstanceId: child.providerInstanceId,
          subagent: true,
        },
      };
      const snapshot: TerminalSessionSnapshot = {
        threadId: child.id,
        terminalId: "agent-term-1",
        cwd: "/work/child",
        worktreePath: "/work/child",
        status: "running",
        pid: 12,
        label: "",
        history: "pwd\r\n/work/child",
        exitCode: null,
        exitSignal: null,
        updatedAt: "2026-01-01T00:00:00Z",
      };
      const opened: TerminalOpenInput[] = [];
      const touched: Array<[string, string, string]> = [];
      let revoke = false;
      const registration = McpHttpServer.toolkitRegistration(
        TerminalToolkit,
        TerminalHandlers.layer,
      ).pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(
          Layer.mergeAll(
            NodeServices.layer,
            Layer.mock(ThreadWorktreeRestore)({}),
            Layer.mock(ThreadManagementService)({ getThreadShell: () => Effect.sync(() => live) }),
            Layer.mock(ProjectService)({
              getById: (id) =>
                Effect.succeedSome({
                  id,
                  workspaceRoot: "/work",
                  title: "Work",
                  defaultModelSelection: null,
                  scripts: [],
                  createdAt: snapshot.updatedAt,
                  updatedAt: snapshot.updatedAt,
                  deletedAt: null,
                }),
            }),
            Layer.mock(TerminalManager)({
              open: (input) =>
                Effect.sync(() => {
                  opened.push(input);
                  return snapshot;
                }),
              getSnapshot: (input) =>
                Effect.sync(() => {
                  touched.push(["read", input.threadId, input.terminalId]);
                  return snapshot;
                }),
              writeAuthorized: (input, check) =>
                Effect.gen(function* () {
                  if (revoke) live = { ...live, interactionMode: "plan" };
                  if (!(yield* check)) return false;
                  touched.push(["write", input.threadId, input.terminalId]);
                  return true;
                }),
              close: (input) =>
                Effect.sync(() => {
                  touched.push(["close", input.threadId, input.terminalId!]);
                }),
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const server = yield* McpServer.McpServer;
        const call = (name: string, args: Record<string, unknown> = {}, as = scope) =>
          server
            .callTool({ name: "t3_terminal_" + name, arguments: { terminalId: "term-1", ...args } })
            .pipe(
              Effect.provideService(Invocation.McpInvocationContext, as),
              Effect.provideService(McpSchema.McpServerClient, client),
            );
        // Even the drawer's default name must resolve to a separate PTY.
        expect((yield* call("open")).structuredContent).toMatchObject({
          pid: 12,
          terminalId: "term-1",
        });
        expect(opened).toEqual([
          {
            threadId: child.id,
            cwd: "/work/child",
            worktreePath: "/work/child",
            terminalId: "agent-term-1",
            stopOnSettle: true,
          },
        ]);
        expect((yield* call("read")).structuredContent).toMatchObject({
          terminalId: "term-1",
          history: snapshot.history,
          status: "running",
          exitCode: null,
        });
        expect((yield* call("write", { data: "pwd\r" })).isError).not.toBe(true);
        expect((yield* call("close")).isError).not.toBe(true);
        const outside = yield* call(
          "close",
          {},
          {
            ...scope,
            thread: undefined,
            client: { sessionId: "link", label: "Remote", access: "full-access", linked: true },
          },
        ).pipe(Effect.flip);
        expect(outside.message).toContain("not found");
        for (const as of [
          { ...scope, capabilities: new Set<never>() },
          { ...scope, runtimeModeCeiling: "auto" as const },
        ]) {
          expect((yield* call("close", {}, as)).isError).toBe(true);
        }
        for (const restriction of [
          { runtimeMode: "approval-required" as const },
          { activeRunId: null },
          { linkOrigin: { sessionId: "link", label: "Remote", access: "auto" as const } },
        ]) {
          live = { ...live, ...restriction };
          expect((yield* call("close")).isError).toBe(true);
          live = { ...child, worktreePath: "/work/child" };
        }
        revoke = true;
        expect((yield* call("write", { data: "pwd\r" })).isError).toBe(true);
        expect(touched).toEqual(
          ["read", "write", "close"].map((action) => [action, child.id, "agent-term-1"]),
        );
      }).pipe(Effect.provide(registration));
    }),
);
