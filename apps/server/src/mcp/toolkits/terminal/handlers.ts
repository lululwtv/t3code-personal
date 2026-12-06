import {
  OrchestratorMcpFailure,
  retainedTerminalHistory,
  type TerminalSessionSnapshot,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import { ProjectService } from "../../../project/ProjectService.ts";
import { TerminalManager, TerminalCwdRecovery } from "../../../terminal/Manager.ts";
import { makePrepareTerminalLaunch } from "../../../workspace/restoreMissingWorktree.ts";
import { assertNotLinked } from "../../linkOrigin.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { assertFullAccess, assertLiveCaller, readCaller, unavailable } from "../../threadAccess.ts";
import { TerminalToolkit } from "./tools.ts";

const permissionMessage = "A host terminal requires an active full-access/default thread.";
const access = Effect.gen(function* () {
  const context = yield* readCaller();
  const thread = context.caller;
  if (!thread || (context.scope.runtimeModeCeiling ?? "full-access") !== "full-access") {
    return yield* new OrchestratorMcpFailure({
      code: "capability_denied",
      message: permissionMessage,
    });
  }
  yield* assertLiveCaller(context);
  yield* assertNotLinked(context, "use a host terminal");
  yield* assertFullAccess(context, permissionMessage);
  return { thread, threads: context.threads };
});

const agentTerminalId = (name: string) => `agent-${name}`;

const recent = (snapshot: TerminalSessionSnapshot, terminalId: string) => ({
  ...snapshot,
  terminalId,
  history: retainedTerminalHistory(snapshot.history, 16384),
});

export const layer = McpToolAccess.toLayer(TerminalToolkit, {
  t3_terminal_open: McpToolAccess.actsAsCaller(({ terminalId }) =>
    Effect.gen(function* () {
      const { thread, threads } = yield* access;
      const projects = yield* ProjectService;
      const project = yield* projects.getById(thread.projectId).pipe(Effect.mapError(unavailable));
      if (Option.isNone(project)) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "The project was not found.",
        });
      }
      const prepare = yield* makePrepareTerminalLaunch(threads.getThreadShell);
      const launch = yield* prepare({
        threadId: thread.id,
        terminalId: agentTerminalId(terminalId),
        cwd: thread.worktreePath ?? project.value.workspaceRoot,
        worktreePath: thread.worktreePath,
        stopOnSettle: true,
      });
      const manager = yield* TerminalManager;
      return recent(
        yield* manager
          .open(launch.input)
          .pipe(Effect.provideService(TerminalCwdRecovery, launch.recover)),
        terminalId,
      );
    }),
  ),
  t3_terminal_read: McpToolAccess.readsAsCaller(({ terminalId }) =>
    Effect.gen(function* () {
      const { thread } = yield* access;
      const manager = yield* TerminalManager;
      return recent(
        yield* manager.getSnapshot({
          threadId: thread.id,
          terminalId: agentTerminalId(terminalId),
        }),
        terminalId,
      );
    }),
  ),
  t3_terminal_write: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const { thread } = yield* access;
      const manager = yield* TerminalManager;
      const services = yield* Effect.context<Effect.Services<typeof access>>();
      const written = yield* manager.writeAuthorized(
        { ...input, threadId: thread.id, terminalId: agentTerminalId(input.terminalId) },
        Effect.isSuccess(access).pipe(Effect.provideContext(services)),
      );
      if (!written) {
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: permissionMessage,
        });
      }
      return {};
    }),
  ),
  t3_terminal_close: McpToolAccess.actsAsCaller(({ terminalId }) =>
    Effect.gen(function* () {
      const { thread } = yield* access;
      const manager = yield* TerminalManager;
      yield* manager.close({ threadId: thread.id, terminalId: agentTerminalId(terminalId) });
      return {};
    }),
  ),
});
