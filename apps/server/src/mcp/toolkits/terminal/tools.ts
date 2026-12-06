import {
  OrchestratorMcpFailure,
  TERMINAL_WRITE_MAX_LENGTH,
  TerminalError,
  TerminalOpenInput,
  TerminalSessionSnapshot,
} from "@t3tools/contracts";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import { ProjectService } from "../../../project/ProjectService.ts";
import { TerminalManager } from "../../../terminal/Manager.ts";
import { ThreadWorktreeRestore } from "../../../workspace/restoreMissingWorktree.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const shared = {
  failure: Schema.Union([OrchestratorMcpFailure, TerminalError]),
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService,
    TerminalManager,
  ],
};
const terminal = {
  terminalId: TerminalOpenInput.fields.terminalId.check(
    Schema.isMaxLength(122), // Leave room for the internal "agent-" namespace.
    Schema.isPattern(/^[a-zA-Z0-9_.-]+$/),
  ),
};
const visible = McpInvocationContext.hiddenFromOutsideClients;

export const TerminalToolkit = Toolkit.make(
  Tool.make("t3_terminal_open", {
    ...shared,
    dependencies: [...shared.dependencies, ProjectService, ThreadWorktreeRestore, Path.Path],
    description:
      "Open a terminal in this thread's workspace. Reuse its terminalId to reopen it. Requires full-access/default.",
    parameters: Schema.Struct(terminal),
    success: TerminalSessionSnapshot,
  }).annotate(McpSchema.EnabledWhen, visible),
  Tool.make("t3_terminal_read", {
    ...shared,
    description:
      "Read this terminal's recent output. exitCode belongs to the shell, not individual commands.",
    parameters: Schema.Struct(terminal),
    success: TerminalSessionSnapshot,
  })
    .annotate(Tool.Readonly, true)
    .annotate(McpSchema.EnabledWhen, visible),
  Tool.make("t3_terminal_write", {
    ...shared,
    description:
      "Write input to this thread's terminal. Include a carriage return to submit a command.",
    parameters: Schema.Struct({
      ...terminal,
      data: Schema.String.check(Schema.isNonEmpty(), Schema.isMaxLength(TERMINAL_WRITE_MAX_LENGTH)),
      expectedPid: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThan(0))),
    }),
    success: Schema.Struct({}),
  })
    .annotate(Tool.Destructive, true)
    .annotate(McpSchema.EnabledWhen, visible),
  Tool.make("t3_terminal_close", {
    ...shared,
    description: "Close the named terminal in this thread.",
    parameters: Schema.Struct(terminal),
    success: Schema.Struct({}),
  })
    .annotate(Tool.Destructive, true)
    .annotate(McpSchema.EnabledWhen, visible),
);
