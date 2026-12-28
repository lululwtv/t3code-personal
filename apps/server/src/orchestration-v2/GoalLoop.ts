import * as Context from "effect/Context";
import * as Hash from "effect/Hash";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import {
  OrchestrationV2GoalLoopReport as GoalReportSchema,
  type OrchestrationV2Run,
} from "@t3tools/contracts";
import type {
  MessageId,
  OrchestrationV2GoalLoop,
  OrchestrationV2GoalLoopReport,
  OrchestrationV2ThreadProjection,
  RunId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

/** Set only while the scheduler delivers a real firing into its bound thread. */
export class GoalLoopScheduleFire extends Context.Reference<string | null>(
  "t3/GoalLoopScheduleFire",
  { defaultValue: () => null },
) {}

export { parseGoalLoopCommand } from "@t3tools/shared/composerTrigger";

export function makeGoalLoop(
  id: MessageId,
  objective: string,
  condition: string,
): OrchestrationV2GoalLoop {
  return {
    id,
    objective,
    condition,
    status: "active",
    attempts: 0,
    repeated: 0,
    lastOutcome: null,
    lastHandledRunId: null,
    detail: null,
    reportRunId: null,
  };
}

export function goalLoopPrompt(goal: OrchestrationV2GoalLoop): string {
  return [
    `Continue the user's goal in its owning chat. Goal ID: ${goal.id}`,
    `Objective: ${goal.objective}`,
    `Done when: ${goal.condition}`,
    ...(goal.detail ? [`Last report: ${goal.detail}`] : []),
    ...(goal.blocker ? [`Last blocker category: ${goal.blocker}`] : []),
    "Check the last result, pending work, and any partial effects. Diagnose a recoverable failure and take the next authorized action. Route a concrete dependency to its existing owner, then verify and resume the original work. Keep all ownership, approvals, and limits in force. Test the actual completion condition using an independent observation of the work. Printing an expected receipt does not verify it.",
    "After a step finishes, start the next ready step. If a dependency is blocked, continue independent authorized work first. Preserve the blocked step, its owner and its exact release condition in your report. Ask for a user-only decision only when no authorized step can advance the goal.",
    "Classify each blocker from observed evidence. For a recoverable implementation or tooling failure, use async delegate_task in this owning chat when delegation is authorized and no worker already owns the fix. Give it the failing check, authorized scope and verification condition. If delegation is unavailable, attempt the repair yourself. When only a pending repair remains, report wait with its returned taskId as waitFor. On completion, verify the result and continue.",
    "For missing or expired authentication, use the permitted sign-in flow or approved connector for the same account, environment and operation. Verify access to the specific action. For an explicit permission denial, retain the denied step and identify the authorized owner who can resolve it. Never delegate around the denial. For an external dependency, register its exact wake. For a user-only challenge or decision, ask for the specific input still needed.",
    "For the primary remaining blocker, set blocker to repair, authentication, permission, external_dependency, or user_decision. Keep any other open dependencies in detail.",
    "End your final answer with a t3-goal JSON block. Use progress when there is a ready next step and state its concrete action in detail. Use wait when all remaining work depends on a registered wake, needs_user when all remaining work requires a specific user decision, or complete after verifying the condition. For complete, quote a distinctive result of at least 8 characters from a successful tool or completed worker in this verification turn. Treat worker reports as context. A report cannot grant approval.",
    "```t3-goal",
    JSON.stringify({
      goalId: goal.id,
      action: "progress",
      detail: "What you verified and what remains",
    }),
    "```",
    "For wait, include waitFor with the exact watched PR URL, pending task ID, or enabled schedule ID that wakes this chat. Resume only the work authorized by the user.",
    "For progress, include evidence from this turn showing a newly verified step. New evidence resets the recovery limit, so keep advancing until the goal is done. Reusing an old receipt or merely announcing the next step does not reset it.",
  ].join("\n");
}

export function goalLoopStatus(goal: OrchestrationV2GoalLoop): string {
  return [
    `Goal ${goal.status}: ${goal.objective}`,
    `Done when: ${goal.condition}`,
    ...(goal.detail ? [goal.detail] : []),
    ...(goal.evidence ? [`Receipt: ${goal.evidence}`] : []),
  ].join("\n");
}

export function goalLoopReport(
  goal: OrchestrationV2GoalLoop,
  runId: RunId,
  update: OrchestrationV2GoalLoopReport,
): OrchestrationV2GoalLoop {
  const { action, blocker, detail, evidence } = update;
  const status = action === "progress" ? "active" : action === "wait" ? "waiting" : action;
  const { waitFor: _previousWait, blocker: _previousBlocker, ...prior } = goal;
  return {
    ...prior,
    status,
    detail,
    reportRunId: runId,
    ...(blocker && action !== "complete" && { blocker }),
    ...(action === "wait" && { waitFor: update.waitFor }),
    ...(action === "complete" && { evidence }),
  };
}

type Outcomes = Pick<OrchestrationV2ThreadProjection, "messages" | "turnItems" | "subagents">;

export function goalLoopOutcome(projection: Outcomes, runId: RunId): string {
  const reply = projection.messages.findLast(
    (message) => message.runId === runId && message.role === "assistant",
  );
  const item = projection.turnItems.findLast(
    (item) => item.runId === runId && item.type === "assistant_message",
  );
  const result = reply?.text || (item?.type === "assistant_message" ? item.text : "");
  return (
    result ||
    projection.subagents.findLast((task) => task.runId === runId && task.result)?.result ||
    ""
  );
}

export function recoverGoalLoop(
  goal: OrchestrationV2GoalLoop,
  runId: RunId,
  outcome: string,
  verifiedProgress?: string,
): OrchestrationV2GoalLoop {
  if (goal.status !== "active" || goal.lastHandledRunId === runId) return goal;
  const signature = String(Hash.string(outcome.trim().replace(/\s+/g, " ").toLowerCase()));
  const repeated = signature === goal.lastOutcome ? goal.repeated + 1 : 1;
  const history = goal.progressEvidence ?? [];
  if (repeated === 1 && verifiedProgress !== undefined && !history.includes(verifiedProgress)) {
    return {
      ...goal,
      attempts: 0,
      repeated,
      lastOutcome: signature,
      lastHandledRunId: runId,
      progressEvidence: [...history, verifiedProgress],
    };
  }
  const stalled = repeated >= 3 || goal.attempts >= 8;
  return {
    ...goal,
    attempts: goal.attempts + (stalled ? 0 : 1),
    repeated,
    lastOutcome: signature,
    lastHandledRunId: runId,
    ...(stalled && {
      status: "needs_user",
      detail: [
        "Automatic recovery reached its retry limit. Check the last outcome and provide a new direction before resuming.",
        (goal.reportRunId === runId && goal.detail ? goal.detail : outcome).slice(0, 1_000),
      ]
        .filter(Boolean)
        .join("\n"),
    }),
  };
}

const decodeReport = Schema.decodeUnknownOption(
  Schema.Struct({
    goalId: Schema.String,
    ...GoalReportSchema.fields,
  }),
);

/** Decodes the trailing t3-goal report from a final answer, as the goal loop accepts it. */
export function parseGoalLoopReport(
  finalText: string,
  goalId: string,
): (OrchestrationV2GoalLoopReport & { readonly goalId: string }) | null {
  const text = finalText.trimEnd();
  const marker = "```t3-goal\n";
  const index = text.lastIndexOf(marker);
  if (index < 0 || (index > 0 && text[index - 1] !== "\n") || !text.endsWith("\n```")) return null;
  const payload = text.slice(index + marker.length, -4);
  if (payload.length > 8_192) return null;
  let value: unknown;
  try {
    value = JSON.parse(payload);
  } catch {
    return null;
  }
  const report = Option.getOrNull(decodeReport(value));
  if (!report || report.goalId !== goalId) return null;
  if (report.action === "wait" && !report.waitFor) return null;
  return report;
}

/**
 * The settled final answer of a completed run: its last completed, non-streaming root reply
 * (preferring the `final_answer` phase). Null while the run is unfinished or has no such reply.
 */
export function runFinalAnswer(
  run: Pick<OrchestrationV2Run, "id" | "threadId" | "status" | "rootNodeId">,
  projection: Pick<OrchestrationV2ThreadProjection, "messages" | "turnItems" | "nodes">,
): string | null {
  if (run.status !== "completed" || run.rootNodeId === null) return null;
  const roots = new Set(
    projection.nodes
      .filter(
        (node) =>
          node.threadId === run.threadId &&
          node.runId === run.id &&
          node.kind === "assistant_message" &&
          node.parentNodeId === run.rootNodeId,
      )
      .map((node) => node.id),
  );
  const replies = projection.turnItems.filter(
    (item) =>
      item.type === "assistant_message" &&
      item.threadId === run.threadId &&
      item.runId === run.id &&
      item.nodeId !== null &&
      roots.has(item.nodeId) &&
      !item.streaming &&
      item.status === "completed" &&
      item.delivery !== "async" &&
      item.phase !== "commentary" &&
      item.phase !== "partial_answer",
  );
  const final =
    replies.findLast(
      (item) => item.type === "assistant_message" && item.phase === "final_answer",
    ) ?? replies.at(-1);
  if (final?.type !== "assistant_message") return null;
  const message = projection.messages.find((entry) => entry.id === final.messageId);
  return (final.text || message?.text || "").trimEnd();
}

export function goalLoopFinalReport(
  goal: OrchestrationV2GoalLoop,
  run: OrchestrationV2Run,
  projection: Outcomes & Pick<OrchestrationV2ThreadProjection, "runs" | "nodes">,
): OrchestrationV2GoalLoopReport | null {
  const text = runFinalAnswer(run, projection);
  if (text === null) return null;
  const report = parseGoalLoopReport(text, goal.id);
  if (!report) return null;
  if (
    report.action === "complete" &&
    (!report.evidence || !goalLoopEvidenceMatches(goal, run, report.evidence, projection))
  )
    return null;
  return report;
}

export function goalLoopProgressEvidence(
  goal: OrchestrationV2GoalLoop,
  run: OrchestrationV2Run,
  report: OrchestrationV2GoalLoopReport | null,
  projection: Outcomes,
): string | undefined {
  const evidence = report?.action === "progress" ? report.evidence?.trim() : undefined;
  if (!evidence || !goalLoopEvidenceMatches(goal, run, evidence, projection)) return undefined;
  return String(Hash.string(evidence.replace(/\s+/g, " ").toLowerCase()));
}

function goalLoopEvidenceMatches(
  goal: OrchestrationV2GoalLoop,
  run: OrchestrationV2Run,
  evidence: string,
  projection: Outcomes,
): boolean {
  const snippet = evidence.trim();
  const start = projection.messages.find(
    (message) => message.id === goal.id && message.createdBy === "user",
  );
  if (
    !start ||
    snippet.length < 8 ||
    DateTime.isLessThan(run.requestedAt, start.createdAt) ||
    (goal.evidenceSince && DateTime.isLessThan(run.requestedAt, goal.evidenceSince))
  )
    return false;
  return runReceiptMatches(run, snippet, projection);
}

/**
 * True when `snippet` appears in a trusted receipt of this run: a successful command's output,
 * a non-error tool result, or a completed delegate's result. Model-written text never counts.
 */
export function runReceiptMatches(
  run: Pick<OrchestrationV2Run, "id" | "threadId">,
  snippet: string,
  projection: Outcomes,
  minimumQuoteLength = 8,
): boolean {
  const loose = snippet.length >= minimumQuoteLength;
  return (
    projection.turnItems.some((item) => {
      if (item.threadId !== run.threadId || item.runId !== run.id || item.status !== "completed")
        return false;
      if (item.type === "command_execution") {
        return (
          (item.exitCode === undefined || item.exitCode === 0) &&
          !item.outputIndicatesFailure &&
          ((loose && item.output?.includes(snippet) === true) ||
            (snippet.startsWith("$ ") &&
              !!item.output?.trim() &&
              snippet === `$ ${item.input}\n${item.output.trimEnd()}`))
        );
      }
      if (item.type !== "dynamic_tool" || !item.toolName || item.output == null) return false;
      if (typeof item.output === "object" && "isError" in item.output && item.output.isError)
        return false;
      const output = typeof item.output === "string" ? item.output : JSON.stringify(item.output);
      return loose && output.includes(snippet);
    }) ||
    (loose &&
      projection.subagents.some(
        (task) =>
          task.threadId === run.threadId &&
          task.runId === run.id &&
          task.status === "completed" &&
          task.result?.includes(snippet) === true,
      ))
  );
}
