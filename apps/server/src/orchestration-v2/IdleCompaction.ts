import { isListedThreadLineage, type OrchestrationV2ThreadProjection } from "@t3tools/contracts";
import { COMPACTION_SUGGESTION_MIN_TOKENS } from "@t3tools/shared/claudeCompaction";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { derivePendingBackgroundWork } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as DateTime from "effect/DateTime";

// Claude Code's idleCompaction defaults to 200K and won't go below 100K. Below
// that a cold re-read is cheap, so compacting mostly loses context for little
// saving.
const MIN_CONTEXT_TOKENS = COMPACTION_SUGGESTION_MIN_TOKENS;
// Start this long before the cache expires: enough for the session to resume
// and send the compaction while the cache is still warm.
const LEAD_MS = 2 * 60_000;

export type IdleCompactionRecords = Pick<
  OrchestrationV2ThreadProjection,
  | "thread"
  | "runs"
  | "messages"
  | "providerThreads"
  | "providerTurns"
  | "runtimeRequests"
  | "turnItems"
  | "contextTransfers"
>;

/**
 * Size pressure can be handled as soon as a run finishes. Claude's optional
 * cache timer instead fires just before a cold read would become necessary.
 */
export function idleCompactionWindow(
  {
    thread,
    runs,
    messages,
    providerThreads,
    providerTurns,
    runtimeRequests,
    turnItems,
    contextTransfers,
  }: IdleCompactionRecords,
  nowMs: number,
) {
  if (thread.deletedAt !== null || thread.archivedAt !== null) return null;
  if (runs.some((run) => run.status === "queued")) return null;
  if (thread.settledAt !== null || thread.settledOverride === "settled") return null;
  if (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs)
    return null;
  if (!isListedThreadLineage(thread.lineage)) return null;
  // A removed or steered queued message leaves a cancelled run that never started.
  const latestRun = runs
    .filter((run) => run.status !== "cancelled" || run.startedAt !== null)
    .reduce<(typeof runs)[number] | null>(
      (latest, run) => (latest === null || run.ordinal > latest.ordinal ? run : latest),
      null,
    );
  if (latestRun?.status !== "completed" || latestRun.completedAt === null) return null;
  const message = messages.find((candidate) => candidate.id === latestRun.userMessageId);
  // Never compact a compaction, so one idle spell compacts at most once.
  if (message === undefined || message.text.trim().toLowerCase() === "/compact") return null;
  if (
    runtimeRequests.some((request) => request.status === "pending") ||
    // A pending merge-back belongs to the user's next message.
    contextTransfers.some(
      (transfer) =>
        transfer.type === "merge_back" &&
        transfer.targetThreadId === thread.id &&
        transfer.status === "pending",
    ) ||
    // Background work reports into the next turn; compaction would swallow it. A delegated
    // child's result arrives later as its own message, so it does not count.
    derivePendingBackgroundWork({
      latestRun,
      runs,
      providerThreads,
      turnItems: turnItems.filter(
        (item) => item.type !== "subagent" || item.origin !== "app_owned",
      ),
      activeProviderThreadId: thread.activeProviderThreadId,
    }).length > 0
  )
    return null;
  const providerThread = providerThreads.find(
    (candidate) => candidate.id === thread.activeProviderThreadId,
  );
  // The thread's current selection receives the /compact.
  if (
    providerThread === undefined ||
    providerThread.id !== latestRun.providerThreadId ||
    providerThread.providerInstanceId !== thread.providerInstanceId ||
    latestRun.providerInstanceId !== thread.providerInstanceId ||
    !modelSelectionsEqual(latestRun.modelSelection, thread.modelSelection)
  )
    return null;
  const turn = providerTurns.find(
    (candidate) =>
      candidate.providerThreadId === providerThread.id &&
      candidate.nodeId === latestRun.rootNodeId &&
      candidate.runAttemptId === latestRun.activeAttemptId &&
      candidate.status === "completed" &&
      (candidate.nativeThreadRef === undefined ||
        candidate.nativeThreadRef.nativeId === providerThread.nativeThreadRef?.nativeId) &&
      !candidate.promptDropped,
  );
  // ACP reports occupancy on the provider thread, separately from per-turn billing.
  const usage =
    turn?.tokenUsage ??
    (turn && providerThread.lastRunOrdinal === latestRun.ordinal
      ? providerThread.contextUsage
      : null);
  if (usage) {
    // Match the critical level in ThreadDetailsUsage when no native threshold is known.
    const threshold =
      usage.autoCompactThreshold ??
      (usage.maxTokens ? Math.ceil(usage.maxTokens * 0.9) : undefined);
    if (threshold !== undefined && usage.usedTokens >= threshold) {
      return { runId: latestRun.id, reason: "contextSize" as const, providerThread };
    }
  }
  if (providerThread.driver !== "claudeAgent") return null;
  if (!turn?.tokenUsage || turn.tokenUsage.usedTokens < MIN_CONTEXT_TOKENS) return null;
  // A request served fully from cache creates no cache entry and reports no
  // TTL, but it still refreshes the cache. Treat it as unknown and skip.
  const expiresAt = turn.tokenUsage.promptCacheExpiresAt;
  const endMs = expiresAt === undefined ? Number.NaN : Date.parse(expiresAt);
  if (!Number.isFinite(endMs) || nowMs >= endMs) return null;
  return {
    runId: latestRun.id,
    reason: "beforeCacheExpires" as const,
    startMs: endMs - LEAD_MS,
    endMs,
  };
}
