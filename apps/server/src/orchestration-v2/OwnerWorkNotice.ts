import type { WorkDispatch, WorkItem, WorkSource } from "./OwnerWork.ts";

export const validSlackTs = (ts: string) => /^[1-9]\d{9,}\.\d{6}$/u.test(ts);

export const validSlackTarget = (target: NonNullable<WorkSource["slack"]>) =>
  /^[CDG][A-Z0-9]+$/u.test(target.channel) && validSlackTs(target.threadTs);

export function slackNotice(item: WorkItem, transition: string) {
  const title = taskName(item.title);
  const sha = item.loop?.publishedSha ?? item.loop?.headSha ?? "";
  if (transition === "ci_passed") {
    const short = /^[a-f\d]+$/iu.test(sha) ? sha.slice(0, 7) : "changes";
    return { transition: "done", sha, text: `done: ${title} pushed ${short}, CI green` };
  }
  if (transition === "blocked" || transition === "escalated") {
    const need = transition === "blocked" ? item.dependency?.kind : "your help";
    return { transition, sha, text: `blocked on ${title}: need ${need}` };
  }
}

const taskName = (title: string) =>
  title
    .replace(/\[([^\]]+)\]\([^)]+\)/gu, "$1")
    .replace(/\b(?:\w+:\/\/|www\.)\S+|\S+\.\w{2,}\b\S*/giu, " ")
    .replace(/[^\p{L}\p{M}\p{N} '-]+/gu, " ")
    .replace(/\s+/gu, " ")
    .trim()
    .slice(0, 64)
    .trimEnd() || "this task";

export function clearNotices(items: readonly WorkItem[]) {
  const notices: { itemId: string; text: string }[] = [];
  for (const group of Map.groupBy(items, (item) => {
    const sender = item.source?.sender;
    return sender === "user" ? undefined : sender?.threadId;
  }).values()) {
    const first = group[0]!;
    const titles = group.slice(0, 5).map((item) => taskName(item.title));
    const more = group.length - titles.length;
    notices.push({
      itemId: first.id,
      text: [
        `The user cleared queued work you sent to ${first.ownerThreadId} (${group.length}): ${titles.join(", ")}${more ? ` and ${more} more` : ""}.`,
        "Stop waiting for pickup. Do not resend or restart this work unless the user asks.",
      ].join("\n"),
    });
  }
  return notices;
}

export function ownerWorkNotice(
  prior: WorkItem | undefined,
  item: WorkItem,
  dispatches: ReadonlyArray<WorkDispatch>,
) {
  const loop = item.loop;
  const sha = loop?.headSha ?? "";
  // A phone sees only the latest notice per item, so each one names its task.
  const named = (text: string) => `${taskName(item.title)}: ${text}`;
  if (item.status === "completed" && prior?.status !== "completed") {
    return { transition: "completed", sha, text: named("completed") };
  }
  if (item.status === "blocked" && prior?.status !== "blocked" && prior?.status !== "paused") {
    const kind = item.dependency?.kind;
    if (kind === "approval" || kind === "access") {
      return { transition: "blocked", sha, text: named(`blocked, need ${kind} from you`) };
    }
  }
  if (item.status === "stalled" && prior?.status !== "stalled") {
    const history = dispatches.filter((entry) => entry.itemId === item.id);
    if (history.at(-1)?.kind !== "escalate") return;
    const previous = history.slice(0, -1).findLastIndex((entry) => entry.kind === "escalate");
    const tries =
      loop?.stage === "escalated"
        ? loop.fixRounds
        : (loop?.ownerProgress?.idleRuns ??
          history.slice(previous + 1).filter((entry) => entry.endedRunId !== undefined).length);
    return {
      transition: "escalated",
      sha,
      text: `stuck on ${taskName(item.title)} after ${tries} ${tries === 1 ? "try" : "tries"}, need you`,
    };
  }
  if (prior?.loop?.stage === "publishing" && loop?.stage === "ci") {
    const short = /^[a-f\d]+$/iu.test(sha) ? sha.slice(0, 7) : "changes";
    return { transition: "published", sha, text: named(`pushed ${short}, CI running`) };
  }
  if (prior?.loop?.stage !== "ci") return;
  if (loop?.stage === "done")
    return { transition: "ci_passed", sha, text: named("CI green, done") };
  if (loop?.stage === "coding" && loop.ci?.status === "failed") {
    return { transition: "ci_failed", sha, text: named("CI failed, fixing") };
  }
}
