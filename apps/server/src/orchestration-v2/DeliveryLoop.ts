import { DeliveryLoopView } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

export const DeliveryLoop = Schema.Struct({
  ...DeliveryLoopView.fields,
  findings: Schema.Array(Schema.String.check(Schema.isMaxLength(280))).check(
    Schema.isMaxLength(20),
  ),
  heldStage: Schema.NullOr(Schema.Literal("fixing")),
});
export type DeliveryLoop = typeof DeliveryLoop.Type;

export type DeliveryEvent =
  | { readonly type: "start"; readonly maxRounds?: number }
  | { readonly type: "code_ready" | "published"; readonly sha: string }
  | {
      readonly type: "review";
      readonly sha: string;
      readonly verdict: NonNullable<DeliveryLoop["verdict"]>;
      readonly findings: ReadonlyArray<string>;
    }
  | {
      readonly type: "ci";
      readonly sha: string;
      readonly status: NonNullable<DeliveryLoop["ci"]>["status"];
      readonly url?: string;
    }
  | { readonly type: "cancel" | "resume" };

export type DeliveryReport = Extract<DeliveryEvent, { readonly sha: string }>;

const steps = {
  coding: "Report the code SHA for review.",
  reviewing: "Get an independent review of the current head.",
  fixing: "Fix the reported issues and submit a new SHA for review.",
  publishing: "Publish the approved SHA.",
  ci: "Report CI for the published SHA.",
  escalated: "Wait for the user to resume or cancel.",
  done: "Delivery complete.",
  cancelled: "Delivery cancelled.",
} as const;

export const requiredStep = (loop: DeliveryLoop) => steps[loop.stage];

export type DeliveryResult =
  | {
      readonly ok: true;
      readonly loop: DeliveryLoop;
      readonly duplicate: boolean;
      readonly requiredStep: string;
    }
  | {
      readonly ok: false;
      readonly reason:
        | "unauthorized"
        | "unknown_item"
        | "not_active"
        | "not_started"
        | "wrong_stage"
        | "loop_exists"
        | "loop_unreadable"
        | "invalid_max_rounds"
        | "missing_sha"
        | "unchanged_sha"
        | "stale_sha"
        | "unreviewed_sha"
        | "missing_findings";
    };

const accepted = (loop: DeliveryLoop, duplicate = false): DeliveryResult => ({
  ok: true,
  loop,
  duplicate,
  requiredStep: requiredStep(loop),
});

const wrongStage = { ok: false, reason: "wrong_stage" } as const;
const blankHead = { reviewedSha: null, verdict: null, findings: [], publishedSha: null, ci: null };

function needsFix(loop: DeliveryLoop): DeliveryResult {
  const fixRounds = loop.fixRounds + 1;
  const escalated = fixRounds > loop.maxRounds;
  return accepted({
    ...loop,
    fixRounds,
    stage: escalated ? "escalated" : "fixing",
    heldStage: escalated ? "fixing" : null,
  });
}

export function reduceDeliveryLoop(
  loop: DeliveryLoop | null,
  event: DeliveryEvent,
  updatedAt: string,
): DeliveryResult {
  if (event.type === "start") {
    const maxRounds = event.maxRounds ?? 3;
    if (!Number.isSafeInteger(maxRounds) || maxRounds < 0) {
      return { ok: false, reason: "invalid_max_rounds" };
    }
    if (loop)
      return event.maxRounds === undefined || loop.maxRounds === maxRounds
        ? accepted(loop, true)
        : { ok: false, reason: "loop_exists" };
    return accepted({
      stage: "coding",
      heldStage: null,
      round: 0,
      fixRounds: 0,
      maxRounds,
      headSha: null,
      ...blankHead,
      updatedAt,
    });
  }
  if (!loop) return { ok: false, reason: "not_started" };
  const { stage, headSha } = loop;
  const duplicate = () => accepted(loop, true);
  if (event.type === "cancel") {
    if (stage === "cancelled") return duplicate();
    if (stage === "done") return wrongStage;
    return accepted({ ...loop, stage: "cancelled", heldStage: null, updatedAt });
  }
  if (stage === "cancelled") return wrongStage;
  if ("sha" in event && !event.sha.trim()) return { ok: false, reason: "missing_sha" };
  switch (event.type) {
    case "resume":
      if (stage === "fixing" && loop.fixRounds === 0) return duplicate();
      if (!loop.heldStage) return wrongStage;
      return accepted({ ...loop, stage: loop.heldStage, heldStage: null, fixRounds: 0, updatedAt });
    case "code_ready":
      if (stage === "reviewing" && headSha === event.sha) return duplicate();
      if (stage !== "coding" && stage !== "fixing" && stage !== "publishing") return wrongStage;
      if (event.sha === headSha) return { ok: false, reason: "unchanged_sha" };
      return accepted({
        ...loop,
        ...blankHead,
        stage: "reviewing",
        round: loop.round + 1,
        headSha: event.sha,
        updatedAt,
      });
    case "review": {
      if (event.sha !== headSha) return { ok: false, reason: "stale_sha" };
      const findings: string[] = [];
      for (const text of event.findings) {
        const finding = text.trim().slice(0, 280);
        if (finding) findings.push(finding);
        if (findings.length === 20) break;
      }
      if (stage !== "reviewing") {
        return loop.verdict === event.verdict &&
          loop.findings.length === findings.length &&
          findings.every((finding, i) => finding === loop.findings[i])
          ? duplicate()
          : wrongStage;
      }
      const reviewed = {
        ...loop,
        reviewedSha: event.sha,
        verdict: event.verdict,
        findings,
        updatedAt,
      };
      if (event.verdict === "approved") return accepted({ ...reviewed, stage: "publishing" });
      if (findings.length === 0) return { ok: false, reason: "missing_findings" };
      return needsFix(reviewed);
    }
    case "published":
      if (event.sha !== loop.reviewedSha || loop.verdict !== "approved") {
        return { ok: false, reason: "unreviewed_sha" };
      }
      if (loop.publishedSha === event.sha) return duplicate();
      if (stage !== "publishing") return wrongStage;
      return accepted({ ...loop, stage: "ci", publishedSha: event.sha, updatedAt });
    case "ci": {
      if (event.sha !== headSha) return { ok: false, reason: "stale_sha" };
      const ci = { status: event.status, url: event.url ?? null };
      if (loop.ci?.status === ci.status && loop.ci.url === ci.url) return duplicate();
      if (stage !== "ci") return wrongStage;
      const checked = { ...loop, ci, updatedAt };
      return ci.status === "failed" ? needsFix(checked) : accepted({ ...checked, stage: "done" });
    }
  }
}
