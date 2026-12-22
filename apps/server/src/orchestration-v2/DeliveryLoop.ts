import {
  DEFAULT_SERVER_SETTINGS,
  DeliveryLoopView,
  type DeliveryMode,
  ServerSettings,
} from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import * as SchemaTransformation from "effect/SchemaTransformation";

const { headSha, publishedSha, ci, round, fixRounds, maxRounds, updatedAt } =
  DeliveryLoopView.fields;
export const CI_POLL_LIMIT = 24;

export const DeliveryLoop = Schema.Struct({
  deliveryMode: ServerSettings.fields.deliveryMode,
  prUrl: Schema.optionalKey(Schema.String),
  stage: DeliveryLoopView.fields.stage.pipe(
    Schema.decodeTo(
      Schema.Literals(["coding", "publishing", "ci", "done", "escalated", "cancelled"]),
      SchemaTransformation.transform({
        decode: (stage) =>
          stage === "reviewing" ? "publishing" : stage === "fixing" ? "coding" : stage,
        encode: (stage) => stage,
      }),
    ),
  ),
  ciObservation: DeliveryLoopView.fields.ciObservation,
  pollCount: Schema.optionalKey(Schema.Int),
  pollAfter: Schema.optionalKey(Schema.Int),
  deliveryBase: Schema.optionalKey(Schema.String),
  headSha,
  publishedSha,
  ci,
  round,
  fixRounds,
  maxRounds,
  updatedAt,
  heldStage: Schema.NullOr(
    Schema.Literals(["coding", "fixing"]).pipe(
      Schema.decodeTo(
        Schema.Literal("coding"),
        SchemaTransformation.transform({
          decode: (stage) => (stage === "fixing" ? "coding" : stage),
          encode: (stage) => stage,
        }),
      ),
    ),
  ),
  ownerProgress: Schema.optionalKey(Schema.Struct({ revision: Schema.Int, idleRuns: Schema.Int })),
});
export type DeliveryLoop = typeof DeliveryLoop.Type;

export type DeliveryEvent =
  | { readonly type: "start"; readonly maxRounds?: number; readonly deliveryMode?: DeliveryMode }
  | { readonly type: "code_ready" | "merged"; readonly sha: string }
  | { readonly type: "published"; readonly sha: string; readonly prUrl?: string }
  | {
      readonly type: "ci";
      readonly sha: string;
      readonly status: NonNullable<DeliveryLoop["ci"]>["status"];
      readonly url?: string;
    }
  | { readonly type: "cancel" | "resume" };

export type DeliveryReport = Extract<DeliveryEvent, { readonly sha: string }>;

const steps = {
  coding: "Report the code SHA when ready to publish.",
  escalated: "Wait for the user to resume or cancel.",
  done: "Delivery complete.",
  cancelled: "Delivery cancelled.",
} as const;

export function requiredStep(loop: DeliveryLoop) {
  if (loop.stage === "ci") return `Report CI for ${loop.publishedSha} on main.`;
  if (loop.stage !== "publishing") return steps[loop.stage];
  if (loop.deliveryMode === "direct") return `Push ${loop.headSha} to main by fast-forward.`;
  return loop.prUrl
    ? `Watch ${loop.prUrl} with watch_pull_request. Wait for external approval, merge, then report merged with the SHA on main.`
    : `Open a PR for ${loop.headSha} and wait for external approval. Report published with prUrl.`;
}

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
        | "missing_pr_url"
        | "unexpected_pr_url"
        | "unexpected_merge"
        | "pr_not_published"
        | "stale_sha";
    };

const accepted = (loop: DeliveryLoop, duplicate = false): DeliveryResult => ({
  ok: true,
  loop,
  duplicate,
  requiredStep: requiredStep(loop),
});

const wrongStage = { ok: false, reason: "wrong_stage" } as const;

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
      deliveryMode: event.deliveryMode ?? DEFAULT_SERVER_SETTINGS.deliveryMode,
      heldStage: null,
      round: 0,
      fixRounds: 0,
      maxRounds,
      headSha: null,
      publishedSha: null,
      ci: null,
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
      if (stage === "coding" && loop.fixRounds === 0 && loop.ci?.status === "failed") {
        return duplicate();
      }
      if (stage !== "escalated" || !loop.heldStage) return wrongStage;
      return accepted({ ...loop, stage: loop.heldStage, heldStage: null, fixRounds: 0, updatedAt });
    case "code_ready": {
      if (stage === "publishing" && headSha === event.sha) return duplicate();
      if (stage !== "coding" && stage !== "publishing") return wrongStage;
      if (event.sha === headSha) return { ok: false, reason: "unchanged_sha" };
      const {
        prUrl: _previousPr,
        pollCount: _count,
        pollAfter: _after,
        ciObservation: _observation,
        ...current
      } = loop;
      return accepted({
        ...current,
        stage: "publishing",
        round: loop.round + 1,
        headSha: event.sha,
        publishedSha: null,
        ci: null,
        updatedAt,
      });
    }
    case "published":
      if (event.sha !== headSha) return { ok: false, reason: "stale_sha" };
      if (loop.deliveryMode === "pr") {
        const prUrl = event.prUrl?.trim();
        if (!prUrl || !/^https?:\/\/\S+$/i.test(prUrl) || !URL.canParse(prUrl)) {
          return { ok: false, reason: "missing_pr_url" };
        }
        if (loop.prUrl === prUrl) return duplicate();
        if (stage !== "publishing" || loop.prUrl) return wrongStage;
        return accepted({ ...loop, prUrl, updatedAt });
      }
      if (event.prUrl !== undefined) return { ok: false, reason: "unexpected_pr_url" };
      if (loop.publishedSha === event.sha) return duplicate();
      if (stage !== "publishing") return wrongStage;
      return accepted({ ...loop, stage: "ci", publishedSha: event.sha, updatedAt });
    case "merged":
      if (loop.deliveryMode === "direct") return { ok: false, reason: "unexpected_merge" };
      if (!loop.prUrl) return { ok: false, reason: "pr_not_published" };
      if (loop.publishedSha === event.sha) return duplicate();
      if (stage !== "publishing") return wrongStage;
      return accepted({ ...loop, stage: "ci", publishedSha: event.sha, updatedAt });
    case "ci": {
      if (event.sha !== (loop.publishedSha ?? headSha)) return { ok: false, reason: "stale_sha" };
      const ci = { status: event.status, url: event.url ?? null };
      if (loop.ci?.status === ci.status && loop.ci.url === ci.url) return duplicate();
      if (stage !== "ci") return wrongStage;
      const { pollCount: _count, pollAfter: _after, ciObservation: _observation, ...rest } = loop;
      const checked = { ...rest, ci, updatedAt };
      if (ci.status === "passed") return accepted({ ...checked, stage: "done" });
      const fixRounds = loop.fixRounds + 1;
      const escalated = fixRounds > loop.maxRounds;
      return accepted({
        ...checked,
        fixRounds,
        stage: escalated ? "escalated" : "coding",
        heldStage: escalated ? "coding" : null,
      });
    }
  }
}
