// @effect-diagnostics nodeBuiltinImport:off - Bound git and gh subprocesses share the probe abort signal.
import * as NodeChildProcess from "node:child_process";
import { delegatedCompletionReport } from "./delegatedCompletion.ts";
import * as NodeUtil from "node:util";
import { parseGitRemoteRepository } from "@t3tools/shared/git";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import {
  CI_POLL_LIMIT,
  DeliveryLoop,
  reduceDeliveryLoop,
  type DeliveryEvent,
} from "./DeliveryLoop.ts";

const decodeLoop = Schema.decodeEffect(Schema.fromJsonString(DeliveryLoop));
const encodeLoop = Schema.encodeEffect(Schema.fromJsonString(DeliveryLoop));
const encodeStages = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.String)),
);
const run = NodeUtil.promisify(NodeChildProcess.execFile);
const full = /^[a-f0-9]{40}$/;
export const deliveryBase = (cwd: string) =>
  Effect.promise(async (signal) => {
    try {
      const { stdout } = await run("git", ["ls-remote", "origin", "refs/heads/main"], {
        cwd,
        signal,
        timeout: 5000,
        env: { ...process.env, GIT_TERMINAL_PROMPT: "0" },
      });
      const sha = stdout.split("\t")[0];
      return sha && full.test(sha) ? sha : undefined;
    } catch {
      return undefined;
    }
  });

function deliveryCandidates(result: string | null) {
  const structured = delegatedCompletionReport(result).completion?.commitShas;
  const values = structured ?? result?.match(/\b[0-9a-f]{40}\b/gi) ?? [];
  const unique = [...new Set(values.map((value) => value.toLowerCase()))];
  return unique.length <= 16 && unique.every((value) => full.test(value)) ? unique : [];
}

const observe = async (
  cwd: string,
  sha: string,
  mode: "direct" | "pr" | "ci" | "ancestry",
  signal: AbortSignal,
  base?: string,
) => {
  const command = async (bin: string, args: string[]) =>
    (await run(bin, args, { cwd, signal, timeout: 15000, maxBuffer: 1048576 })).stdout.trim();
  const repo = parseGitRemoteRepository(await command("git", ["remote", "get-url", "origin"]));
  if (repo?.host !== "github.com" || !/^[-.\w]+\/[-.\w]+$/.test(repo.path)) return null;
  const api = (path: string, filter: string) =>
    command("gh", [
      "api",
      "--hostname",
      "github.com",
      "repos/" + repo.path + "/" + path,
      "--jq",
      filter,
    ]);
  if (mode === "ci") {
    const [owner, name] = repo.path.split("/");
    const state = await command("gh", [
      "api",
      "--hostname",
      "github.com",
      "graphql",
      "-f",
      'query=query {repository(owner:"' +
        owner +
        '",name:"' +
        name +
        '"){object(oid:"' +
        sha +
        '"){... on Commit{oid statusCheckRollup{state contexts{totalCount}}}}}}',
      "--jq",
      '.data.repository.object | select(.oid=="' +
        sha +
        '") | if (.statusCheckRollup.contexts.totalCount // 0)==0 then "none" else .statusCheckRollup.state end',
    ]);
    const status =
      state === "SUCCESS"
        ? "passed"
        : state === "FAILURE" || state === "ERROR"
          ? "failed"
          : state === "PENDING" || state === "EXPECTED"
            ? "pending"
            : state === "none"
              ? "none"
              : "unavailable";
    return {
      status,
      url: "https://github.com/" + repo.path + "/commit/" + sha + "/checks",
    } as const;
  }
  let published = sha;
  let prUrl: string | undefined;
  if (mode === "pr") {
    const rows = (
      await api(
        "commits/" + sha + "/pulls?per_page=100",
        '.[] | select(.merged_at and .base.ref=="main" and (.base.repo.full_name|ascii_downcase)=="' +
          repo.path +
          '") | [.merge_commit_sha,.html_url]|@tsv',
      )
    ).split("\n");
    if (rows.length !== 1) return null;
    const [merge, url] = rows[0]!.split("\t");
    if (!merge || !full.test(merge) || !url) return null;
    published = merge;
    prUrl = url.trim();
  }
  if (!base || !full.test(base) || published === base) return null;
  const distance = Number(
    await api(
      "compare/" + base + "..." + published + "?per_page=1",
      'if .status=="ahead" then .ahead_by else 0 end',
    ),
  );
  if (!Number.isSafeInteger(distance) || distance <= 0) return null;
  const publication = { published, prUrl, distance };
  if (mode === "ancestry") return publication;
  const relation = await api("compare/" + published + "...main?per_page=1", ".status");
  return relation === "identical" || relation === "ahead" ? publication : null;
};
const backoff = (count: number) => Math.min(300000, 15000 * 2 ** (count - 1));
export const DeliveryProbe = Context.Reference<typeof observe>("DelegateDelivery/probe", {
  defaultValue: () => observe,
});

export const startDelivery = Effect.fn("DelegateDelivery.start")(function* (
  notify: (owner: string) => Effect.Effect<unknown>,
) {
  const sql = yield* SqlClient.SqlClient;
  const probe = yield* DeliveryProbe;
  const signals = yield* Queue.sliding<void>(1);
  const attempted = new Map<string, { key: string; count: number; retryAt?: number }>();
  const scan = Effect.gen(function* () {
    const rows = yield* sql<{
      id: string;
      owner: string;
      json: string;
      cwd: string;
      result: string | null;
      stamp: string | null;
      status: string | null;
    }>`
 SELECT d.item_id id,d.owner_thread_id owner,d.loop_json AS json,p.workspace_root cwd,s.updated_at stamp,s.status status,json_extract(s.payload_json,'$.result') result
 FROM roadmap_delegates d JOIN orchestration_v2_projection_threads t ON t.thread_id=d.owner_thread_id JOIN projection_projects p ON p.project_id=t.project_id
 LEFT JOIN orchestration_v2_projection_subagents s ON s.subagent_id=d.item_id AND s.thread_id=d.owner_thread_id
 WHERE t.deleted_at IS NULL AND p.deleted_at IS NULL AND json_valid(d.loop_json) AND json_extract(d.loop_json,'$.stage') IN ('coding','publishing','ci')`;
    let next = Infinity;
    const cache = new Map<string, Promise<Awaited<ReturnType<typeof observe>> | undefined>>();
    for (const row of rows) {
      yield* Effect.gen(function* () {
        let loop = yield* decodeLoop(row.json);
        const previousObservation = loop.ciObservation;
        const ci = loop.stage === "ci";
        const candidates = deliveryCandidates(row.result);
        const now = DateTime.toEpochMillis(yield* DateTime.now);
        const base = loop.deliveryBase;
        if (!base || !full.test(base) || row.status !== "completed") return;
        const mode = ci ? "ci" : loop.deliveryMode;
        const read = (candidate: string, ancestor?: string) =>
          Effect.promise((signal) => {
            const operation = ancestor ? "ancestry" : mode;
            const key = [row.cwd, candidate, operation, ancestor ?? base].join("\0");
            const request =
              cache.get(key) ??
              probe(row.cwd, candidate, operation, signal, ancestor ?? base).catch(() => undefined);
            cache.set(key, request);
            return request;
          });
        let sha: string;
        let fact: Awaited<ReturnType<typeof observe>>;
        if (ci) {
          if (
            !loop.publishedSha ||
            !full.test(loop.publishedSha) ||
            !candidates.includes(loop.headSha ?? "") ||
            (loop.pollCount ?? 0) >= CI_POLL_LIMIT
          )
            return;
          if (loop.pollAfter && loop.pollAfter > now) {
            next = Math.min(next, loop.pollAfter);
            return;
          }
          sha = loop.publishedSha;
          fact = (yield* read(sha)) ?? null;
        } else {
          const key = [row.stamp, ...candidates].join(":");
          if (!candidates.length) return;
          const previous = attempted.get(row.id);
          const count = previous?.key === key ? previous.count : 0;
          if (previous?.key === key) {
            if (!previous.retryAt) return;
            if (previous.retryAt > now) {
              next = Math.min(next, previous.retryAt);
              return;
            }
          }
          attempted.set(row.id, { key, count });
          const retry = Effect.gen(function* () {
            if (count + 1 >= 24) return;
            const retryAt = DateTime.toEpochMillis(yield* DateTime.now) + backoff(count + 1);
            attempted.set(row.id, { key, count: count + 1, retryAt });
            next = Math.min(next, retryAt);
          });
          const matches = [];
          for (const candidate of candidates) {
            if (candidate === base) continue;
            const observation = yield* read(candidate);
            if (observation === undefined) return yield* retry;
            if (observation && "published" in observation) matches.push({ candidate, observation });
          }
          // Distance orders a chain, but separate branches can have different lengths.
          matches.sort((a, b) => a.observation.distance - b.observation.distance);
          for (let i = 1; i < matches.length; i++) {
            const older = matches[i - 1]!.observation.published;
            const newer = matches[i]!.observation.published;
            if (older === newer) continue;
            const relation = yield* read(newer, older);
            if (relation === undefined) return yield* retry;
            if (!relation || !("published" in relation)) return;
          }
          const match = matches.at(-1);
          if (!match) return;
          sha = match.candidate;
          fact = match.observation;
          if (loop.ci?.status === "failed" && loop.headSha === sha) return;
        }
        const at = DateTime.formatIso(yield* DateTime.now);
        const stages: Record<string, string> = {};
        function apply(event: DeliveryEvent) {
          const result = reduceDeliveryLoop(loop, event, at);
          if (!result.ok) return false;
          loop = result.loop;
          if (!result.duplicate) stages[loop.stage] = at;
          return true;
        }
        if (ci) {
          const status = fact && "status" in fact ? fact.status : "unavailable";
          if (status === "passed" || status === "failed") {
            if (
              !apply({
                type: "ci",
                sha,
                status,
                ...(fact && "url" in fact ? { url: fact.url } : {}),
              })
            )
              return;
          } else {
            const pollCount = (loop.pollCount ?? 0) + 1;
            const pollAfter = DateTime.toEpochMillis(yield* DateTime.now) + backoff(pollCount);
            loop = {
              ...loop,
              ciObservation:
                pollCount === CI_POLL_LIMIT && status === "pending" ? "unavailable" : status,
              pollCount,
              pollAfter,
            };
            if (pollCount < CI_POLL_LIMIT) next = Math.min(next, pollAfter);
          }
        } else {
          if (!fact || !("published" in fact) || !apply({ type: "code_ready", sha })) return;
          if (!apply({ type: "published", sha, ...(fact.prUrl ? { prUrl: fact.prUrl } : {}) }))
            return;
          if (mode === "pr" && !apply({ type: "merged", sha: fact.published })) return;
          next = 0;
        }
        const changed =
          yield* sql`UPDATE roadmap_delegates SET loop_json=${yield* encodeLoop(loop)},stages=json_patch(stages,${yield* encodeStages(stages)}) WHERE item_id=${row.id} AND loop_json=${row.json} AND (SELECT updated_at FROM orchestration_v2_projection_subagents WHERE subagent_id=${row.id}) IS ${row.stamp} RETURNING item_id`;
        if (
          changed.length &&
          (!ci ||
            loop.ciObservation !== previousObservation ||
            loop.stage !== "ci" ||
            (loop.ciObservation === "none" && loop.pollCount === CI_POLL_LIMIT))
        )
          yield* notify(row.owner);
        if (loop.stage === "done") attempted.delete(row.id);
      }).pipe(Effect.catch(Effect.logWarning));
    }
    return next;
  });
  yield* Effect.forkScoped(
    Effect.forever(
      Effect.gen(function* () {
        const next = yield* scan.pipe(Effect.orElseSucceed(() => Infinity));
        const wait = Queue.take(signals);
        if (next === Infinity) yield* wait;
        else
          yield* wait.pipe(
            Effect.timeoutOrElse({
              duration: Math.max(0, next - DateTime.toEpochMillis(yield* DateTime.now)),
              orElse: () => Effect.void,
            }),
          );
      }),
    ),
  );
  return Queue.offer(signals, undefined);
});
