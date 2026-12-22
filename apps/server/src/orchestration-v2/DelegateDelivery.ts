// @effect-diagnostics nodeBuiltinImport:off - Bound git and gh subprocesses share the probe abort signal.
import * as NodeChildProcess from "node:child_process";
import * as NodeUtil from "node:util";
import { parseGitRemoteRepository } from "@t3tools/shared/git";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { DeliveryLoop, reduceDeliveryLoop, type DeliveryEvent } from "./DeliveryLoop.ts";

const decodeLoop = Schema.decodeEffect(Schema.fromJsonString(DeliveryLoop));
const encodeLoop = Schema.encodeEffect(Schema.fromJsonString(DeliveryLoop));
const encodeStages = Schema.encodeEffect(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.String)),
);
const run = NodeUtil.promisify(NodeChildProcess.execFile);
const full = /^[a-f0-9]{40}$/;
const observe = async (
  cwd: string,
  sha: string,
  mode: "direct" | "pr" | "ci",
  signal: AbortSignal,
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
    const [merge, url] = (
      await api(
        "commits/" + sha + "/pulls",
        '.[] | select(.merged_at and .base.ref=="main" and (.base.repo.full_name|ascii_downcase)=="' +
          repo.path +
          '" and (.head.sha=="' +
          sha +
          '" or .merge_commit_sha=="' +
          sha +
          '")) | [.merge_commit_sha,.html_url]|@tsv',
      )
    ).split("\t");
    if (!merge || !full.test(merge) || !url) return null;
    published = merge;
    prUrl = url.trim();
  }
  const relation = await api("compare/" + published + "...main?per_page=1", ".status");
  return relation === "identical" || relation === "ahead" ? { published, prUrl } : null;
};
export const DeliveryProbe = Context.Reference<typeof observe>("DelegateDelivery/probe", {
  defaultValue: () => observe,
});

export const startDelivery = Effect.fn("DelegateDelivery.start")(function* (
  notify: (owner: string) => Effect.Effect<unknown>,
) {
  const sql = yield* SqlClient.SqlClient;
  const probe = yield* DeliveryProbe;
  const signals = yield* Queue.sliding<void>(1);
  const attempted = new Map<string, string>();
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
    const cache = new Map<string, ReturnType<typeof observe>>();
    for (const row of rows) {
      yield* Effect.gen(function* () {
        let loop = yield* decodeLoop(row.json);
        const previousObservation = loop.ciObservation;
        const ci = loop.stage === "ci";
        const hint = row.result?.match(/\b[0-9a-f]{40}\b/i)?.[0]?.toLowerCase();
        if (
          ci &&
          hint &&
          loop.headSha &&
          full.test(loop.headSha) &&
          hint !== loop.headSha &&
          hint !== loop.publishedSha
        )
          return;
        const sha = ci ? loop.publishedSha : hint;
        if (!sha || !full.test(sha)) return;
        const now = DateTime.toEpochMillis(yield* DateTime.now);
        const key = row.stamp + ":" + sha;
        if (!ci) {
          if (
            row.status !== "completed" ||
            attempted.get(row.id) === key ||
            (loop.ci?.status === "failed" && loop.headSha === sha)
          )
            return;
          attempted.set(row.id, key);
        } else {
          if ((loop.pollCount ?? 0) >= 24 || (row.status && row.status !== "completed")) return;
          if (loop.pollAfter && loop.pollAfter > now) {
            next = Math.min(next, loop.pollAfter);
            return;
          }
        }
        const mode = ci ? "ci" : loop.deliveryMode;
        const cacheKey = row.cwd + "\0" + sha + mode;
        const fact = yield* Effect.promise((signal) => {
          const read = cache.get(cacheKey) ?? probe(row.cwd, sha, mode, signal).catch(() => null);
          cache.set(cacheKey, read);
          return read;
        });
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
            const pollAfter =
              DateTime.toEpochMillis(yield* DateTime.now) +
              Math.min(300000, 15000 * 2 ** (pollCount - 1));
            loop = {
              ...loop,
              ciObservation: pollCount === 24 && status === "pending" ? "unavailable" : status,
              pollCount,
              pollAfter,
            };
            if (pollCount < 24) next = Math.min(next, pollAfter);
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
          (!ci || loop.ciObservation !== previousObservation || loop.stage !== "ci")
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
