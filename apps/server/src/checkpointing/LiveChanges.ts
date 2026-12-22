import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import type {
  OrchestrationGetFullThreadDiffInput,
  OrchestrationGetFullThreadDiffResult,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import { checkpointRefForScopeOrdinal } from "../orchestration-v2/CheckpointService.ts";
import type { ProjectionCheckpointContext } from "../orchestration-v2/ProjectionStore.ts";
import { WORKSPACE_GIT_HARDENED_CONFIG_ARGS } from "../vcs/VcsProcess.ts";
import { parseTurnDiffFilesFromNumstat } from "./Diffs.ts";

const limit = 64 * 1024;

const readGitChanges = Effect.fn("checkpoint.readGitChanges")(function* (
  cwd: string,
  base: string,
  end: string | undefined,
  selected: string | undefined,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const runner = yield* VcsProcess.VcsProcess;
  const directory = end ? undefined : yield* fs.makeTempDirectoryScoped({ prefix: "t3-live-" });
  const git = (args: string[]) =>
    runner.run({
      operation: "checkpoint.readGitChanges",
      command: "git",
      args: [...WORKSPACE_GIT_HARDENED_CONFIG_ARGS, "--literal-pathspecs", ...args],
      cwd,
      timeoutMs: 15000,
      maxOutputBytes: limit,
      ...(directory ? { env: { GIT_INDEX_FILE: path.join(directory, "index") } } : {}),
    });
  if (directory) {
    // Intent-to-add in a private index exposes new files without touching the user's index.
    yield* git(["read-tree", base]);
    yield* git(["add", "-N", "--", "."]);
  }
  const diff = ["diff", "--no-ext-diff", "--no-textconv", "-M", base, ...(end ? [end] : [])];
  const stats = yield* git([...diff, "--numstat", "-z", "--"]);
  const all = parseTurnDiffFilesFromNumstat(
    stats.stdout.slice(0, stats.stdout.lastIndexOf("\0") + 1),
  );
  const files = all.slice(0, 100);
  const file = files.find((f) => f.path === selected);
  const patch = file
    ? yield* git([...diff, "--", ...(file.previousPath ? [file.previousPath] : []), file.path])
    : undefined;
  return {
    diff: patch?.stdout ?? "",
    changes: {
      files,
      filesTruncated: stats.stdoutTruncated || all.length > files.length,
      diffTruncated: patch?.stdoutTruncated ?? false,
      source: end ? ("checkpoint" as const) : ("workspace" as const),
    },
  };
}, Effect.scoped);

export const readLiveChanges = Effect.fn("checkpoint.readLiveChanges")(function* (
  input: OrchestrationGetFullThreadDiffInput,
  context: ProjectionCheckpointContext,
  root: string | undefined,
) {
  const scopes = context.checkpointScopes
    .filter((s) => s.kind === "root_run")
    .sort(
      (a, b) =>
        context.runs.findIndex((r) => r.id === a.runId) -
        context.runs.findIndex((r) => r.id === b.runId),
    );
  const scope = scopes[0];
  const latest = context.runs.at(-1);
  const active = latest && ["starting", "running", "waiting"].includes(latest.status);
  const ids = new Set(scopes.map((s) => s.id));
  const end = context.checkpoints
    .filter(
      (c) =>
        ids.has(c.scopeId) && c.status === "ready" && c.runId !== null && c.appRunOrdinal !== null,
    )
    .sort((a, b) => (b.appRunOrdinal ?? 0) - (a.appRunOrdinal ?? 0))[0];
  const range = {
    threadId: input.threadId,
    fromTurnCount: 0,
    toTurnCount: end?.appRunOrdinal ?? 0,
  };
  const unavailable: OrchestrationGetFullThreadDiffResult = {
    ...range,
    diff: "",
    changes: { files: [], filesTruncated: false, diffTruncated: false, source: "unavailable" },
  };
  if (!scope || (!active && !end)) return unavailable;
  const base = yield* checkpointRefForScopeOrdinal({
    scopeId: scope.id,
    ordinalWithinScope: 0,
  }).pipe(Effect.provide(NodeCrypto.layer));
  const read = (cwd: string, ref: string | undefined) =>
    readGitChanges(cwd, base, ref, input.changes?.path).pipe(
      Effect.map((result) => ({ ...range, ...result })),
    );
  return yield* read(scopes.at(-1)?.cwd ?? scope.cwd, active ? undefined : end?.ref).pipe(
    Effect.catch(() => (root && end ? read(root, end.ref) : Effect.succeed(unavailable))),
    Effect.orElseSucceed(() => unavailable),
  );
});
