#!/usr/bin/env node
// @effect-diagnostics nodeBuiltinImport:off - The queue needs the OS temp directory and a native SQLite transaction.
import * as NodeOS from "node:os";
import * as NodeSqlite from "node:sqlite";

import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Config from "effect/Config";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { Argument, Command } from "effect/cli";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

class QueueError extends Schema.TaggedError<QueueError, { readonly brand: unique symbol }>()(
  "TypecheckQueueError",
  {
    cause: Schema.Defect(),
  },
) {}

const decodeManifest = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Struct({ bin: Schema.Record(Schema.String, Schema.String) })),
);

function alive(pid: number) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return !(error instanceof Error && "code" in error && error.code === "ESRCH");
  }
}

// Check liveness and grant a slot in one transaction. Never unlink a lock that
// another checkout could have acquired since the liveness check.
function tryAcquire(file: string, limit: number, enqueue: boolean) {
  using db = new NodeSqlite.DatabaseSync(file, { timeout: 5000 });
  db.exec("BEGIN IMMEDIATE");
  if (enqueue) {
    db.exec("CREATE TABLE IF NOT EXISTS queue (pid INTEGER UNIQUE, running INTEGER DEFAULT 0)");
    db.prepare("INSERT OR REPLACE INTO queue (pid) VALUES (?)").run(process.pid);
  }
  let running = 0;
  let ahead = 0;
  let found = false;
  for (const row of db.prepare("SELECT pid, running FROM queue ORDER BY rowid").all()) {
    const pid = Number(row.pid);
    if (pid === process.pid) found = true;
    else if (!alive(pid)) db.prepare("DELETE FROM queue WHERE pid = ?").run(pid);
    else if (row.running) running++;
    else if (!found) ahead++;
  }
  const granted = found && ahead === 0 && running < limit;
  if (granted) db.prepare("UPDATE queue SET running = 1 WHERE pid = ?").run(process.pid);
  db.exec("COMMIT");
  return { granted, position: ahead + 1 };
}

export const waitForTypecheck = Effect.fn("typecheck.waitForTypecheck")(function* () {
  const ci = yield* Config.String("CI").pipe(Config.withDefault(""));
  if (
    (ci && ci !== "false") ||
    (yield* Config.String("GITHUB_ACTIONS").pipe(Config.withDefault(""))) === "true"
  )
    return;
  const limit = yield* Config.schema(
    Schema.Int.check(Schema.isGreaterThan(0)),
    "T3CODE_TYPECHECK_CONCURRENCY",
  ).pipe(Config.withDefault(2));
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const user = NodeOS.userInfo();
  const dir = path.join(
    NodeOS.tmpdir(),
    `t3code-typecheck-${user.uid < 0 ? user.username : user.uid}`,
  );
  yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 });
  const file = path.join(dir, "queue.sqlite");
  let enqueue = true;
  while (true) {
    const result = yield* Effect.try({
      try: () => tryAcquire(file, limit, enqueue),
      catch: (cause) => new QueueError({ cause }),
    });
    if (result.granted) return;
    if (enqueue) {
      yield* Console.error(
        `[typecheck] Waiting for a local slot (limit ${limit}, queue position ${result.position})`,
      );
      enqueue = false;
    }
    yield* Effect.sleep("200 millis");
  }
});

const command = Command.make(
  "typecheck",
  {
    tool: Argument.Literals("tool", ["effect-tsgo", "astro"]),
    args: Argument.String("arg").pipe(Argument.variadic()),
  },
  ({ tool, args }) =>
    Effect.gen(function* () {
      yield* waitForTypecheck();
      // Keep the queue PID through the compiler, including signals and exit status.
      if (process.execve && (yield* HostProcess.Platform) !== "win32") {
        process.execve("/usr/bin/env", ["env", tool, ...args]);
      }

      // Windows cannot exec a .cmd shim directly. Run its declared Node entry.
      const path = yield* Path.Path;
      const fs = yield* FileSystem.FileSystem;
      const dir =
        tool === "astro"
          ? path.resolve("node_modules/astro")
          : path.resolve(import.meta.dirname, "../node_modules/@effect/tsgo");
      const manifest = yield* fs.readFileString(path.join(dir, "package.json"));
      const { bin } = yield* decodeManifest(manifest);
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const child = yield* spawner.spawn(
        ChildProcess.make(process.execPath, [path.join(dir, bin[tool]!), ...args], {
          stdin: "inherit",
          stdout: "inherit",
          stderr: "inherit",
        }),
      );
      const status = yield* child.exitStatus;
      if (status._tag === "Exited") process.exitCode = status.code;
      else process.kill(process.pid, status.signal);
    }).pipe(Effect.scoped),
);

if (import.meta.main) {
  const program = Command.run(command, { version: "0.0.0" }).pipe(
    Effect.catchTags({
      ConfigError: Effect.fn("typecheck.ConfigError")(function* () {
        yield* Console.error("T3CODE_TYPECHECK_CONCURRENCY must be a positive integer.");
        process.exitCode = 1;
      }),
    }),
    Effect.provide([
      ConfigProvider.layer(ConfigProvider.fromEnv({ preserveEmptyStrings: true })),
      NodeServices.layer,
    ]),
  );
  if (Effect.runSync(HostProcess.Platform) === "win32") NodeRuntime.runMain(program);
  else await Effect.runPromise(program);
}
