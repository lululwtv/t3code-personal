import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProjectId, ThreadId } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { canBindCoordinator, readPairedMain } from "./coordinatorBindings.ts";

it.effect("discovers only the paired local thread in the owner's default home", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const home = yield* fs.makeTempDirectoryScoped();
    const baseDir = path.join(home, ".t3");
    const read = (base = baseDir, devUrl?: URL) =>
      readPairedMain({ baseDir: base, devUrl }).pipe(
        Effect.provideService(HostProcess.HomeDirectory, home),
        Effect.provideService(HostProcess.Environment, {}),
      );
    assert.isNull(yield* read());
    yield* fs.makeDirectory(path.join(home, ".superproxy"));
    yield* fs.writeFileString(
      path.join(home, ".superproxy", "config.json"),
      JSON.stringify({
        other: "ignored",
        telegram: { mainThreadId: "fixture-main", other: "ignored" },
      }),
    );
    assert.equal(yield* read(), "fixture-main");
    assert.isUndefined(yield* read(path.join(home, "fixture")));
    assert.isUndefined(yield* read(baseDir, new URL("http://localhost")));
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
it("requires an active local root and matching project", () => {
  const root = {
    projectId: ProjectId.make("one"),
    lineage: {
      parentThreadId: null,
      rootThreadId: ThreadId.make("root"),
      relationshipToParent: null,
    },
    archivedAt: null,
    deletedAt: null,
    settledAt: null,
    settledOverride: null,
  };
  assert.isTrue(canBindCoordinator(root, "one"));
  assert.isFalse(canBindCoordinator(null));
  assert.isFalse(canBindCoordinator(root, "two"));
  assert.isFalse(canBindCoordinator({ ...root, settledOverride: "settled" }));
  assert.isFalse(
    canBindCoordinator({
      ...root,
      lineage: {
        ...root.lineage,
        parentThreadId: ThreadId.make("parent"),
        relationshipToParent: "subagent",
      },
    }),
  );
  assert.isFalse(
    canBindCoordinator({ ...root, linkOrigin: { sessionId: "session", label: "remote" } }),
  );
});
