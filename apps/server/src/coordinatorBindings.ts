import {
  isListedThreadLineage,
  type OrchestrationV2ThreadShell,
  ThreadId,
} from "@t3tools/contracts";
export { globalCoordinatorSelection } from "@t3tools/shared/model";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

type Candidate = Pick<
  OrchestrationV2ThreadShell,
  | "projectId"
  | "lineage"
  | "linkOrigin"
  | "archivedAt"
  | "deletedAt"
  | "delegatedFrom"
  | "settledOverride"
  | "settledAt"
>;

export function canBindCoordinator(shell: Candidate | null, projectId?: string) {
  return (
    shell !== null &&
    shell.archivedAt === null &&
    shell.deletedAt === null &&
    shell.settledOverride !== "settled" &&
    shell.settledAt === null &&
    isListedThreadLineage(shell.lineage) &&
    shell.lineage.parentThreadId === null &&
    !shell.delegatedFrom &&
    !shell.linkOrigin &&
    (projectId === undefined || shell.projectId === projectId)
  );
}

const decodeBridge = Schema.decodeOption(
  Schema.fromJsonString(
    Schema.Struct({
      telegram: Schema.optionalKey(Schema.Struct({ mainThreadId: ThreadId })),
    }),
  ),
);

// undefined skips discovery; null releases a previous pin after the local bridge was removed.
export const readPairedMain = Effect.fn("readPairedMain")(function* (config: {
  baseDir: string;
  devUrl: URL | undefined;
}) {
  const home = yield* HostProcess.HomeDirectory;
  const path = yield* Path.Path;
  if (config.devUrl || config.baseDir !== path.join(home, ".t3")) return undefined;
  const env = yield* HostProcess.Environment;
  const bridgeHome = env.SUPERPROXY_HOME || path.join(home, ".superproxy");
  if (!path.isAbsolute(bridgeHome)) return undefined;
  const fs = yield* FileSystem.FileSystem;
  const file = path.join(bridgeHome, "config.json");
  if (!(yield* fs.exists(file))) return null;
  const stat = yield* fs.stat(file);
  const uid = yield* HostProcess.UserId;
  if (stat.type !== "File" || uid === undefined || Option.getOrUndefined(stat.uid) !== uid)
    return undefined;
  const record = decodeBridge(yield* fs.readFileString(file));
  if (Option.isNone(record)) {
    yield* Effect.logWarning("Coordinator bridge configuration is invalid.");
    return undefined;
  }
  return record.value.telegram?.mainThreadId ?? null;
});
