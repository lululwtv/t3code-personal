import { useAtomValue } from "@effect/atom-react";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import { threadFamilyRead } from "@t3tools/client-runtime/state/threads";
import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import { AsyncResult, Atom } from "effect/reactivity";
import { useEffect } from "react";
import { appAtomRegistry } from "../rpc/atomRegistry";
import { environmentThreadDetails, environmentThreadStateAtom, threadFamilies } from "./threads";

const decodeScope = Schema.decodeUnknownSync(
  Schema.Struct({ environmentId: EnvironmentId, threadIds: Schema.Array(ThreadId) }),
);
export const coordinatorRecordsAtom = Atom.family((key: string) => {
  const scope = decodeScope(JSON.parse(key));
  return Atom.make((get) => {
    const records = scope.threadIds.map((threadId) => {
      const ref = scopeThreadRef(scope.environmentId, threadId);
      // One refcounted detail stream per bound main; releasing this atom closes them.
      get.mount(environmentThreadStateAtom(ref.environmentId, ref.threadId));
      const detail = get(environmentThreadDetails.quietThreadAtom(ref));
      const status = get(environmentThreadDetails.statusAtom(ref));
      const error = get(environmentThreadDetails.errorAtom(ref));
      const family = get(threadFamilies.familyAtom(ref.environmentId, ref.threadId));
      const familyState = threadFamilyRead(family);
      return {
        detail,
        status,
        error,
        familyState,
        family: AsyncResult.getOrElse(family, () => null),
      };
    });
    const loadedMainCount = records.filter(
      (record) =>
        record.detail !== null &&
        record.status === "live" &&
        record.error === null &&
        record.familyState === "settled",
    ).length;
    return {
      subagents: records.flatMap((record) => record.detail?.projection.subagents ?? []),
      threads: records.flatMap((record) => record.family?.threads ?? []),
      loadedMainCount,
      missingMainCount: records.length - loadedMainCount,
      failedMainCount: records.filter(
        (record) =>
          record.error !== null || record.familyState === "failed" || record.status === "deleted",
      ).length,
      pending: records.some(
        (record) =>
          (record.error === null &&
            (record.status === "empty" || record.status === "synchronizing")) ||
          record.familyState === "pending",
      ),
    };
  });
});

export function useCoordinatorRecords(
  environmentId: EnvironmentId,
  threadIds: ReadonlyArray<ThreadId>,
) {
  const key = JSON.stringify({ environmentId, threadIds: [...new Set(threadIds)].sort() });
  const records = useAtomValue(coordinatorRecordsAtom(key));
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- mounts bound main families while their dashboard is visible and releases them on scope change/unmount
  useEffect(() => {
    const scope = decodeScope(JSON.parse(key));
    const releases = scope.threadIds.map((threadId) =>
      threadFamilies.mount(appAtomRegistry, scope.environmentId, threadId),
    );
    return () => {
      for (const release of releases) release();
    };
  }, [key]);
  return records;
}
