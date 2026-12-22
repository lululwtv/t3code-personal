import type { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { useGT } from "gt-react";
import { useEffect, useEffectEvent, useRef, useState } from "react";
import { useThreadShell } from "../state/entities";
import { orchestrationEnvironment } from "../state/orchestration";
import { useEnvironmentQuery } from "../state/query";
import { Button } from "./ui/button";

export function RoadmapFiles({
  environmentId,
  threadId,
}: {
  environmentId: EnvironmentId;
  threadId: ThreadId;
}) {
  const gt = useGT();
  const shell = useThreadShell({ environmentId, threadId });
  const [selected, select] = useState<string | null>(null);
  const input = { threadId, toTurnCount: 0 };
  const list = useEnvironmentQuery(
    orchestrationEnvironment.liveChanges({ environmentId, input: { ...input, changes: {} } }),
  );
  const changes = list.data?.changes;
  const files = changes?.files ?? [];
  const path = files.find((f) => f.path === selected)?.path ?? files.at(-1)?.path;
  const patch = useEnvironmentQuery(
    path
      ? orchestrationEnvironment.liveChanges({
          environmentId,
          input: { ...input, changes: { path } },
        })
      : null,
  );
  const refresh = () => {
    list.refresh();
    if (path) patch.refresh();
  };
  const onActivity = useEffectEvent(refresh);
  const previous = useRef(shell);
  const last = useRef(0);
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- coalesce streaming shell updates into a trailing RPC refresh
  useEffect(() => {
    if (previous.current === shell) return;
    const handle = window.setTimeout(
      () => {
        previous.current = shell;
        last.current = performance.now();
        onActivity();
      },
      Math.max(0, last.current + 1000 - performance.now()),
    );
    return () => window.clearTimeout(handle);
  }, [shell]);
  if (list.error || patch.error)
    return (
      <div role="alert">
        {list.error ?? patch.error}{" "}
        <Button variant="outline" size="compact" onClick={refresh}>{gt`Retry`}</Button>
      </div>
    );
  if (!list.data) return <p role="status">{gt`Loading files…`}</p>;
  if (!changes || changes.source === "unavailable")
    return <p role="status">{gt`Changes unavailable`}</p>;
  if (!files.length && !changes.filesTruncated) return <p role="status">{gt`No changed files`}</p>;
  return (
    <div className="grid min-w-0 gap-3 text-xs md:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
      <div className="max-h-72 overflow-auto">
        <p className="mb-2 font-medium text-muted-foreground">
          {changes.source === "checkpoint" ? gt`Checkpoint` : gt`Workspace`}
        </p>
        {files.map((file) => (
          <button
            type="button"
            key={file.path}
            aria-pressed={path === file.path}
            onClick={() => select(file.path)}
            className="flex w-full items-center justify-between gap-2 rounded px-2 py-1.5 text-left hover:bg-accent focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring aria-pressed:bg-accent"
          >
            <span className="min-w-0 break-all font-mono">
              {file.previousPath && file.previousPath + " → "}
              {file.path}
            </span>
            {file.binary ? (
              gt`Binary`
            ) : (
              <span className="shrink-0 tabular-nums">
                <span className="text-diff-addition">+{file.additions}</span>{" "}
                <span className="text-diff-deletion">−{file.deletions}</span>
              </span>
            )}
          </button>
        ))}
        {changes.filesTruncated && gt`File list truncated`}
      </div>
      {path && (
        <div className="min-w-0">
          <pre
            tabIndex={0}
            aria-label={path}
            className="max-h-72 overflow-auto rounded-lg bg-muted/60 p-3 focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
          >
            {!patch.data
              ? gt`Loading diff…`
              : patch.data.diff
                ? Array.from(
                    patch.data.diff.matchAll(/[^\n]*\n|[^\n]+$/g),
                    ({ 0: line, index }) => (
                      <span
                        key={index}
                        className={
                          line.startsWith("+")
                            ? "text-diff-addition"
                            : line.startsWith("-")
                              ? "text-diff-deletion"
                              : undefined
                        }
                      >
                        {line}
                      </span>
                    ),
                  )
                : gt`No diff available`}
          </pre>
          {patch.data?.changes?.diffTruncated && gt`Diff truncated`}
        </div>
      )}
    </div>
  );
}
