import {
  createEnvironmentRpcCommand,
  createEnvironmentRpcQueryAtomFamily,
} from "@t3tools/client-runtime/state/runtime";
import {
  WS_METHODS,
  type EnvironmentId,
  type OwnerQueueAction,
  type OwnerQueueEntry,
  type ThreadId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import { Atom } from "effect/reactivity";
import { T, Var, useGT } from "gt-react";
import { ListTodoIcon } from "lucide-react";
import { useRef, useState } from "react";
import { connectionAtomRuntime } from "../../connection/runtime";
import { formatEnvironmentQueryError, useEnvironmentQuery } from "../../state/query";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import {
  Dialog,
  DialogDescription,
  DialogHeader,
  DialogPanel,
  DialogPopup,
  DialogTitle,
  DialogTrigger,
} from "../ui/dialog";

export const ownerQueueThreadAtom = Atom.make<string | null>(null).pipe(
  Atom.keepAlive,
  Atom.withLabel("owner-queue:thread"),
);

const queueQuery = createEnvironmentRpcQueryAtomFamily(connectionAtomRuntime, {
  label: "environment-data:owner-queue",
  tag: WS_METHODS.ownerQueueList,
  refreshIntervalMs: 5_000,
});

const queueControl = createEnvironmentRpcCommand(connectionAtomRuntime, {
  label: "environment-command:owner-queue",
  tag: WS_METHODS.ownerQueueControl,
});

function QueueStatus({ status }: { status: OwnerQueueEntry["status"] }) {
  switch (status) {
    case "active":
      return <T>Active</T>;
    case "ready":
      return <T>Queued</T>;
    case "blocked":
      return <T>Blocked</T>;
    case "paused":
      return <T>Paused</T>;
    case "stalled":
      return <T>Stalled</T>;
  }
}

export function OwnerQueueDialog({
  environmentId,
  threadId,
  canOperate,
  open,
  onOpenChange,
}: {
  environmentId: EnvironmentId;
  threadId: ThreadId;
  canOperate: boolean;
  open: boolean;
  onOpenChange: (open: boolean) => void;
}) {
  const gt = useGT();
  const query = useEnvironmentQuery(
    open ? queueQuery({ environmentId, input: { threadId } }) : null,
  );
  const submit = useAtomCommand(queueControl, { reportFailure: false });
  const busy = useRef(false);
  const [pending, setPending] = useState(false);
  const [clearItems, setClearItems] = useState<readonly OwnerQueueEntry[] | null>(null);
  const clearIds = clearItems?.map((item) => item.id) ?? null;
  const [failure, setFailure] = useState<string | null>(null);
  const [affected, setAffected] = useState<number | null>(null);
  const queued = (query.data ?? []).filter((entry) => entry.status === "ready" && entry.canCancel);

  const update = async (action: OwnerQueueAction) => {
    if (busy.current || !canOperate) return;
    busy.current = true;
    setPending(true);
    setFailure(null);
    setAffected(null);
    try {
      const result = await submit({ environmentId, input: { threadId, action } });
      if (result._tag === "Failure") setFailure(formatEnvironmentQueryError(result.cause));
      else setAffected(result.value.affected);
      setClearItems(null);
      query.refresh();
    } catch (error) {
      setFailure(formatEnvironmentQueryError(Cause.fail(error)));
    }
    busy.current = false;
    setPending(false);
  };

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        if (!next) {
          setClearItems(null);
          setFailure(null);
          setAffected(null);
        }
        onOpenChange(next);
      }}
    >
      <div className="flex justify-end px-2 pb-1">
        <DialogTrigger render={<Button size="xs" variant="ghost" type="button" />}>
          <ListTodoIcon aria-hidden className="size-3.5" />
          <T>Work queue</T>
        </DialogTrigger>
      </div>
      <DialogPopup className="max-w-lg">
        <DialogHeader>
          <DialogTitle>
            <T>Work queue</T>
          </DialogTitle>
          <DialogDescription>
            <T>Work for this chat.</T>
          </DialogDescription>
        </DialogHeader>
        <DialogPanel>
          {query.error && (
            <p role="alert" className="text-sm text-destructive">
              {query.error}
            </p>
          )}
          {failure && (
            <p role="alert" className="text-sm text-destructive">
              {failure}
            </p>
          )}
          {affected !== null && (
            <p role="status" className="text-sm">
              <T>
                Updated <Var>{affected}</Var> work items.
              </T>
            </p>
          )}
          {!query.error && query.data === null && (
            <p role="status">
              <T>Loading work queue…</T>
            </p>
          )}
          {query.data?.length === 0 && (
            <p className="text-sm text-muted-foreground">
              <T>No open work items.</T>
            </p>
          )}
          <ul className="divide-y">
            {query.data?.map((entry) => (
              <li key={entry.id} className="flex items-start justify-between gap-3 py-2">
                <div className="min-w-0 break-words">
                  <p className="text-sm font-medium">
                    #{entry.seq} {entry.title}
                  </p>
                  <p className="text-xs text-muted-foreground">
                    <QueueStatus status={entry.status} />
                    {entry.waitsOn && <> · {entry.waitsOn}</>}
                  </p>
                </div>
                {canOperate && (
                  <div className="flex shrink-0 gap-1">
                    {entry.canResume && (
                      <Button
                        size="xs"
                        variant="outline"
                        disabled={pending || clearIds !== null}
                        onClick={() =>
                          void update({
                            type: "resume",
                            id: entry.id,
                            revision: entry.revision,
                            status: entry.status,
                            waitsOn: entry.waitsOn,
                          })
                        }
                      >
                        <T>Resume</T>
                      </Button>
                    )}
                    {entry.canCancel && (
                      <Button
                        size="xs"
                        variant="ghost"
                        disabled={pending || clearIds !== null}
                        onClick={() =>
                          void update({
                            type: "cancel",
                            id: entry.id,
                            revision: entry.revision,
                            status: entry.status,
                            waitsOn: entry.waitsOn,
                          })
                        }
                      >
                        <T>Cancel</T>
                      </Button>
                    )}
                  </div>
                )}
              </li>
            ))}
          </ul>
          {canOperate && clearIds === null && queued.length > 0 && (
            <Button variant="outline" disabled={pending} onClick={() => setClearItems(queued)}>
              <T>Clear queued</T>
            </Button>
          )}
          {clearIds !== null && (
            <div className="space-y-2 rounded-md border p-3">
              <p className="text-sm">
                <T>
                  Cancel <Var>{clearIds.length}</Var> queued items in this chat? From other chats:{" "}
                  <Var>{clearItems?.filter((item) => item.fromOtherChat).length}</Var>
                </T>
              </p>
              <div className="flex gap-2">
                <Button
                  variant="destructive"
                  disabled={pending}
                  onClick={() => void update({ type: "clear", ids: clearIds })}
                >
                  <T>Confirm clear</T>
                </Button>
                <Button variant="ghost" disabled={pending} onClick={() => setClearItems(null)}>
                  {gt`Keep queued items`}
                </Button>
              </div>
            </div>
          )}
        </DialogPanel>
      </DialogPopup>
    </Dialog>
  );
}
