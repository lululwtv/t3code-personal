import { useAtomValue } from "@effect/atom-react";
import { projectCommitUrl } from "@t3tools/client-runtime/change-request-links";
import { scopedThreadKey } from "@t3tools/client-runtime/environment";
import { thrownErrorMessage } from "@t3tools/client-runtime/errors";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import {
  AuthOrchestrationReadScope,
  type OrchestratorMemoryEntry,
  type ProjectId,
  type ScopedThreadRef,
} from "@t3tools/contracts";
import { parseUrl } from "@t3tools/shared/url";
import { isOrchestratorThread } from "@t3tools/shared/model";
import { Link } from "@tanstack/react-router";
import { useGT, useLocale, useMessages } from "gt-react";
import { useState } from "react";
import { useOpenLink } from "../../browser/useOpenLink";
import { useNowMinute } from "../../hooks/useNowMinute";
import { useClientSettings } from "../../hooks/useSettings";
import { useProjects } from "../../state/entities";
import { orchestrationEnvironment } from "../../state/orchestration";
import { useEnvironmentQuery } from "../../state/query";
import { serverEnvironment } from "../../state/server";
import { useEnvironmentScope } from "../../state/session";
import { useAtomCommand } from "../../state/use-atom-command";
import { formatFullTimestamp } from "../../timestampFormat";
import { ScheduledRelativeLabel } from "../settings/ScheduledTasksSettings";
import { environmentThreadDetails } from "../../state/threads";
import { Badge } from "../ui/badge";
import { Button, InlineButton } from "../ui/button";
import { Tooltip, TooltipPopup, TooltipTrigger } from "../ui/tooltip";
import { Input } from "../ui/input";
import { ThreadDetailsSection } from "./ThreadDetailsSection";
import { memoryControl, memoryDueInput, type MemoryOperation } from "./orchestratorMemory.logic";
import { openThreadFindOnQuery } from "./threadFindStore";

interface MemoryProps {
  onResumeTopic?: ((text: string) => Promise<void>) | undefined;
  thread: ScopedThreadRef;
  projectId: ProjectId;
}

export function OrchestratorMemoryPanel(props: MemoryProps) {
  const { thread } = props;
  const settings = useAtomValue(serverEnvironment.settingsValueAtom(thread.environmentId));
  const readable = useEnvironmentScope(thread.environmentId, AuthOrchestrationReadScope);
  if (!readable || !settings || !isOrchestratorThread(settings, thread.threadId)) return null;
  return <MemoryList {...props} />;
}

function MemoryList(props: MemoryProps) {
  const { environmentId, threadId } = props.thread;
  const query = useEnvironmentQuery(
    orchestrationEnvironment.orchestratorMemory({
      environmentId,
      input: { threadId, supportsParked: true },
    }),
    useMessages(),
  );
  const canEdit = useAtomValue(
    orchestrationEnvironment.controlMemory.permissionAtom(environmentId),
  );
  const [expanded, setExpanded] = useState(false);
  const [history, setHistory] = useState(false);
  const gt = useGT();
  if (query.error)
    return (
      <p role="alert" className="px-2 text-xs text-destructive">
        {query.error}{" "}
        <Button size="micro" variant="outline" onClick={query.refresh}>{gt`Retry`}</Button>
      </p>
    );
  if (!query.data) return <p role="status" className="px-2 text-xs">{gt`Loading…`}</p>;
  const { open, closed, parked } = query.data;
  const renderRows = (rows: readonly OrchestratorMemoryEntry[], resolved: boolean) => (
    <ul className="space-y-1.5">
      {rows.map((entry) => (
        <MemoryRow {...props} key={entry.id} entry={entry} resolved={resolved} canEdit={canEdit} />
      ))}
    </ul>
  );
  return (
    <>
      {parked.length > 0 && (
        <ThreadDetailsSection headingId="thread-parked" title={gt`Parked`}>
          <ul className="max-h-80 space-y-1.5 overflow-y-auto px-1 text-xs">
            {parked.map((entry) => (
              <ParkedTopic key={entry.id} entry={entry} canEdit={canEdit} {...props} />
            ))}
          </ul>
        </ThreadDetailsSection>
      )}
      <ThreadDetailsSection headingId="thread-memory" title={gt`Memory`} showHeading={false}>
        <details onToggle={(event) => setExpanded(event.currentTarget.open)}>
          <summary className="cursor-pointer px-2.5 py-1 text-2xs font-medium text-muted-foreground">{gt`Memory`}</summary>
          {expanded && (
            <div className="mt-1 max-h-80 space-y-2 overflow-y-auto px-1 text-xs">
              {open.length ? (
                renderRows(open, false)
              ) : (
                <p className="text-muted-foreground">{gt`No open requests.`}</p>
              )}
              {closed.length > 0 && (
                <details onToggle={(event) => setHistory(event.currentTarget.open)}>
                  <summary className="cursor-pointer py-1 text-muted-foreground">
                    {gt`Closed`} ({closed.length})
                  </summary>
                  {history && renderRows(closed, true)}
                </details>
              )}
            </div>
          )}
        </details>
      </ThreadDetailsSection>
    </>
  );
}

function ParkedTopic({
  entry,
  thread,
  onResumeTopic,
  canEdit,
}: MemoryProps & { entry: OrchestratorMemoryEntry; canEdit: boolean }) {
  const gt = useGT();
  const m = useMessages();
  const locale = useLocale();
  const now = useNowMinute();
  const format = useClientSettings((settings) => settings.timestampFormat);
  const control = useAtomCommand(orchestrationEnvironment.controlMemory);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const stamp = entry.parkedAt ?? entry.updatedAt;
  const minutes = Math.max(
    0,
    Math.floor((Date.parse(`${now}:00.000Z`) - Date.parse(stamp)) / 60000),
  );
  const relative = new Intl.RelativeTimeFormat(locale, { numeric: "auto" });
  const age =
    minutes < 60
      ? relative.format(-minutes, "minute")
      : minutes < 1440
        ? relative.format(-Math.floor(minutes / 60), "hour")
        : relative.format(-Math.floor(minutes / 1440), "day");
  const act = async (action: "resume" | "drop") => {
    setBusy(true);
    setError(null);
    if (action === "resume") {
      await onResumeTopic?.(
        `Back to parked topic #${entry.seq}. What is the next step in our discussion based on the full note?`,
      ).catch((cause: unknown) =>
        setError(thrownErrorMessage(cause, m) ?? gt`Could not update memory.`),
      );
    } else {
      const result = await control({
        environmentId: thread.environmentId,
        input: {
          threadId: thread.threadId,
          supportsParked: true,
          id: entry.id,
          expectedUpdatedAt: entry.updatedAt,
          action: { type: "cancel" },
        },
      });
      if (result._tag === "Failure" && !isAtomCommandInterrupted(result))
        setError(
          thrownErrorMessage(squashAtomCommandFailure(result), m) ?? gt`Could not update memory.`,
        );
    }
    setBusy(false);
  };
  return (
    <li className="space-y-1.5 rounded-md border bg-card p-2 wrap-anywhere">
      <details>
        <summary className="cursor-pointer font-medium">
          {entry.subject}
          <time
            dateTime={stamp}
            className="block text-2xs font-normal text-muted-foreground"
          >{gt`Parked ${{ age }}`}</time>
        </summary>
        <p className="mt-1 whitespace-pre-wrap">{entry.note}</p>
        {entry.dueAt && (
          <p className="mt-1 text-muted-foreground">
            {gt`Due`} {formatFullTimestamp(entry.dueAt, format)}
          </p>
        )}
      </details>
      <div className="flex gap-1">
        {onResumeTopic && (
          <Button
            size="micro"
            variant="outline"
            disabled={busy}
            onClick={() => void act("resume")}
          >{gt`Resume`}</Button>
        )}
        {canEdit && (
          <Button
            size="micro"
            variant="ghost"
            disabled={busy}
            onClick={() => void act("drop")}
          >{gt`Drop`}</Button>
        )}
      </div>
      {error && (
        <p role="alert" className="text-destructive">
          {error}
        </p>
      )}
    </li>
  );
}

function MemoryRow({
  thread,
  projectId,
  entry,
  resolved,
  canEdit,
}: MemoryProps & {
  entry: OrchestratorMemoryEntry;
  resolved: boolean;
  canEdit: boolean;
}) {
  const gt = useGT();
  const timestampFormat = useClientSettings((settings) => settings.timestampFormat);
  const labels = {
    parked: gt`Parked`,
    requested: gt`Requested`,
    in_progress: gt`In progress`,
    deferred: gt`Deferred`,
    cancelled: gt`Cancelled`,
    superseded: gt`Superseded`,
    done: gt`Done`,
    dismissed: null,
  };
  const date =
    entry.steeredAt &&
    new Date(entry.steeredAt).toLocaleDateString(undefined, {
      day: "numeric",
      month: "short",
    });
  return (
    <li className="space-y-1 rounded-md border bg-card p-2 wrap-anywhere">
      <div className="flex flex-wrap items-baseline justify-between gap-1">
        <Link
          className="font-medium hover:underline"
          to="/$environmentId/$threadId"
          params={thread}
        >
          #{entry.seq} {entry.subject}
        </Link>
        <Badge
          size="sm"
          variant={
            entry.status === "done"
              ? "success"
              : entry.status === "deferred"
                ? "warning"
                : resolved
                  ? "secondary"
                  : "info"
          }
        >
          {labels[entry.status]}
        </Badge>
      </div>
      {entry.action && entry.action !== entry.subject && <p>{entry.action}</p>}
      <div className="flex flex-wrap gap-x-2 text-muted-foreground">
        {entry.recipient && <span>{entry.recipient}</span>}
        {entry.project && <span>{entry.project}</span>}
        {entry.dueAt &&
          !["done", "cancelled", "superseded", "dismissed"].includes(entry.status) && (
            <Tooltip>
              <TooltipTrigger render={<time dateTime={entry.dueAt} />}>
                {gt`Due`} <ScheduledRelativeLabel value={entry.dueAt} />
              </TooltipTrigger>
              <TooltipPopup side="top">
                {formatFullTimestamp(entry.dueAt, timestampFormat)}
              </TooltipPopup>
            </Tooltip>
          )}
      </div>
      {entry.condition && <p>{entry.condition}</p>}
      {entry.steeredToSeq && date && (
        <p className="text-muted-foreground">{gt`Steered to #${{ seq: entry.steeredToSeq }} on ${{ date }}`}</p>
      )}
      {entry.statusReason &&
        !(
          entry.steeredToSeq &&
          date &&
          entry.statusReason.startsWith(`steered to #${entry.steeredToSeq} on `)
        ) && <p className="text-muted-foreground">{entry.statusReason}</p>}
      {resolved && entry.evidence && (
        <Evidence thread={thread} projectId={projectId} entry={entry} />
      )}
      {canEdit && <MemoryControls entry={entry} thread={thread} resolved={resolved} />}
    </li>
  );
}

function Evidence({ thread, projectId, entry }: MemoryProps & { entry: OrchestratorMemoryEntry }) {
  const projects = useProjects();
  const openLink = useOpenLink(thread);
  const taskId = entry.links.taskId ?? entry.evidence?.ref;
  const task = useAtomValue(environmentThreadDetails.quietThreadAtom(thread), (detail) =>
    detail?.projection.subagents.find((agent) => agent.id === taskId),
  );
  const child =
    task?.remoteChild ??
    (task?.childThreadId
      ? { environmentId: thread.environmentId, threadId: task.childThreadId }
      : null);
  const gt = useGT();
  if (!entry.evidence) return null;
  const { ref, kind, note } = entry.evidence;
  const project = projects.find(
    (item) =>
      item.environmentId === thread.environmentId &&
      (entry.project
        ? item.id === entry.project || item.title === entry.project
        : item.id === projectId),
  );
  const parsed = parseUrl(ref);
  const url =
    parsed && (parsed.protocol === "https:" || parsed.protocol === "http:")
      ? parsed.href
      : kind === "sha" && /^[a-f\d]{7,64}$/i.test(ref)
        ? projectCommitUrl(project?.repositoryIdentity, ref)
        : null;
  return (
    <p className="text-muted-foreground [--inline-button-text-align:start] [--inline-button-white-space:normal] [&_[data-slot=inline-button]]:max-w-full">
      {url ? (
        <a
          href={url}
          target="_blank"
          rel="noopener noreferrer"
          className="underline"
          onClick={(event) => {
            if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
            event.preventDefault();
            void openLink(url, { event });
          }}
        >
          {ref}
        </a>
      ) : child ? (
        <Link className="underline" to="/$environmentId/$threadId" params={child}>
          {ref}
        </Link>
      ) : (
        <InlineButton
          tone="muted"
          title={gt`Find in chat`}
          onClick={() => openThreadFindOnQuery(scopedThreadKey(thread), { query: ref })}
        >
          {ref}
        </InlineButton>
      )}
      {note && <> · {note}</>}
    </p>
  );
}

function MemoryControls({
  entry,
  thread,
  resolved,
}: {
  entry: OrchestratorMemoryEntry;
  thread: ScopedThreadRef;
  resolved: boolean;
}) {
  const gt = useGT();
  const m = useMessages();
  const control = useAtomCommand(orchestrationEnvironment.controlMemory);
  const [draft, setDraft] = useState<{
    operation: MemoryOperation;
    original: OrchestratorMemoryEntry;
  } | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const labels = { edit: gt`Edit`, cancel: gt`Cancel`, defer: gt`Defer`, reopen: gt`Reopen` };
  const send = async (operation: MemoryOperation, form: FormData) => {
    if (busy) return;
    const input = memoryControl(draft?.original ?? entry, operation, form);
    if (!input) {
      setError(gt`Check the required fields and date.`);
      return;
    }
    setBusy(true);
    setError(null);
    const result = await control({
      environmentId: thread.environmentId,
      input: { ...input, supportsParked: true },
    });
    setBusy(false);
    if (result._tag === "Success") setDraft(null);
    else if (!isAtomCommandInterrupted(result)) {
      setError(
        thrownErrorMessage(squashAtomCommandFailure(result), m) ?? gt`Could not update memory.`,
      );
    }
  };
  const field = (name: string, label: string, value: string | null, maxLength?: number) => (
    <label className="block min-w-0 space-y-0.5">
      <span className="text-muted-foreground">{label}</span>
      <Input
        nativeInput
        size="compact"
        name={name}
        defaultValue={value ?? ""}
        type={name === "dueAt" ? "datetime-local" : "text"}
        maxLength={maxLength}
        required={name === "subject" || name === "reason"}
      />
    </label>
  );
  const actions: MemoryOperation[] = resolved ? ["reopen"] : ["edit", "defer", "cancel"];
  return (
    <>
      {draft ? (
        <form
          className="space-y-1.5"
          onSubmit={(event) => {
            event.preventDefault();
            void send(
              draft.operation,
              new FormData(event.currentTarget, event.nativeEvent.submitter),
            );
          }}
        >
          <fieldset disabled={busy} className="min-w-0 space-y-1">
            {draft.operation === "edit" ? (
              <>
                {field("subject", gt`Subject`, draft.original.subject, 160)}
                {field("action", gt`Action`, draft.original.action, 160)}
                {field("recipient", gt`Recipient`, draft.original.recipient, 160)}
                {field("project", gt`Project`, draft.original.project)}
                {field("dueAt", gt`Due`, memoryDueInput(draft.original.dueAt))}
                {field("condition", gt`Condition`, draft.original.condition, 240)}
              </>
            ) : draft.operation === "defer" ? (
              field("reason", gt`Reason for deferral`, null, 240)
            ) : (
              <p>{gt`Cancel this request?`}</p>
            )}
          </fieldset>
          <div className="flex flex-wrap gap-1">
            <Button
              size="micro"
              disabled={busy}
              type="submit"
              name="confirm"
              value={draft.operation}
              variant={draft.operation === "cancel" ? "destructive" : "default"}
            >
              {draft.operation === "cancel"
                ? gt`Cancel request`
                : draft.operation === "edit"
                  ? gt`Save`
                  : labels.defer}
            </Button>
            <Button
              size="micro"
              variant="ghost"
              disabled={busy}
              onClick={() => {
                setDraft(null);
                setError(null);
              }}
            >
              {draft.operation === "cancel" ? gt`Keep` : gt`Discard`}
            </Button>
          </div>
        </form>
      ) : (
        <div className="flex flex-wrap gap-1">
          {actions.map((operation) => (
            <Button
              key={operation}
              size="micro"
              variant={operation === "cancel" ? "ghost-destructive" : "ghost-muted"}
              disabled={busy}
              onClick={() => {
                setError(null);
                if (operation === "reopen") void send(operation, new FormData());
                else setDraft({ operation, original: entry });
              }}
            >
              {labels[operation]}
            </Button>
          ))}
        </div>
      )}
      {error && (
        <p role="alert" className="text-destructive">
          {error}
        </p>
      )}
    </>
  );
}
