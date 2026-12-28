import type { OrchestratorMemoryEntry as Entry } from "@t3tools/contracts";

const clip = (value: string, limit: number) => {
  const text = value.toWellFormed().replace(/\s+/gu, " ").trim();
  if (text.length <= limit) return text;
  return text.slice(0, limit - 1).replace(/[\uD800-\uDBFF]$/, "") + "…";
};

const newest = (a: Entry, b: Entry) => b.seq - a.seq;
const deadline = (entry: Entry) => (entry.dueAt ? Date.parse(entry.dueAt) : Infinity);

export const memoryDigest = (entries: readonly Entry[], now: number, timeZone?: string) => {
  const parked: Entry[] = [];
  const open: Entry[] = [];
  const resolved: Entry[] = [];
  const notes: Entry[] = [];
  for (const entry of entries) {
    if (entry.status === "parked") {
      parked.push(entry);
      continue;
    }
    if (entry.status === "dismissed") continue;
    if (entry.status === "done" || entry.status === "cancelled" || entry.status === "superseded") {
      const age = entry.resolvedAt ? now - Date.parse(entry.resolvedAt) : Infinity;
      if (age >= 0 && age <= 72 * 60 * 60 * 1000) resolved.push(entry);
    } else if (entry.kind === "fact" || entry.kind === "decision") {
      notes.push(entry);
    } else {
      open.push(entry);
    }
  }
  if (!parked.length && !open.length && !resolved.length && !notes.length) return "";
  open.sort((a, b) => deadline(a) - deadline(b) || newest(a, b));
  resolved.sort((a, b) => Date.parse(b.resolvedAt!) - Date.parse(a.resolvedAt!) || newest(a, b));
  notes.sort(newest);

  const day = new Intl.DateTimeFormat("en-GB", { timeZone, day: "numeric", month: "short" });
  const due = new Intl.DateTimeFormat("en-GB", {
    timeZone,
    weekday: "short",
    day: "numeric",
    month: "short",
    hour: "2-digit",
    minute: "2-digit",
    timeZoneName: "longOffset",
  });
  const line = (entry: Entry) => {
    const project =
      entry.project && !entry.subject.toLowerCase().includes(entry.project.toLowerCase())
        ? clip(entry.project, 18) + " · "
        : "";
    const action = entry.action && entry.action !== entry.subject ? " · " + entry.action : "";
    const subject = project + entry.subject + action;
    const label = `#${entry.seq} ${entry.status}`;
    if (entry.resolvedAt) {
      const date = day.format(Date.parse(entry.resolvedAt));
      const ref = entry.evidence
        ? clip(entry.evidence.ref, 32)
        : entry.links.supersededBySeq && `#${entry.links.supersededBySeq}`;
      return `${label} ${date}: ${clip(subject, 78)}${ref ? " · " + ref : ""}`;
    }
    const kind = entry.kind === "fact" || entry.kind === "decision" ? ` ${entry.kind}` : "";
    const steer = `steered to #${entry.steeredToSeq} on `;
    const statusReason =
      entry.steeredAt &&
      entry.steeredToSeq &&
      entry.statusReason === steer + entry.steeredAt.slice(0, 10)
        ? steer + day.format(Date.parse(entry.steeredAt))
        : entry.statusReason;
    const reason = statusReason ? ` (${clip(statusReason, entry.dueAt ? 26 : 56)})` : "";
    const prefix = `${label}${kind}${reason}: `;
    const target = entry.recipient ? ` → ${clip(entry.recipient, 22)}` : "";
    const date = entry.dueAt
      ? " · due " +
        due
          .format(Date.parse(entry.dueAt))
          .replace(",", "")
          .replace(/GMT$/, "+00:00")
          .replace("GMT", "")
      : "";
    const details = prefix.length + target.length + date.length;
    const condition = entry.condition
      ? " · " + clip(entry.condition, Math.max(8, 120 - details))
      : "";
    return (
      prefix +
      clip(subject, Math.max(10, 150 - details - condition.length)) +
      target +
      date +
      condition
    );
  };

  const topics = parked.length
    ? [
        clip(
          "Parked: " +
            parked
              .sort(newest)
              .slice(0, 6)
              .map((e) => `#${e.seq} ${clip(e.subject, 42)}`)
              .join(" · ") +
            (parked.length > 6 ? "…" : ""),
          140,
        ),
      ]
    : [];
  const lines = open.slice(0, 12).map((entry) => clip(line(entry), 150));
  const more = () => `+${open.length - lines.length} more open (t3_memory_list)`;
  while (
    Buffer.byteLength(
      [...topics, ...lines, ...(open.length > lines.length ? [more()] : [])].join("\n"),
    ) > 2000
  ) {
    lines.pop();
  }
  if (open.length > lines.length) lines.push(more());
  lines.push(...topics);
  for (const entry of [...resolved.slice(0, 4), ...notes.slice(0, 3)]) {
    const next = clip(line(entry), 150);
    if (Buffer.byteLength([...lines, next].join("\n")) > 2000) break;
    lines.push(next);
  }
  return lines.join("\n");
};
