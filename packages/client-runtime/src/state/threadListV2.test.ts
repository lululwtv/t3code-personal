import { EnvironmentId, ProviderInstanceId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { previewThreads } from "../threadRowPreviewThreads.ts";
// Through the entry apps import, which evaluates threadListV2.ts before threadList.ts.
import {
  groupMobileMainRows,
  buildThreadListV2Items,
  buildThreadListV2ListItems,
} from "./threadList.ts";

const NOW = "2026-06-02T00:00:00.000Z";
const [pinned, active, working, settledOpen, settledOther] = previewThreads({
  environmentId: EnvironmentId.make("environment-1"),
  providerInstanceId: ProviderInstanceId.make("codex"),
  now: Date.parse(NOW),
  random: null,
}).map((sample) => ({ ...sample.thread, pinnedAt: null, settledOverride: null }));

describe("buildThreadListV2Items", () => {
  it("keeps selected chats and requests accessible while grouping mobile tasks", () => {
    const main = active!;
    const task = {
      ...main,
      id: working!.id,
      projectMainId: main.id,
      hasPendingApprovals: false,
      hasPendingUserInput: false,
      pendingSubagentRequest: null,
    };
    const asking = { ...task, id: pinned!.id, hasPendingApprovals: true };
    const rows = [main, task, asking].map((thread) => ({
      key: "v2-thread:" + thread.environmentId + ":" + thread.id,
      type: "v2-thread",
      item: { thread, pinned: false },
    }));
    const grouped = groupMobileMainRows(rows, new Set(), null, "");
    expect(grouped).toEqual([rows[0], rows[2], expect.objectContaining({ hiddenCount: 1 })]);
    expect(groupMobileMainRows(rows, new Set([grouped[2]!.key]), null, "")).toEqual([
      ...rows,
      expect.objectContaining({ hiddenCount: 0 }),
    ]);
    expect(groupMobileMainRows(rows, new Set(), task.environmentId + ":" + task.id, "")).toEqual(
      rows,
    );
    expect(groupMobileMainRows(rows, new Set(), null, "task")).toBe(rows);
  });

  it("starts each shelf where its rows begin and keeps the open thread under a collapsed one", () => {
    const threads = [
      { ...settledOther!, settledOverride: "settled" as const },
      working!,
      active!,
      { ...settledOpen!, settledOverride: "settled" as const },
      { ...pinned!, pinnedAt: "2026-06-01T00:00:00.000Z" },
    ];
    const layout = buildThreadListV2Items({
      threads,
      environmentId: null,
      searchQuery: "",
      now: NOW,
      workingShelfEnabled: true,
      isWorking: (thread) => thread.id === working!.id,
      workingShelfExpanded: true,
      settledShelfExpanded: false,
      selectedThreadKey: `${settledOpen!.environmentId}:${settledOpen!.id}`,
    });

    expect(layout.items.map((item) => [item.thread.id, item.variant, item.pinned])).toEqual([
      [pinned!.id, "card", true],
      [active!.id, "card", false],
      [working!.id, "card", false],
      [settledOpen!.id, "slim", false],
    ]);
    expect(layout).toMatchObject({
      workingCount: 1,
      workingShelfHeaderIndex: 2,
      snoozedShelfHeaderIndex: null,
      settledCount: 2,
      settledShelfHeaderIndex: 3,
    });

    const rows = buildThreadListV2ListItems({
      ...layout,
      pendingTasks: [],
      workingShelfExpanded: true,
      settledShelfExpanded: false,
    });
    expect(rows.map((row) => (row.type === "v2-thread" ? row.item.thread.id : row.type))).toEqual([
      pinned!.id,
      active!.id,
      "v2-working-shelf",
      working!.id,
      "v2-settled-shelf",
      settledOpen!.id,
    ]);
  });
});
