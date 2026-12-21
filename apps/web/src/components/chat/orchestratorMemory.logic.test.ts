import { ThreadId } from "@t3tools/contracts";
import { expect, it } from "vite-plus/test";
import { memoryControl, memoryDueInput } from "./orchestratorMemory.logic";

const entry = {
  ownerThreadId: ThreadId.make("main"),
  id: "1",
  updatedAt: "2026-12-21T00:00:00Z",
  dueAt: "2026-12-22T13:00:35+08:00",
};

it("edits the captured revision and distinguishes unchanged, moved and cleared deadlines", () => {
  const form = new FormData();
  form.set("subject", "   ");
  expect(memoryControl(entry, "edit", form)).toBeNull();
  form.set("subject", " Send deck ");
  form.set("recipient", " Aki ");
  form.set("condition", "Unless they reply");
  form.set("action", "Email");
  form.set("dueAt", memoryDueInput(entry.dueAt));
  expect(memoryControl(entry, "edit", form)).toEqual({
    threadId: entry.ownerThreadId,
    id: entry.id,
    expectedUpdatedAt: entry.updatedAt,
    action: {
      type: "edit",
      fields: {
        subject: "Send deck",
        action: "Email",
        recipient: "Aki",
        project: null,
        condition: "Unless they reply",
      },
    },
  });
  form.set("dueAt", "2026-12-23T15:00");
  expect(memoryControl(entry, "edit", form)?.action).toMatchObject({
    fields: { dueAt: new Date("2026-12-23T15:00").toISOString() },
  });
  form.set("dueAt", "invalid");
  expect(memoryControl(entry, "edit", form)).toBeNull();
  form.set("dueAt", "");
  form.set("recipient", " ");
  expect(memoryControl(entry, "edit", form)?.action).toMatchObject({
    fields: { dueAt: null, recipient: null },
  });
});

it("requires deliberate cancellation and a nonblank deferral, and sends a clean reopen", () => {
  const form = new FormData();
  form.set("reason", "  ");
  expect(memoryControl(entry, "defer", form)).toBeNull();
  form.set("reason", " Waiting for reply ");
  expect(memoryControl(entry, "defer", form)?.action).toEqual({
    type: "defer",
    reason: "Waiting for reply",
  });
  expect(memoryControl(entry, "cancel", form)).toBeNull();
  form.set("confirm", "cancel");
  expect(memoryControl(entry, "cancel", form)).toEqual({
    threadId: entry.ownerThreadId,
    id: entry.id,
    expectedUpdatedAt: entry.updatedAt,
    action: { type: "cancel" },
  });
  expect(memoryControl(entry, "reopen", form)?.action).toEqual({ type: "reopen" });
});
