// @effect-diagnostics nodeBuiltinImport:off -- resolve guide paths relative to this module before provider startup.
import * as NodePath from "node:path";
import type { OrchestrationV2ThreadProjection, ServerSettings } from "@t3tools/contracts";

// Provider CLIs cannot traverse Electron archives. Desktop copies the guides beside the archive.
const parts = import.meta.dirname.split(NodePath.sep);
const archive = parts.findIndex((part) => part === "app.asar" || part === "server.asar");
const root =
  archive >= 0
    ? parts.slice(0, archive).join(NodePath.sep)
    : import.meta.dirname.endsWith(NodePath.join("src", "provider"))
      ? NodePath.resolve(import.meta.dirname, "../..")
      : import.meta.dirname;
const guide = (name: string) => NodePath.join(root, "working-modes", name, "SKILL.md");
const priority = "The user's own instructions, project rules, approvals and holds win.";

export function workingModeInstructions(
  settings: Pick<ServerSettings, "adhdMode" | "potetoMode">,
  messages: OrchestrationV2ThreadProjection["messages"],
): string {
  let { adhdMode, potetoMode } = settings;
  for (const message of messages) {
    if (message.role !== "user" || message.linkedSender || message.context?.guest) continue;
    const command = message.text
      .trim()
      .toLowerCase()
      .replace(/[.!]+$/, "");
    if (command === "stop adhd mode" || command === "normal mode") adhdMode = false;
    if (command === "stop poteto mode") potetoMode = false;
    if (!adhdMode && !potetoMode) break;
  }
  return [
    adhdMode &&
      `[T3 ADHD mode] ${priority} For replies to the user, lead with the next action or result. Number steps, one action each. State progress and what works. Explain errors with cause and fix. Keep lists to five items, one topic at a time. Give concrete estimates only with evidence. End with one small action if needed. Skip preambles, recaps and filler. Explain fully when asked. Preserve risks and required formats. Confirm destructive actions. Exclude writing for others and code. "stop adhd mode" or "normal mode" disables this for this chat. Details if needed: ${guide("i-have-adhd")}`,
    potetoMode &&
      `[T3 poteto mode] ${priority} Identify the goal and smallest sufficient change. Resolve questions by running an experiment when possible. Fix root causes. Prefer deleting to adding. Verify the real flow before claiming success. Give honest judgment and push back when appropriate. Write short, plain sentences without filler, hype or long dashes. "stop poteto mode" disables this for this chat. Before substantial engineering work read ${guide("poteto-mode")}`,
  ]
    .filter(Boolean)
    .join("\n\n");
}
