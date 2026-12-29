import type { OrchestrationV2TurnItem } from "@t3tools/contracts";

export const REDACTED = "[REDACTED]";

export function isSecretToolCall(toolName: string | null, input: unknown): boolean {
  const tool = toolName?.trim() ?? "";
  if (/(?:^|[._:/ -])request_secret(?:$|[ (])/i.test(tool)) return true;
  // A proxy can stream arguments before the target name, including incomplete JSON.
  if (!/(?:^|[._:/ -])tool_call$/i.test(tool)) return false;
  if (typeof input !== "object" || input === null) return true;
  const target = Reflect.get(input, "name");
  return (
    typeof target !== "string" ||
    "request_secret".startsWith(target.trim()) ||
    "value" in input ||
    target === "tool_call"
  );
}

export function redactSecretToolItem(item: OrchestrationV2TurnItem): OrchestrationV2TurnItem {
  if (item.type !== "dynamic_tool") return item;
  const { input, toolName } = item;
  // ACP snapshots can arrive before the server and tool identity.
  const unnamed =
    typeof input === "object" &&
    input !== null &&
    (("value" in input && (toolName === null || ("label" in input && "reason" in input))) ||
      ("arguments" in input && Reflect.get(input, "name") === "request_secret"));
  if (!unnamed && !isSecretToolCall(toolName, input)) return item;
  // Provider titles and diagnostics can repeat the arguments, even on failed calls.
  return {
    ...item,
    title: "request_secret",
    toolName: toolName && /[ (]/.test(toolName) ? "request_secret" : toolName,
    input: { value: REDACTED },
    ...(item.output === undefined ? {} : { output: REDACTED }),
  };
}
