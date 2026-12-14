import type { CommandId, OrchestrationV2ConversationMessage } from "@t3tools/contracts";
import * as Context from "effect/Context";

export type ReplyPreference = NonNullable<
  OrchestrationV2ConversationMessage["learnedReplyPreference"]
>["value"];

// The WebSocket intake marks an authenticated settings writer's exact submission.
export class ReplyPreferenceSubmission extends Context.Reference<CommandId | null>(
  "t3/orchestration-v2/ReplyPreferenceSubmission",
  { defaultValue: () => null },
) {}

export class ReplyPreferenceReroute extends Context.Reference<CommandId | null>(
  "t3/orchestration-v2/ReplyPreferenceReroute",
  { defaultValue: () => null },
) {}

export function extractReplyPreference(message: {
  readonly text: string;
  readonly attachments: ReadonlyArray<unknown>;
  readonly context?: unknown;
}): ReplyPreference | null {
  if (message.attachments.length > 0 || message.context !== undefined) return null;
  switch (message.text.trim().toLowerCase().replace(/[.!]$/, "")) {
    case "keep replies concise from now on":
    case "prefer concise replies":
      return "concise";
    case "give detailed replies from now on":
    case "prefer detailed replies":
      return "detailed";
    case "reset my reply length preference":
      return "default";
    default:
      return null;
  }
}

export function replyPreferenceContext(preference: ReplyPreference | undefined): string {
  switch (preference) {
    case "concise":
      return "The user prefers concise replies in this project. Follow the current request if it specifies otherwise.";
    case "detailed":
      return "The user prefers detailed replies in this project. Follow the current request if it specifies otherwise.";
    default:
      return "";
  }
}
