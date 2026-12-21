import { OrchestratorMcpDelegateCompletion } from "@t3tools/contracts";
import { splitsSurrogatePair } from "@t3tools/shared/assistantCitations";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

const maxChars = 1_024;
const pointer = "\nFull text in the child thread via t3_thread_read.";
const decode = Schema.decodeUnknownOption(Schema.fromJsonString(OrchestratorMcpDelegateCompletion));

/** Keep the transcript and stored task intact. Bound only the report the parent receives. */
export function delegatedCompletionReport(text: string | null) {
  if (text === null) return { summary: null, notice: null };
  const limit = maxChars - pointer.length;
  const prefix = text.slice(0, maxChars + 1);
  // A provider model substitution can prepend a server notice to the answer.
  const note =
    prefix.match(/^Requested model .*?; the provider reported running .*?\.\n\n/)?.[0] ?? "";
  const line = prefix.slice(note.length).split("\n", 1)[0]!.trim();
  if (line.startsWith("{") && line.length <= maxChars) {
    const parsed = decode(line);
    if (Option.isSome(parsed)) {
      const completion = parsed.value;
      const json = note + JSON.stringify(completion);
      if (json.length <= limit) {
        return { completion, summary: note + completion.summary + pointer, notice: json + pointer };
      }
    }
  }
  const end = splitsSurrogatePair(text, limit - 1) ? limit - 2 : limit - 1;
  const notice = (text.length > limit ? text.slice(0, end) + "…" : text) + pointer;
  return { summary: text.length > limit ? notice : text, notice };
}
