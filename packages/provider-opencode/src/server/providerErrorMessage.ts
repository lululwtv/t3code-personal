/** OpenCode stores `<none>` when it cannot read the provider body. */
export function readableProviderErrorMessage(
  message?: string,
  status?: number,
  body?: string,
): string | undefined {
  const text = message?.trim() ?? "";
  if (text && text.toLowerCase() !== "<none>") return text;
  const title = body
    ?.match(/<title[^>]*>([^<]*)<\/title>/i)?.[1]
    ?.replace(/\s+/g, " ")
    .trim();
  if (title) return typeof status === "number" ? `${title} (HTTP ${status}).` : title;
  if (typeof status === "number") return `The model provider failed the request (HTTP ${status}).`;
  return text
    ? "The model provider failed the request and did not include an error message."
    : undefined;
}

export function missingOpenCodeSessionMessage(
  version: 1 | 2,
  sessionId: string,
  database: string,
): string {
  const prefix = version === 1 ? "opencode" : "opencode session";
  const standalone = version === 1 ? "" : " --standalone";
  // Session IDs are provider data. Show only vendor-shaped IDs inside example commands.
  const id = /^ses_[a-zA-Z0-9]+$/u.test(sessionId) ? sessionId : "<session-id>";
  return `This session is missing from T3 storage. Your chat is still visible here. If it predates the storage change, open the original OpenCode workspace and export this session with ${prefix} export${standalone} ${id} > session.json. In a separate shell in the same workspace, set OPENCODE_DB to ${database}, run ${prefix} import${standalone} session.json, then retry this chat.`;
}
