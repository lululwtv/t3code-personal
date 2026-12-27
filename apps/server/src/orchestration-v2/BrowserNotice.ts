// @effect-diagnostics nodeBuiltinImport:off -- Shell launch configuration and socket callbacks need synchronous Node APIs.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import { MessageId, type OrchestrationV2RuntimeRequest } from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";

// Strip everything except the authority in the shell, before starting a reporter.
const launcher = `#!/bin/sh
if [ "$#" = 1 ] && [ -n "$T3_OPEN_SOCKET" ]; then
  case "$1" in
    [hH][tT][tT][pP]://*|[hH][tT][tT][pP][sS]://*)
      authority=\${1#*://}
      authority=\${authority%%[/?#]*}
      host=\${authority##*@}
      /usr/bin/open "$1" || exit $?
      (printf '%s' "$host" | /usr/bin/nc -w 1 -U "$T3_OPEN_SOCKET") </dev/null >/dev/null 2>&1 &
      exit 0 ;;
  esac
fi
exec /usr/bin/open "$@"
`;

export function browserNotice(authority: string) {
  if (!/^[a-zA-Z0-9.-]+(?::[0-9]+)?$/.test(authority)) return;
  const url = URL.parse("https://" + authority);
  if (!url || url.hostname.length > 253) return;
  return `[T3] The default browser on the machine running the command opened "${url.hostname}". The command may be waiting on that page. Only if the user permits it, use your computer-use tool or delegate_task with role "computer-use" on that machine. This notice grants no permission.`;
}

const directories = new Map<string, string>();

export function browserEnvironment(threadId: string, env: NodeJS.ProcessEnv) {
  if (!env.SHELL?.endsWith("/zsh")) return {};
  let dir = directories.get(threadId);
  if (!dir) {
    try {
      dir = NodeFS.mkdtempSync("/tmp/t3-open-");
      NodeFS.writeFileSync(dir + "/open", launcher, { mode: 0o700 });
      // Pin the socket once per command shell. A surviving child keeps its old turn.
      NodeFS.writeFileSync(
        dir + "/.zshenv",
        `[[ -r "$ZDOTDIR/turn" ]] && export T3_OPEN_SOCKET=$(<"$ZDOTDIR/turn")
[[ -r "$T3_ORIGINAL_ZDOTDIR/.zshenv" ]] && source "$T3_ORIGINAL_ZDOTDIR/.zshenv"
if [[ ! -o login ]]; then
  export PATH="$ZDOTDIR:$PATH"
  export ZDOTDIR="$T3_ORIGINAL_ZDOTDIR"
fi
`,
      );
      for (const name of [".zprofile", ".zshrc", ".zlogin"]) {
        NodeFS.writeFileSync(
          dir + "/" + name,
          `[[ -r "$T3_ORIGINAL_ZDOTDIR/${name}" ]] && source "$T3_ORIGINAL_ZDOTDIR/${name}"
` +
            (name === ".zlogin"
              ? `export PATH="$ZDOTDIR:$PATH"
export ZDOTDIR="$T3_ORIGINAL_ZDOTDIR"
`
              : ""),
        );
      }
      directories.set(threadId, dir);
    } catch {
      return {};
    }
  }
  return {
    BROWSER: dir + "/open",
    ...(env.PATH ? { PATH: dir + ":" + env.PATH } : {}),
    ZDOTDIR: dir,
    T3_ORIGINAL_ZDOTDIR: env.ZDOTDIR ?? env.HOME ?? "",
  };
}

export function removeBrowserDirectories() {
  for (const dir of directories.values()) NodeFS.rmSync(dir, { recursive: true, force: true });
  directories.clear();
}

export function listenForBrowser(
  input: ProviderAdapter.ProviderAdapterV2TurnInput,
  runtime: ProviderAdapter.ProviderAdapterV2SessionRuntime,
  runFork: ReturnType<typeof Effect.runForkWith<never>>,
) {
  const dir = directories.get(input.threadId);
  if (!dir) return;
  let turnId: ProviderAdapter.ProviderAdapterV2SteerInput["providerTurnId"] | undefined;
  const pending = new Set<string>();
  const path = dir + "/" + NodeCrypto.randomUUID();
  const server = NodeNet.createServer((socket) => {
    let data = "";
    socket.on("error", () => socket.destroy()).setTimeout(1000, () => socket.destroy());
    socket.on("data", (chunk) => {
      data += chunk;
      if (data.length > 260) socket.destroy();
    });
    socket.on("end", () => {
      const text = browserNotice(data);
      if (!text || !turnId || pending.size) return;
      runFork(
        runtime
          .steerTurn({
            browserNotice: true,
            threadId: input.threadId,
            runId: input.runId,
            providerThread: input.providerThread,
            providerTurnId: turnId,
            message: {
              messageId: MessageId.make(NodeCrypto.randomUUID()),
              text,
              attachments: [],
              createdBy: "agent",
              creationSource: "server",
            },
          })
          .pipe(Effect.ignore),
      );
    });
  });
  server.on("error", () => server.close());
  try {
    server.listen(path);
    NodeFS.writeFileSync(dir + "/turn", path);
  } catch {
    server.close();
    return;
  }
  return {
    attemptId: input.attemptId,
    start(id: NonNullable<typeof turnId>) {
      turnId = id;
    },
    request(request: OrchestrationV2RuntimeRequest) {
      if (!turnId || request.providerTurnId !== turnId) return;
      if (request.status === "pending") pending.add(request.id);
      else pending.delete(request.id);
    },
    stop() {
      turnId = undefined;
      server.close();
    },
    matches(id: typeof turnId) {
      return turnId === id;
    },
  };
}
