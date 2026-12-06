import { CodexSettings } from "@t3tools/contracts";
// @effect-diagnostics nodeBuiltinImport:off
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as FileSystem from "effect/FileSystem";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { symlinksSupported } from "@t3tools/shared/testing/symlinks";
import {
  codexRuntimeEnvironment,
  resolveCodexAuthHome,
  ensureCodexRuntimeSession,
  prepareCodexRuntimeHome,
  resolveCodexRuntimeHome,
} from "./CodexHomeLayout.ts";

const decodeSettings = Schema.decodeSync(CodexSettings);
const fixture = Effect.fn("codexRuntimeHomeFixture")(function* (shadow = "") {
  const fs = yield* FileSystem.FileSystem;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "codex-runtime-" });
  const origin = NodePath.join(root, "native");
  const state = NodePath.join(root, "state");
  yield* fs.makeDirectory(origin);
  const settings = decodeSettings({
    homePath: origin,
    shadowHomePath: shadow && NodePath.join(root, shadow),
  });
  const layout = yield* resolveCodexRuntimeHome(state, "personal", settings, {});
  return { fs, root, origin, layout, home: layout.effectiveHomePath };
});

it.layer(NodeServices.layer)("Codex runtime home", (it) => {
  it.effect.skipIf(!symlinksSupported)(
    "retains account, instructions and config across launches while keeping writable roots private",
    () =>
      Effect.gen(function* () {
        const { fs, root, origin, home, layout } = yield* fixture("overlay");
        yield* fs.makeDirectory(layout.accountHome);
        yield* fs.writeFileString(NodePath.join(layout.accountHome, "auth.json"), "overlay-login");
        yield* fs.writeFileString(NodePath.join(origin, "AGENTS.md"), "instruction");
        yield* fs.writeFileString(
          NodePath.join(origin, "config.toml"),
          "# sentinel\n[profiles.work]\n",
        );
        yield* fs.makeDirectory(NodePath.join(origin, "future_state"));
        yield* fs.symlink(
          NodePath.join(origin, "future_state"),
          NodePath.join(layout.accountHome, "sessions"),
        );
        yield* Effect.all([prepareCodexRuntimeHome(layout), prepareCodexRuntimeHome(layout)], {
          concurrency: "unbounded",
        });
        expect(layout.continuationKey).toBe(`codex:home:${origin}`);
        expect(home.startsWith(NodePath.join(root, "state") + NodePath.sep)).toBe(true);
        expect(yield* fs.readFileString(NodePath.join(home, "auth.json"))).toBe("overlay-login");
        expect(yield* fs.readFileString(NodePath.join(home, "AGENTS.md"))).toBe("instruction");
        expect(yield* fs.readFileString(NodePath.join(home, "config.toml"))).toContain(
          "# sentinel",
        );
        expect(yield* fs.readDirectory(home)).not.toContain("future_state");
        expect(
          codexRuntimeEnvironment(layout, { CODEX_SQLITE_HOME: origin }).CODEX_SQLITE_HOME,
        ).toBe(home);
        yield* fs.writeFileString(NodePath.join(home, "config.toml"), "# local");
        expect(yield* fs.readFileString(NodePath.join(origin, "config.toml"))).toContain(
          "# sentinel",
        );
        yield* fs.writeFileString(NodePath.join(origin, "config.toml"), "# updated");
        yield* prepareCodexRuntimeHome(layout);
        expect(yield* fs.readFileString(NodePath.join(home, "config.toml"))).toContain("# updated");
        expect(yield* fs.readLink(NodePath.join(layout.accountHome, "sessions"))).toBe(
          NodePath.join(origin, "future_state"),
        );
      }),
  );

  it.effect.skipIf(!symlinksSupported)(
    "routes OS-keyring sign-in to the runtime identity and retains native file credentials for auto fallback",
    () =>
      Effect.gen(function* () {
        const { fs, layout, home, origin } = yield* fixture();
        const config = NodePath.join(origin, "config.toml");
        yield* fs.writeFileString(config, 'cli_auth_credentials_store = "keyring"');
        yield* prepareCodexRuntimeHome(layout);
        expect(yield* resolveCodexAuthHome(layout)).toBe(home);
        expect(yield* fs.readDirectory(home)).not.toContain("auth.json");
        yield* fs.writeFileString(config, 'cli_auth_credentials_store = "auto"');
        expect(yield* resolveCodexAuthHome(layout)).toBe(home);
        yield* fs.writeFileString(NodePath.join(origin, "auth.json"), "fixture");
        yield* prepareCodexRuntimeHome(layout);
        expect(yield* resolveCodexAuthHome(layout)).toBe(origin);
        expect(yield* fs.readLink(NodePath.join(home, "auth.json"))).toBe(
          NodePath.join(origin, "auth.json"),
        );
      }),
  );

  it.effect.skipIf(!symlinksSupported)(
    "imports a named rollout once, with its archived history base",
    () =>
      Effect.gen(function* () {
        const { fs, origin, layout, home } = yield* fixture();
        const dir = NodePath.join("sessions", "2026", "12", "01");
        const id = "019c0000-0000-7000-8000-000000000001";
        const revision = "019c0000-0000-7000-8000-000000000002";
        const other = "019c0000-0000-7000-8000-000000000003";
        const name = (key: string) => `rollout-2026-12-01T12-00-00-${key}.jsonl`;
        const header = (base: boolean) =>
          JSON.stringify({
            type: "session_meta",
            payload: { id, ...(base && { history_base: { thread_id: id, end_byte_offset: 80 } }) },
          }) + "\n";
        yield* fs.makeDirectory(NodePath.join(origin, dir), { recursive: true });
        yield* fs.makeDirectory(NodePath.join(origin, "archived_sessions"));
        yield* fs.writeFileString(
          NodePath.join(origin, dir, name(id + "_" + revision)),
          header(true),
        );
        yield* fs.writeFileString(NodePath.join(origin, dir, name(other)), "unrelated");
        yield* fs.writeFileString(
          NodePath.join(origin, "archived_sessions", name(id)),
          header(false),
        );
        yield* prepareCodexRuntimeHome(layout);
        // A previous process stopped after publishing the base and before publishing the new head.
        yield* fs.makeDirectory(NodePath.join(home, "archived_sessions"));
        yield* fs.copyFile(
          NodePath.join(origin, "archived_sessions", name(id)),
          NodePath.join(home, "archived_sessions", name(id)),
        );
        yield* fs.makeDirectory(NodePath.join(home, ".t3-imports"));
        yield* fs.writeFileString(NodePath.join(home, ".t3-imports", id), "");
        yield* Effect.all(
          [ensureCodexRuntimeSession(layout, id), ensureCodexRuntimeSession(layout, id)],
          { concurrency: "unbounded" },
        );
        expect(yield* fs.readDirectory(NodePath.join(home, dir))).toEqual([
          name(id + "_" + revision),
        ]);
        expect(yield* fs.readFileString(NodePath.join(home, "archived_sessions", name(id)))).toBe(
          header(false),
        );
        const local = NodePath.join(home, dir, name(id + "_" + revision));
        yield* fs.writeFileString(local, "local turn\n", { flag: "a" });
        yield* ensureCodexRuntimeSession(layout, id);
        expect(yield* fs.readFileString(local)).toContain("local turn");
        expect(
          yield* fs.readFileString(NodePath.join(origin, dir, name(id + "_" + revision))),
        ).toBe(header(true));
      }),
  );

  for (const compressed of [false, true])
    it.effect.skipIf(!symlinksSupported)(
      `keeps fork prefixes separate from later full parent resumes (compressed ${compressed})`,
      () =>
        Effect.gen(function* () {
          const { fs, origin, layout, home } = yield* fixture();
          const parent = "019c0000-0000-7000-8000-000000000011";
          const child = "019c0000-0000-7000-8000-000000000012";
          const dir = NodePath.join("sessions", "2026", "12", "01");
          const filename = (id: string) => `rollout-2026-12-01T12-00-00-${id}.jsonl`;
          const folder = NodePath.join(origin, dir);
          yield* fs.makeDirectory(folder, { recursive: true });
          const header = (id: string, base?: { thread_id: string; end_byte_offset: number }) =>
            JSON.stringify({
              type: "session_meta",
              payload: { cwd: "/工作", id, ...(base && { history_base: base }) },
            }) + "\n";
          const prefix =
            header(parent) + '{"type":"event_msg","payload":{"message":"inherited"}}\n';
          const full =
            prefix +
            JSON.stringify({
              type: "event_msg",
              payload: { message: "parent only".repeat(20000) },
            }) +
            "\n";
          const rawParent = compressed ? NodeZlib.zstdCompressSync(full) : Buffer.from(full);
          const parentFile = NodePath.join(folder, filename(parent) + (compressed ? ".zst" : ""));
          yield* fs.writeFile(parentFile, rawParent);
          const original = header(child, {
            thread_id: parent,
            end_byte_offset: Buffer.byteLength(prefix),
          });
          yield* fs.writeFileString(NodePath.join(folder, filename(child)), original);
          yield* prepareCodexRuntimeHome(layout);
          const localChild = NodePath.join(home, dir, filename(child));
          const localParent = NodePath.join(home, dir, filename(parent));
          const archive = NodePath.join(home, "archived_sessions");
          for (let attempt = 0; attempt < 2; attempt++) {
            if (attempt) {
              yield* fs.remove(localChild);
              yield* fs.writeFileString(NodePath.join(home, ".t3-imports", child), "");
            }
            yield* ensureCodexRuntimeSession(layout, child);
            const restored = yield* fs.readFileString(localChild);
            const base = JSON.parse(restored).payload.history_base;
            expect(base.thread_id).not.toBe(parent);
            expect(base.end_byte_offset).toBe(Buffer.byteLength(prefix));
            expect(restored.replace(base.thread_id, parent)).toBe(original);
            expect(yield* fs.readDirectory(archive)).toEqual([filename(base.thread_id)]);
            const inherited = yield* fs.readFileString(
              NodePath.join(archive, filename(base.thread_id)),
            );
            expect(inherited.replace(base.thread_id, parent)).toBe(prefix);
            expect(yield* fs.readDirectory(NodePath.join(home, dir))).not.toContain(
              filename(parent),
            );
          }
          yield* ensureCodexRuntimeSession(layout, parent);
          expect(yield* fs.readFileString(localParent)).toBe(full);
          expect(Buffer.from(yield* fs.readFile(parentFile))).toEqual(rawParent);
          expect(yield* fs.readFileString(NodePath.join(folder, filename(child)))).toBe(original);
        }),
    );

  it.effect.skipIf(!symlinksSupported)(
    "rejects redirected runtime roots and skips linked native transcript directories",
    () =>
      Effect.gen(function* () {
        const { fs, origin, layout, home } = yield* fixture();
        yield* prepareCodexRuntimeHome(layout);
        yield* fs.symlink(origin, NodePath.join(home, "sessions"));
        expect(yield* Effect.flip(prepareCodexRuntimeHome(layout))).toMatchObject({
          _tag: "CodexRuntimeHomeError",
        });
        yield* fs.remove(NodePath.join(home, "sessions"));
        yield* fs.symlink(origin, NodePath.join(origin, "sessions"));
        yield* ensureCodexRuntimeSession(layout, "019c0000-0000-7000-8000-000000000001");
        expect(yield* fs.readDirectory(home)).not.toContain("sessions");
      }),
  );
});
