import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
  ProviderDriverKind,
  ProviderInstanceConfig,
  ProviderInstanceEnvironmentVariable,
  providerUsesT3History,
} from "./providerInstance.ts";

describe("external history consent", () => {
  it("preserves an explicit instance choice and leaves legacy instances without consent", () => {
    const old = { driver: "muse", enabled: true };
    const decode = Schema.decodeUnknownSync(ProviderInstanceConfig);
    expect(decode(old).allowExternalHistory).toBeUndefined();
    expect(decode({ ...old, allowExternalHistory: true }).allowExternalHistory).toBe(true);
    expect(decode({ ...old, allowExternalHistory: false }).allowExternalHistory).toBe(false);
  });

  it.each([
    ["codex", undefined, true],
    ["claudeAgent", {}, true],
    ["pi", {}, true],
    ["cursor", {}, true],
    ["antigravity", {}, true],
    ["opencode", undefined, true],
    ["opencode", { serverUrl: "  " }, true],
    ["opencode", { serverUrl: "http://127.0.0.1:4100" }, false],
    ["opencode", { serverUrl: 42 }, false],
    ["muse", {}, false],
    ["kiro", {}, false],
    ["acpRegistry", {}, false],
    ["futureDriver", {}, false],
  ] as const)("classifies %s with %j as T3-owned: %s", (driver, config, expected) => {
    expect(providerUsesT3History(ProviderDriverKind.make(driver), config)).toBe(expected);
  });
});

const decodeEnvironmentVariable = Schema.decodeUnknownSync(ProviderInstanceEnvironmentVariable);

describe("ProviderInstanceEnvironmentVariable", () => {
  it("treats a stored reference as sensitive even when the flag is missing or false", () => {
    const secret = { provider: "onepassword", reference: "op://Private/item/field" };
    expect(decodeEnvironmentVariable({ name: "API_KEY", secret })).toMatchObject({
      value: secret,
      sensitive: true,
    });
    expect(decodeEnvironmentVariable({ name: "API_KEY", sensitive: false, secret }).sensitive).toBe(
      true,
    );
  });
});
