import * as Schema from "effect/Schema";
import { describe, expect, it } from "vite-plus/test";

import {
  OrchestratorMcpDelegateTaskInput,
  OrchestratorMcpThreadSendInput,
} from "./orchestratorMcp.ts";

const decodeDelegate = Schema.decodeUnknownSync(OrchestratorMcpDelegateTaskInput);
const decodeSend = Schema.decodeUnknownSync(OrchestratorMcpThreadSendInput);

describe("orchestrator MCP context", () => {
  it("accepts bounded handovers for delegation and thread send", () => {
    const commitment = {
      work: "Fixture check",
      owner: "Fixture owner",
      nextStep: "Stop the check",
      disposition: "cancel",
      basis: "Fixture cancellation",
    };
    const handoverContext = {
      steering: "Stop the check",
      commitments: Array.from({ length: 32 }, () => commitment),
    };
    const send = { threadId: "fixture-thread", message: "Update" };
    expect(decodeDelegate({ task: "Update", handoverContext }).handoverContext).toEqual(
      handoverContext,
    );
    expect(decodeSend({ ...send, handoverContext }).handoverContext).toEqual(handoverContext);
    expect(decodeSend(send).handoverContext).toBeUndefined();
    for (const commitments of [
      [],
      [...handoverContext.commitments, commitment],
      [{ ...commitment, basis: " " }],
      [{ ...commitment, disposition: "unknown" }],
    ]) {
      expect(() =>
        decodeSend({ ...send, handoverContext: { ...handoverContext, commitments } }),
      ).toThrow();
    }
  });

  it("requires all sender references when delegation supplies sender context", () => {
    const senderContext = {
      recipient: "Fixture reviewer",
      conversation: "Fixture thread",
      purpose: "Verify the check",
      priorExchange: "First request",
      authorizationSource: "Fixture instruction",
      stage: "first-ask",
      wordingSource: "compose",
    };
    expect(decodeDelegate({ task: "Review", senderContext }).senderContext).toEqual(senderContext);
    expect(decodeDelegate({ task: "Review" }).senderContext).toBeUndefined();
    const { authorizationSource: _authorizationSource, ...incomplete } = senderContext;
    expect(() => decodeDelegate({ task: "Review", senderContext: incomplete })).toThrow();
  });
});
