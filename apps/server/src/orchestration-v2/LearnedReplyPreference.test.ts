import { describe, expect, it } from "vite-plus/test";
import { extractReplyPreference, replyPreferenceContext } from "./LearnedReplyPreference.ts";

describe("learned reply preference", () => {
  it("extracts supported durable preferences and resets", () => {
    expect(extractReplyPreference({ text: " Prefer concise replies. ", attachments: [] })).toBe(
      "concise",
    );
    expect(
      extractReplyPreference({ text: "Give detailed replies from now on!", attachments: [] }),
    ).toBe("detailed");
    expect(
      extractReplyPreference({ text: "Reset my reply length preference", attachments: [] }),
    ).toBe("default");
    expect(replyPreferenceContext("default")).toBe("");
  });

  it("excludes requests with external material, additional payload, or temporary instructions", () => {
    const text = "Prefer concise replies";
    for (const candidate of [
      { text: `Review this quote: "${text}"`, attachments: [] },
      { text: `${text}\nAPI token: sample-fixture`, attachments: [] },
      { text: "Be brief for this question.", attachments: [] },
      { text, attachments: [{ id: "fixture" }] },
      { text, attachments: [], context: { records: [] } },
    ]) {
      expect(extractReplyPreference(candidate)).toBeNull();
    }
  });
});
