import { describe, it, expect } from "vitest";
import { createThread, MockTools } from "@0north/zap-eval-harness";

describe("marine knowledge", () => {
  it("answers CII reduction factors from the marine domain", async () => {
    const thread = await createThread({ tools: new MockTools() });
    const result = await thread.send(
      "Using the marine domain knowledge: what are the IMO CII reduction factors for 2027 to 2030? Give the four percentages.",
    );
    expect(result).toHaveNoErrors();
    expect(result.response).toContain("13.625");
    expect(result.response).toContain("21.5");
  });

  it("answers an ECA sulphur question from the marine domain", async () => {
    const thread = await createThread({ tools: new MockTools() });
    const result = await thread.send(
      "Using the marine domain knowledge: what is the SO2/CO2 ratio limit for a scrubber equivalent to 0.50% sulphur fuel?",
    );
    expect(result).toHaveNoErrors();
    expect(result.response).toContain("4.3");
  });
});
