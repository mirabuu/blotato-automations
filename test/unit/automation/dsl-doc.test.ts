// docs/dsl.md: every JSON example on the page is a definition that publishes as written.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { parseNewAutomationDefinition } from "../../../src/automation/dsl.js";

const examples = [...readFileSync(new URL("../../../docs/dsl.md", import.meta.url), "utf8").matchAll(/```json\n([\s\S]*?)\n```/g)].map((m) => m[1]!);

describe("docs/dsl.md", () => {
  it("has examples", () => {
    expect(examples.length).toBeGreaterThanOrEqual(2);
  });

  it.each(examples.map((example, i) => [i + 1, example] as const))("example %i publishes as written", (_n, example) => {
    expect(() => parseNewAutomationDefinition(JSON.parse(example))).not.toThrow();
  });
});
