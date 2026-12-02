// The example funnel in design.md is the first thing a reader pastes into the API: it must be valid as written.
import { describe, expect, it } from "vitest";
import { parseNewAutomationDefinition } from "../../../src/automation/dsl.js";
import { designExample } from "../../support/design-example.js";

describe("design.md example", () => {
  it("publishes as written, keeping every setting it shows", () => {
    const definition = parseNewAutomationDefinition(designExample().definition);
    expect(definition.policy.cooldown_secs).toBe(86400);
    expect(definition.steps.map((s) => s.type)).toEqual(["comment.reply", "dm.send", "wait.message", "dm.send"]);
    expect(definition.steps[0]).toMatchObject({ max_age_secs: 900 });
    expect(definition.steps[2]).toMatchObject({ extract: { var: "email" }, timeout_secs: 172800, on_no_match: { max: 2 } });
  });
});
