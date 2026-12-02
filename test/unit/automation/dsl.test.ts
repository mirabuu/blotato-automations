// The automation DSL: what parses (with defaults), what is refused at publish, predicates, and step navigation.
import { describe, expect, it } from "vitest";
import { evalPredicate, MAX_CONDITIONS, MAX_COOLDOWN_SECS, MAX_DEFINITION_DEPTH, MAX_RECORD_KEYS, MAX_REPROMPTS, MAX_STEPS, MAX_WAIT_SECS, nextStepId, parseAutomationDefinition, parseNewAutomationDefinition, stepById, triggerTypeFor } from "../../../src/automation/dsl.js";

const onComment = (steps: unknown[], extra: Record<string, unknown> = {}) => ({ trigger: { type: "ig.comment.created" }, steps, ...extra });
const refusal = (input: unknown): string => {
  try { parseNewAutomationDefinition(input); } catch (error) { return JSON.stringify(error); }
  throw new Error("expected the definition to be refused");
};

describe("parseAutomationDefinition", () => {
  it("fills the policy defaults", () => {
    expect(parseAutomationDefinition(onComment([{ id: "s1", type: "end" }])).policy).toEqual({
      conflict: "ignore_if_active", cooldown_secs: 0, exclusive: true, match_mode: "first",
    });
  });

  it.each([
    ["comment.reply", { text: "x" }, { on_error: "continue", max_age_secs: 15 * 60, blocking: false }],
    ["dm.send", { text: "x" }, { on_error: "end" }],
    ["http.webhook", { url: "https://example.com" }, { on_error: "continue", body: {} }],
    ["wait.message", {}, { timeout_secs: 48 * 3600, on_timeout: "end" }],
    ["wait.any", { conditions: [{ kind: "message" }] }, { timeout_secs: 48 * 3600, on_timeout: "end" }],
  ])("fills the defaults of a %s step", (type, fields, defaults) => {
    expect(parseAutomationDefinition(onComment([{ id: "s1", type, ...fields }])).steps[0]).toMatchObject(defaults);
  });

  it("fills a reprompt's max and after_max", () => {
    const [step] = parseAutomationDefinition(onComment([{ id: "s1", type: "wait.message", on_no_match: { reprompt: "again?" } }])).steps;
    expect(step).toMatchObject({ on_no_match: { reprompt: "again?", max: 2, after_max: "end" } });
  });

  it.each([
    ["an unknown trigger type", { trigger: { type: "tiktok.comment" }, steps: [{ id: "s1", type: "end" }] }],
    ["no steps", onComment([])],
    ["an unknown step type", onComment([{ id: "s1", type: "dm.broadcast" }])],
    ["an approval wait condition", onComment([{ id: "s1", type: "wait.any", conditions: [{ kind: "message" }, { kind: "approval" }] }])],
    ["a regex over 256 characters", onComment([{ id: "s1", type: "wait.message", extract: { var: "x", pattern: "a".repeat(257) } }])],
    ["a template over 2000 characters", onComment([{ id: "s1", type: "dm.send", text: "a".repeat(2001) }])],
    ["an unknown template filter", onComment([{ id: "s1", type: "dm.send", text: "{{ vars.x | shout }}" }])],
    ["a webhook url that is not a url", onComment([{ id: "s1", type: "http.webhook", url: "not a url" }])],
    ["a non-positive delay", onComment([{ id: "s1", type: "wait.delay", secs: 0 }])],
  ])("refuses %s", (_name, input) => {
    expect(() => parseAutomationDefinition(input)).toThrow();
  });

  it("refuses a '.' in a step id (reserved for the rows of a multi-condition wait)", () => {
    expect(() => parseAutomationDefinition(onComment([{ id: "s.1", type: "end" }]))).toThrow("must not contain '.'");
  });

  it("refuses a duplicate step id", () => {
    expect(() => parseAutomationDefinition(onComment([{ id: "s1", type: "end" }, { id: "s1", type: "end" }]))).toThrow("duplicate step id s1");
  });

  it("refuses a reference to an unknown step", () => {
    expect(() => parseAutomationDefinition(onComment([{ id: "s1", type: "end", next: "nowhere" }]))).toThrow("references unknown step nowhere");
  });

  it.each([
    ["next to itself", [{ id: "s1", type: "comment.reply", text: "x", next: "s1" }]],
    ["next backwards", [{ id: "s1", type: "comment.reply", text: "x" }, { id: "s2", type: "dm.send", text: "y", next: "s1" }]],
    ["on_timeout goto backwards", [{ id: "s1", type: "dm.send", text: "y" }, { id: "s2", type: "wait.message", on_timeout: { goto: "s1" } }]],
    ["on_error goto backwards", [{ id: "s1", type: "dm.send", text: "y" }, { id: "s2", type: "dm.send", text: "z", on_error: { goto: "s1" } }]],
    ["a branch's else backwards", [{ id: "s1", type: "set_vars", vars: {} }, { id: "s2", type: "branch", if: { eq: ["vars.x", 1] }, then: "s3", else: "s1" }, { id: "s3", type: "end" }]],
    ["wait.any branches backwards", [{ id: "s1", type: "dm.send", text: "y" }, { id: "s2", type: "wait.any", conditions: [{ kind: "message" }], branches: { message: "s1" } }]],
  ])("refuses a loop: %s", (_name, steps) => {
    expect(() => parseAutomationDefinition(onComment(steps))).toThrow("loops are not allowed");
  });

  it("accepts forward references of every kind", () => {
    expect(() => parseAutomationDefinition(onComment([
      { id: "s1", type: "comment.reply", text: "x", on_error: { goto: "s3" } },
      { id: "s2", type: "wait.message", on_timeout: { goto: "s4" }, next: "s3" },
      { id: "s3", type: "branch", if: { eq: ["vars.x", 1] }, then: "s4", else: "s5" },
      { id: "s4", type: "wait.any", conditions: [{ kind: "message" }], branches: { message: "s5" } },
      { id: "s5", type: "end" },
    ]))).not.toThrow();
  });
});

describe("parseNewAutomationDefinition", () => {
  it.each([
    ["a template", [{ id: "s1", type: "comment.reply", text: "You said {{ event.text }}" }]],
    ["a filtered template", [{ id: "s1", type: "dm.send", text: "{{event|upper}}" }]],
    ["a reprompt", [{ id: "s1", type: "wait.message", on_no_match: { reprompt: "{{ event.text }}?" } }]],
    ["set_vars", [{ id: "s1", type: "set_vars", vars: { said: "{{ event.text }}" } }]],
    ["a webhook body", [{ id: "s1", type: "http.webhook", url: "https://example.com", body: { said: "{{ event.text }}" } }]],
    ["a branch predicate", [{ id: "s1", type: "branch", if: { not: { any: [{ contains: ["event.text", "x"] }] } }, then: "s2", else: "s2" }, { id: "s2", type: "end" }]],
    ["a branch's regex", [{ id: "s1", type: "branch", if: { all: [{ matches: ["event.text", "^x"] }] }, then: "s2", else: "s2" }, { id: "s2", type: "end" }]],
  ])("refuses the old name `event` for the trigger payload in %s", (_name, steps) => {
    expect(refusal(onComment(steps))).toContain("use trigger.*");
  });

  it("keeps `event` where it is the event being checked: trigger filters and wait conditions", () => {
    expect(() => parseNewAutomationDefinition({
      trigger: { type: "ig.comment.created", filters: { contains: ["event.text", "pricing"] } },
      steps: [{ id: "s1", type: "wait.message", matches: { contains: ["event.text", "yes"] } }],
    })).not.toThrow();
  });

  it("accepts `trigger.*` in templates", () => {
    expect(() => parseNewAutomationDefinition(onComment([{ id: "s1", type: "comment.reply", text: "You said {{ trigger.text }}" }]))).not.toThrow();
  });
});

describe("evalPredicate", () => {
  const context = { event: { text: "Pricing please", n: 3 }, vars: { email: "a@b.co" } };
  it.each([
    [{ eq: ["event.n", 3] }, true],
    [{ eq: ["event.n", 4] }, false],
    [{ contains: ["event.text", "PRICING"] }, true],
    [{ contains: ["event.missing", "x"] }, false],
    [{ matches: ["vars.email", "^\\S+@\\S+$"] }, true],
    [{ matches: ["event.missing", "^$"] }, true],
    [{ not: { eq: ["event.n", 3] } }, false],
    [{ all: [{ eq: ["event.n", 3] }, { contains: ["event.text", "please"] }] }, true],
    [{ all: [{ eq: ["event.n", 3] }, { contains: ["event.text", "nope"] }] }, false],
    [{ any: [{ eq: ["event.n", 9] }, { contains: ["event.text", "please"] }] }, true],
    [{ any: [] }, false],
  ])("%j → %s", (predicate, expected) => {
    expect(evalPredicate(predicate as never, context)).toBe(expected);
  });
});

describe("step navigation", () => {
  const definition = parseAutomationDefinition(onComment([
    { id: "a", type: "comment.reply", text: "x", next: "c" },
    { id: "b", type: "comment.reply", text: "y" },
    { id: "c", type: "end" },
  ]));

  it("follows an explicit next, else list order, else the end", () => {
    expect(nextStepId(definition, "a")).toBe("c");
    expect(nextStepId(definition, "b")).toBe("c");
    expect(nextStepId(definition, "c")).toBeUndefined();
  });

  it("finds a step by id and refuses an unknown one", () => {
    expect(stepById(definition, "b").type).toBe("comment.reply");
    expect(() => stepById(definition, "z")).toThrow("unknown step z");
  });

  it("maps event kinds to the trigger types they can fire", () => {
    expect(triggerTypeFor("comment.created")).toBe("ig.comment.created");
    expect(triggerTypeFor("message.received")).toBe("ig.message.received");
    expect(triggerTypeFor("message.echo")).toBeUndefined();
  });
});

describe("what a definition may contain", () => {
  const filterOn = (pattern: string) => ({ trigger: { type: "ig.comment.created", filters: { matches: ["event.text", pattern] } }, steps: [{ id: "s1", type: "end" }] });

  it.each([
    ["a trigger filter", filterOn("(unclosed")],
    ["a wait's extract pattern", onComment([{ id: "s1", type: "wait.message", extract: { var: "e", pattern: "[" } }])],
    ["a wait condition's predicate", onComment([{ id: "s1", type: "wait.any", conditions: [{ kind: "message", matches: { matches: ["event.text", "(a"] } }] }])],
    ["a backreference (not linear-time, so not RE2)", filterOn("(a)\\1")],
  ])("refuses a regex RE2 cannot compile in %s", (_name, input) => {
    expect(() => parseNewAutomationDefinition(input)).toThrow(/invalid regex/);
  });

  it("matches customer regexes in linear time: a catastrophic pattern on a long comment returns at once", () => {
    const definition = parseNewAutomationDefinition(filterOn("^(a+)+$"));
    const started = performance.now();
    expect(evalPredicate(definition.trigger.filters!, { event: { text: "a".repeat(10_000) + "!" } })).toBe(false);
    expect(performance.now() - started).toBeLessThan(100); // backtracking would take longer than the universe
  });

  it.each([
    ["a wait timeout over 30 days", { id: "s1", type: "wait.message", timeout_secs: MAX_WAIT_SECS + 1 }],
    ["a delay over 30 days", { id: "s1", type: "wait.delay", secs: MAX_WAIT_SECS + 1 }],
    ["a timer condition over 30 days", { id: "s1", type: "wait.any", conditions: [{ kind: "timer", secs: MAX_WAIT_SECS + 1 }] }],
    ["a reply max age over 30 days", { id: "s1", type: "comment.reply", text: "x", max_age_secs: MAX_WAIT_SECS + 1 }],
  ])("refuses %s, which would publish and then break at runtime", (_name, step) => {
    expect(() => parseNewAutomationDefinition(onComment([step]))).toThrow();
  });

  it("refuses a cooldown over a year and accepts one of exactly a year", () => {
    expect(() => parseNewAutomationDefinition(onComment([{ id: "s1", type: "end" }], { policy: { cooldown_secs: MAX_COOLDOWN_SECS + 1 } }))).toThrow();
    expect(parseNewAutomationDefinition(onComment([{ id: "s1", type: "end" }], { policy: { cooldown_secs: MAX_COOLDOWN_SECS } })).policy.cooldown_secs).toBe(MAX_COOLDOWN_SECS);
  });

  it.each([
    ["set_vars", { id: "s1", type: "set_vars", vars: { __private_reply_used: "yes" } }],
    ["an extract var", { id: "s1", type: "wait.message", extract: { var: "__attempt", pattern: "(.+)" } }],
  ])("refuses a var name starting with __ in %s: those keys are the engine's", (_name, step) => {
    expect(() => parseNewAutomationDefinition(onComment([step]))).toThrow(/reserved for the engine/);
  });

  it.each([
    ["the metadata address", "https://169.254.169.254/latest/meta-data/"],
    ["a private address", "https://10.1.2.3/hook"],
    ["loopback", "https://127.0.0.1:8080/hook"],
    ["IPv6 loopback", "https://[::1]/hook"],
    ["localhost", "https://localhost/hook"],
    ["an internal host name", "https://metadata.google.internal/computeMetadata/v1/"],
    ["plain http", "http://hooks.example.com/hook"],
    ["something that is not a URL", "not a url"],
  ])("refuses a webhook to %s", (_name, url) => {
    expect(() => parseNewAutomationDefinition(onComment([{ id: "s1", type: "http.webhook", url }]))).toThrow();
  });

  it("accepts a webhook to a public https host", () => {
    expect(() => parseNewAutomationDefinition(onComment([{ id: "s1", type: "http.webhook", url: "https://hooks.example.com/lead" }]))).not.toThrow();
  });

  it("refuses a wait.any branch keyed by a kind none of its conditions has", () => {
    const withBranches = (branches: Record<string, string>) => onComment([
      { id: "s1", type: "wait.any", conditions: [{ kind: "message" }, { kind: "comment" }], branches },
      { id: "s2", type: "end" },
    ]);
    expect(() => parseNewAutomationDefinition(withBranches({ messages: "s2" }))).toThrow(/names no condition of this wait/);
    expect(() => parseNewAutomationDefinition(withBranches({ message: "s2", comment: "s2" }))).not.toThrow();
  });
});

describe("strictness everywhere", () => {
  it.each([
    ["a misspelled policy key", { trigger: { type: "ig.comment.created" }, policy: { cooldwon_secs: 5 }, steps: [{ id: "s1", type: "end" }] }],
    ["a misspelled top-level key", { trigger: { type: "ig.comment.created" }, polcy: {}, steps: [{ id: "s1", type: "end" }] }],
  ])("refuses %s instead of dropping it", (_name, input) => {
    expect(() => parseNewAutomationDefinition(input)).toThrow(/Unrecognized key/);
  });

  it("refuses a trigger type the engine does not produce", () => {
    expect(() => parseNewAutomationDefinition({ trigger: { type: "internal.post.published" }, steps: [{ id: "s1", type: "end" }] })).toThrow();
  });
});

describe("size limits", () => {
  const nestedNot = (depth: number): unknown => { let p: unknown = { eq: ["event.text", "x"] }; for (let i = 0; i < depth; i++) p = { not: p }; return p; };

  it(`refuses a definition nested deeper than ${MAX_DEFINITION_DEPTH} levels, without overflowing the stack`, () => {
    const deep = { trigger: { type: "ig.comment.created", filters: nestedNot(20_000) }, steps: [{ id: "s1", type: "end" }] };
    expect(() => parseNewAutomationDefinition(deep)).toThrow(/nests at most/);
  });

  it.each([
    ["more than MAX_STEPS steps", onComment(Array.from({ length: MAX_STEPS + 1 }, (_, i) => ({ id: `s${i}`, type: "end" })))],
    ["more than MAX_CONDITIONS conditions", onComment([{ id: "s1", type: "wait.any", conditions: Array.from({ length: MAX_CONDITIONS + 1 }, () => ({ kind: "message" })) }])],
    ["more than MAX_RECORD_KEYS vars", onComment([{ id: "s1", type: "set_vars", vars: Object.fromEntries(Array.from({ length: MAX_RECORD_KEYS + 1 }, (_, i) => [`v${i}`, "x"])) }])],
    ["more than MAX_REPROMPTS reprompts", onComment([{ id: "s1", type: "wait.message", on_no_match: { reprompt: "again?", max: MAX_REPROMPTS + 1 } }])],
  ])("refuses %s", (_name, input) => {
    expect(() => parseNewAutomationDefinition(input)).toThrow();
  });

  it.each(["constructor", "__proto__", "a b", "x".repeat(65), ""])("refuses the step id %j", (id) => {
    expect(() => parseNewAutomationDefinition(onComment([{ id, type: "end" }]))).toThrow(/step ids are/);
  });

  it("accepts ids of letters, digits, '_' and '-'", () => {
    expect(() => parseNewAutomationDefinition(onComment([{ id: "ask-email_2", type: "end" }]))).not.toThrow();
  });
});
