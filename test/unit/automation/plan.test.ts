// plan(): what each step wants, as data. matchCondition(): does an event answer a wait condition.
import { describe, expect, it } from "vitest";
import { actionClassOf } from "../../../src/automation/actions.js";
import { parseAutomationDefinition, type AutomationDefinition } from "../../../src/automation/dsl.js";
import { matchCondition, plan, stepIdOfRow, type PlanContext } from "../../../src/automation/plan.js";

const definitionOf = (steps: unknown[]): AutomationDefinition => parseAutomationDefinition({ trigger: { type: "ig.comment.created" }, steps });
const contextFor = (definition: AutomationDefinition, overrides: Partial<PlanContext> = {}): PlanContext => ({
  definition,
  vars: { email: "a@b.co" },
  triggerPayload: { comment_id: "c1", text: "pricing" },
  triggerOccurredAt: null,
  contact: { platform_user_id: "u1", username: "ann" },
  privateReplyUsed: false,
  ...overrides,
});
const planFirst = (steps: unknown[], overrides: Partial<PlanContext> = {}) => {
  const definition = definitionOf(steps);
  return plan(contextFor(definition, overrides), definition.steps[0]!);
};

describe("plan: actions", () => {
  it("replies to the trigger comment, rendering the template against trigger, vars and user", () => {
    expect(planFirst([{ id: "s1", type: "comment.reply", text: "{{ user.username }}: {{ trigger.text }} → {{ vars.email }}" }])).toEqual({
      kind: "action",
      action: { type: "comment.reply", targetKey: null, onError: "continue", blocking: false, payload: { comment_id: "c1", text: "ann: pricing → a@b.co", max_age_secs: 900, blocking: false } },
    });
  });

  it("still renders `event` as the trigger payload, for versions published before the rename", () => {
    expect(planFirst([{ id: "s1", type: "comment.reply", text: "{{ event.text }}" }])).toMatchObject({ action: { payload: { text: "pricing" } } });
  });

  it("skips a comment reply outside a comment context", () => {
    expect(planFirst([{ id: "s1", type: "comment.reply", text: "x" }, { id: "s2", type: "end" }], { triggerPayload: { text: "hi" } })).toEqual({ kind: "next", stepId: "s2" });
  });

  it("sends the first DM of a comment context as the comment's private reply", () => {
    expect(planFirst([{ id: "s1", type: "dm.send", text: "hi" }])).toEqual({
      kind: "action", action: { type: "dm.private_reply", targetKey: "c1", onError: "end", blocking: true, payload: { comment_id: "c1", text: "hi" } },
    });
  });

  it("carries the comment's time on the private reply, for the sender's 7-day check", () => {
    expect(planFirst([{ id: "s1", type: "dm.send", text: "hi" }], { triggerOccurredAt: new Date("2026-01-01T10:00:00Z") }))
      .toMatchObject({ action: { type: "dm.private_reply", payload: { comment_id: "c1", text: "hi", comment_created_at: "2026-01-01T10:00:00.000Z" } } });
  });

  it("sends a plain DM once the private reply is used, and outside a comment context", () => {
    const plainDm = { kind: "action", action: { type: "dm.send", targetKey: null, onError: "end", blocking: true, payload: { text: "hi" } } };
    expect(planFirst([{ id: "s1", type: "dm.send", text: "hi" }], { privateReplyUsed: true })).toEqual(plainDm);
    expect(planFirst([{ id: "s1", type: "dm.send", text: "hi" }], { triggerPayload: { text: "hi" } })).toEqual(plainDm);
  });

  it("posts a webhook with every body value rendered", () => {
    expect(planFirst([{ id: "s1", type: "http.webhook", url: "https://example.com/h", body: { email: "{{ vars.email }}", said: "{{ trigger.text | upper }}" }, on_error: "end" }])).toEqual({
      kind: "action", action: { type: "http.webhook", targetKey: null, onError: "end", blocking: true, payload: { url: "https://example.com/h", body: { email: "a@b.co", said: "PRICING" } } },
    });
  });

  it.each([
    ["comment.reply", "comment_reply"],
    ["dm.send", "dm"],
    ["dm.private_reply", "dm"],
    ["http.webhook", "internal"],
  ] as const)("queues %s under the %s class", (type, actionClass) => {
    expect(actionClassOf(type)).toBe(actionClass);
  });
});

describe("plan: waits", () => {
  it("waits for one message, with its extract, predicate, timeout and rendered reprompt", () => {
    expect(planFirst([{
      id: "s1", type: "wait.message", timeout_secs: 60, on_timeout: { goto: "s2" },
      extract: { var: "email", pattern: "(\\S+@\\S+)" }, matches: { contains: ["event.text", "@"] },
      on_no_match: { reprompt: "{{ user.username }}, an email please", max: 3, after_max: "keep_waiting" },
    }, { id: "s2", type: "end" }])).toEqual({
      kind: "wait",
      wait: {
        waitsFor: "one",
        rowSpecs: [{ suffix: "", condition: { kind: "message", extract: { var: "email", pattern: "(\\S+@\\S+)", save_to_contact: true }, matches: { contains: ["event.text", "@"] } } }],
        timeoutSecs: 60, onTimeout: { goto: "s2" },
        reprompt: { text: "ann, an email please", max: 3, afterMax: "keep_waiting" },
      },
    });
  });

  it("waits for a bare message without extract, predicate or reprompt", () => {
    expect(planFirst([{ id: "s1", type: "wait.message" }])).toEqual({
      kind: "wait", wait: { waitsFor: "one", rowSpecs: [{ suffix: "", condition: { kind: "message" } }], timeoutSecs: 48 * 3600, onTimeout: "end" },
    });
  });

  it("turns a delay into a timer row whose step timeout falls just after it", () => {
    expect(planFirst([{ id: "s1", type: "wait.delay", secs: 30 }])).toEqual({
      kind: "wait", wait: { waitsFor: "one", rowSpecs: [{ suffix: "", condition: { kind: "timer", secs: 30 } }], timeoutSecs: 31, onTimeout: "end" },
    });
  });

  it.each([["wait.any", "any"], ["wait.all", "all"]] as const)("gives each %s condition a row ordered by declaration", (type, waitsFor) => {
    const conditions = Array.from({ length: 10 }, (_, i) => (i % 2 === 0 ? { kind: "message" } : { kind: "timer", secs: i })); // the most a wait may have
    const planned = planFirst([{ id: "s1", type, conditions }]);
    expect(planned).toMatchObject({ kind: "wait", wait: { waitsFor } });
    const suffixes = planned.kind === "wait" ? planned.wait.rowSpecs.map((r) => r.suffix) : [];
    expect(suffixes.slice(0, 3)).toEqual([".00.message", ".01.timer", ".02.message"]);
    expect(suffixes[9]).toBe(".09.timer");
    expect([...suffixes].sort()).toEqual(suffixes); // lexical order is declaration order
  });

  it("maps a row's step id back to its step", () => {
    expect(stepIdOfRow("s1")).toBe("s1");
    expect(stepIdOfRow("s1.03.comment")).toBe("s1");
  });
});

describe("plan: flow", () => {
  it.each([[1, "s2"], [2, "s3"]])("branches on a predicate over vars (x = %s → %s)", (x, target) => {
    expect(planFirst([{ id: "s1", type: "branch", if: { eq: ["vars.x", 1] }, then: "s2", else: "s3" }, { id: "s2", type: "end" }, { id: "s3", type: "end" }], { vars: { x } }))
      .toEqual({ kind: "next", stepId: target });
  });

  it("sets vars from rendered templates and moves to the next step", () => {
    expect(planFirst([{ id: "s1", type: "set_vars", vars: { tier: "gold", who: "{{ user.username | upper }}" } }, { id: "s2", type: "end" }]))
      .toEqual({ kind: "next", stepId: "s2", vars: { tier: "gold", who: "ANN" } });
  });

  it("ends", () => {
    expect(planFirst([{ id: "s1", type: "end" }])).toEqual({ kind: "end" });
  });

  it("renders a missing contact's user fields as empty", () => {
    expect(planFirst([{ id: "s1", type: "comment.reply", text: "[{{ user.username }}]" }], { contact: null })).toMatchObject({ action: { payload: { text: "[]" } } });
  });
});

describe("matchCondition", () => {
  const message = (text: string) => ({ kind: "message.received", payload: { text } });
  const comment = (text: string) => ({ kind: "comment.created", payload: { text } });

  it("answers a message condition with any message, and only a message", () => {
    expect(matchCondition({ kind: "message" }, message("hi"), {})).toEqual({ matched: true, vars: {} });
    expect(matchCondition({ kind: "message" }, comment("hi"), {})).toEqual({ matched: false });
  });

  it("checks the predicate against the reply (`event`) and the run's vars", () => {
    expect(matchCondition({ kind: "message", matches: { contains: ["event.text", "yes"] } }, message("Yes!"), {})).toEqual({ matched: true, vars: {} });
    expect(matchCondition({ kind: "message", matches: { contains: ["event.text", "yes"] } }, message("no"), {})).toEqual({ matched: false });
    expect(matchCondition({ kind: "message", matches: { eq: ["vars.tier", "gold"] } }, message("x"), { tier: "gold" })).toEqual({ matched: true, vars: {} });
    expect(matchCondition({ kind: "message", matches: { eq: ["vars.tier", "gold"] } }, message("x"), { tier: "silver" })).toEqual({ matched: false });
  });

  it("extracts the first group, else the whole match, case-insensitively", () => {
    expect(matchCondition({ kind: "message", extract: { var: "email", pattern: "(\\S+@\\S+)", save_to_contact: true } }, message("it is A@B.co thanks"), {})).toEqual({ matched: true, vars: { email: "A@B.co" } });
    expect(matchCondition({ kind: "message", extract: { var: "word", pattern: "yes", save_to_contact: true } }, message("YES please"), {})).toEqual({ matched: true, vars: { word: "YES" } });
    expect(matchCondition({ kind: "message", extract: { var: "email", pattern: "(\\S+@\\S+)", save_to_contact: true } }, message("no email"), {})).toEqual({ matched: false });
  });

  it("refuses an extract when the predicate fails first", () => {
    expect(matchCondition({ kind: "message", matches: { contains: ["event.text", "zzz"] }, extract: { var: "e", pattern: "(.+)", save_to_contact: true } }, message("abc"), {})).toEqual({ matched: false });
  });

  it("extracts from a message without text as from an empty one", () => {
    expect(matchCondition({ kind: "message", extract: { var: "e", pattern: "^$", save_to_contact: true } }, { kind: "message.received", payload: {} }, {})).toEqual({ matched: true, vars: { e: "" } });
  });

  it("answers a comment condition with a comment that passes its predicate", () => {
    expect(matchCondition({ kind: "comment" }, comment("hi"), {})).toEqual({ matched: true, vars: {} });
    expect(matchCondition({ kind: "comment", matches: { contains: ["event.text", "hi"] } }, comment("bye"), {})).toEqual({ matched: false });
    expect(matchCondition({ kind: "comment" }, message("hi"), {})).toEqual({ matched: false });
  });

  it("never answers a timer condition with an event: the clock does", () => {
    expect(matchCondition({ kind: "timer", secs: 5 }, message("hi"), {})).toEqual({ matched: false });
  });
});
