// The pure parts of the advancer: which condition a wait row stands for, when the wait next needs looking at,
// and the run bookkeeping kept under `__` keys in runs.vars.
import { describe, expect, it } from "vitest";
import { parseAutomationDefinition, type Step } from "../../../src/automation/dsl.js";
import { plan, type PlannedWait } from "../../../src/automation/plan.js";
import {
  attemptNumberOf, isTerminalStatus, privateReplyUsed, repromptsQueued, withAttemptNumber, withPrivateReplyUsed, withRepromptsQueued,
} from "../../../src/advancer/runs.js";
import { conditionOfRow, nextDeadline } from "../../../src/advancer/waits.js";
import type { RunStepRow } from "../../../src/db/rows.js";

const T0 = new Date("2026-01-01T00:00:00Z").getTime();
const stepOf = (step: unknown): Step => parseAutomationDefinition({ trigger: { type: "ig.comment.created" }, steps: [step] }).steps[0]!;
const waitOf = (step: Step): PlannedWait => {
  const definition = parseAutomationDefinition({ trigger: { type: "ig.comment.created" }, steps: [step] });
  const planned = plan({ definition, vars: {}, triggerPayload: {}, triggerOccurredAt: null, contact: null, privateReplyUsed: false }, step);
  if (planned.kind !== "wait") throw new Error("not a wait");
  return planned.wait;
};
const row = (stepId: string, startedAfterSecs = 0, status: RunStepRow["status"] = "waiting"): RunStepRow => ({
  id: stepId, run_id: "r1", step_id: stepId, attempt: 1, status, input: null, output: null, started_at: new Date(T0 + startedAfterSecs * 1000), finished_at: null,
});

describe("conditionOfRow", () => {
  it("rebuilds a single message wait's condition", () => {
    const step = stepOf({ id: "s1", type: "wait.message", extract: { var: "e", pattern: "(.+)" }, matches: { contains: ["event.text", "@"] } });
    expect(conditionOfRow(step, row("s1"))).toEqual({ kind: "message", extract: { var: "e", pattern: "(.+)", save_to_contact: true }, matches: { contains: ["event.text", "@"] } });
    expect(conditionOfRow(stepOf({ id: "s1", type: "wait.message" }), row("s1"))).toEqual({ kind: "message" });
  });

  it("rebuilds a delay as a timer", () => {
    expect(conditionOfRow(stepOf({ id: "s1", type: "wait.delay", secs: 9 }), row("s1"))).toEqual({ kind: "timer", secs: 9 });
  });

  it("reads a multi-condition row's position from its suffix", () => {
    const step = stepOf({ id: "s1", type: "wait.any", conditions: [{ kind: "message" }, { kind: "comment" }, { kind: "timer", secs: 5 }] });
    expect(conditionOfRow(step, row("s1.01.comment"))).toEqual({ kind: "comment" });
    expect(conditionOfRow(step, row("s1.02.timer"))).toEqual({ kind: "timer", secs: 5 });
  });

  it("has no condition for a step that is not a wait", () => {
    expect(conditionOfRow(stepOf({ id: "s1", type: "end" }), row("s1"))).toBeUndefined();
  });
});

describe("nextDeadline", () => {
  it("is the step timeout counted from the earliest row", () => {
    const step = stepOf({ id: "s1", type: "wait.message", timeout_secs: 100 });
    expect(nextDeadline([row("s1", 10)], waitOf(step), "s1")).toEqual(new Date(T0 + 110_000));
  });

  it("is a waiting timer row's end when that comes first", () => {
    const step = stepOf({ id: "s1", type: "wait.any", timeout_secs: 100, conditions: [{ kind: "message" }, { kind: "timer", secs: 30 }] });
    expect(nextDeadline([row("s1.00.message"), row("s1.01.timer", 5)], waitOf(step), "s1")).toEqual(new Date(T0 + 35_000));
  });

  it("ignores a timer that is already done and a timer longer than the timeout", () => {
    const step = stepOf({ id: "s1", type: "wait.all", timeout_secs: 100, conditions: [{ kind: "timer", secs: 30 }, { kind: "timer", secs: 500 }] });
    expect(nextDeadline([row("s1.00.timer", 0, "done"), row("s1.01.timer")], waitOf(step), "s1")).toEqual(new Date(T0 + 100_000));
  });

  it("puts a delay's deadline at its own end, a second before the step timeout", () => {
    const step = stepOf({ id: "s1", type: "wait.delay", secs: 60 });
    expect(nextDeadline([row("s1")], waitOf(step), "s1")).toEqual(new Date(T0 + 60_000));
  });
});

describe("run bookkeeping in vars", () => {
  it("counts attempts per step from 1", () => {
    const vars = withAttemptNumber({ email: "x" }, "s1", 3);
    expect(attemptNumberOf({ vars }, "s1")).toBe(3);
    expect(attemptNumberOf({ vars }, "s2")).toBe(1);
    expect(vars["email"]).toBe("x");
  });

  it("counts reprompts per step from 0, keeping the other steps' counts", () => {
    const vars = withRepromptsQueued(withRepromptsQueued({}, "s1", 2), "s2", 1);
    expect([repromptsQueued({ vars }, "s1"), repromptsQueued({ vars }, "s2"), repromptsQueued({ vars }, "s3")]).toEqual([2, 1, 0]);
  });

  it("marks the private reply used", () => {
    expect(privateReplyUsed({})).toBe(false);
    expect(privateReplyUsed(withPrivateReplyUsed({ a: 1 }))).toBe(true);
    expect(privateReplyUsed(withPrivateReplyUsed())).toBe(true);
  });

  it.each([
    ["completed", true], ["cancelled", true], ["failed", true],
    ["running", false], ["waiting", false], ["awaiting_action", false], ["paused_account", false], ["needs_attention", false],
  ] as const)("%s is terminal: %s", (status, terminal) => {
    expect(isTerminalStatus(status)).toBe(terminal);
  });
});
