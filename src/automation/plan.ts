import { compileCustomerRegex, nextStepId, evalPredicate, type AutomationDefinition, type Step, type WaitCondition } from "./dsl.js";
import { renderTemplate } from "./template.js";
import type { ActionType } from "./actions.js";

/**
 * plan(planContext, step) is pure: it describes what the step wants as data. The
 * advancer turns an Action into an outbox row, a Wait into run_steps rows and
 * a job, a Next into a current_step_id move. Nothing here touches a platform.
 */
export type PlanContext = Readonly<{
  definition: AutomationDefinition;
  vars: Record<string, unknown>;
  triggerPayload: Record<string, unknown>;   // the trigger event's payload (not the DSL trigger spec)
  triggerOccurredAt: Date | null;            // the trigger event's platform time: a comment's opens its private-reply window
  contact: { platform_user_id: string; username: string | null } | null;
  privateReplyUsed: boolean;                 // the comment context's one private reply has gone out
}>;

export type OnError = "continue" | "end" | { goto: string };

export type PlannedAction = Readonly<{
  type: ActionType;
  payload: Record<string, unknown>;
  targetKey: string | null;     // comment id for a private reply
  onError: OnError;
  /** false: the run moves on as soon as the row is queued, and the verdict lands on the timeline only (a public reply). */
  blocking: boolean;
}>;

/** One `run_steps` row to open for a wait: the condition and the step-id suffix that orders it. */
export type WaitRowSpec = Readonly<{ suffix: string; condition: WaitCondition }>;

export type PlannedWait = Readonly<{
  rowSpecs: ReadonlyArray<WaitRowSpec>;      // one run_steps row per DSL condition
  timeoutSecs: number;
  onTimeout: "end" | { goto: string };
  waitsFor: "one" | "any" | "all";           // one condition; the first of several; every one of several
  reprompt?: { text: string; max: number; afterMax: "end" | "keep_waiting" };
}>;

/** What one step wants next. */
type StepPlan =
  | { kind: "action"; action: PlannedAction }
  | { kind: "wait"; wait: PlannedWait }
  | { kind: "next"; stepId: string | undefined; vars?: Record<string, unknown> }
  | { kind: "end" };

/**
 * What templates and `branch` predicates see. `trigger` is the payload of the event that started the run;
 * `event` is the same object under its old name, kept because published versions are immutable and may use it
 * (inside a wait condition, `event` is the reply being checked: see matchCondition).
 */
const templateContextOf = (planContext: PlanContext): Record<string, unknown> => ({
  trigger: planContext.triggerPayload,
  event: planContext.triggerPayload,
  vars: planContext.vars,
  user: { id: planContext.contact?.platform_user_id, username: planContext.contact?.username },
});

export const plan = (planContext: PlanContext, step: Step): StepPlan => {
  const templateContext = templateContextOf(planContext);
  const commentId = typeof planContext.triggerPayload["comment_id"] === "string" ? planContext.triggerPayload["comment_id"] : undefined;
  switch (step.type) {
    case "comment.reply":
      if (!commentId) return { kind: "next", stepId: nextStepId(planContext.definition, step.id) }; // nothing to reply to outside a comment context
      return { kind: "action", action: { type: "comment.reply", targetKey: null, onError: step.on_error, blocking: step.blocking,
        payload: { comment_id: commentId, text: renderTemplate(step.text, templateContext), max_age_secs: step.max_age_secs, ...(step.blocking ? {} : { blocking: false }) } } };
    case "dm.send": {
      const text = renderTemplate(step.text, templateContext);
      // In a comment context, the first DM is Instagram's one private reply to that comment.
      const usePrivateReply = commentId !== undefined && !planContext.privateReplyUsed;
      return { kind: "action", action: usePrivateReply
        ? { type: "dm.private_reply", targetKey: commentId, onError: step.on_error, blocking: true,
            payload: { comment_id: commentId, text, ...(planContext.triggerOccurredAt ? { comment_created_at: planContext.triggerOccurredAt.toISOString() } : {}) } }
        : { type: "dm.send", targetKey: null, onError: step.on_error, blocking: true, payload: { text } } };
    }
    case "wait.message":
      return { kind: "wait", wait: {
        waitsFor: "one",
        rowSpecs: [{ suffix: "", condition: { kind: "message", ...(step.extract ? { extract: step.extract } : {}), ...(step.matches ? { matches: step.matches } : {}) } }],
        timeoutSecs: step.timeout_secs, onTimeout: step.on_timeout,
        ...(step.on_no_match ? { reprompt: { text: renderTemplate(step.on_no_match.reprompt, templateContext), max: step.on_no_match.max, afterMax: step.on_no_match.after_max } } : {}),
      } };
    case "wait.delay":
      return { kind: "wait", wait: { waitsFor: "one", rowSpecs: [{ suffix: "", condition: { kind: "timer", secs: step.secs } }], timeoutSecs: step.secs + 1, onTimeout: "end" } };
    case "wait.any":
    case "wait.all":
      return { kind: "wait", wait: {
        waitsFor: step.type === "wait.any" ? "any" : "all",
        // Suffix `.{NN}.{kind}`: zero-padded so lexical order of run_steps.step_id is declaration order (the
        // matcher offers an event to a step's rows in declaration order, docs/worker.md). Step ids contain no '.'.
        rowSpecs: step.conditions.map((condition, position) => ({ suffix: `.${position.toString().padStart(2, "0")}.${condition.kind}`, condition })),
        timeoutSecs: step.timeout_secs, onTimeout: step.on_timeout,
      } };
    case "branch":
      return { kind: "next", stepId: evalPredicate(step.if, templateContext) ? step.then : step.else };
    case "set_vars":
      return { kind: "next", stepId: nextStepId(planContext.definition, step.id), vars: Object.fromEntries(Object.entries(step.vars).map(([k, v]) => [k, renderTemplate(v, templateContext)])) };
    case "http.webhook":
      return { kind: "action", action: { type: "http.webhook", targetKey: null, onError: step.on_error, blocking: true,
        payload: { url: step.url, body: Object.fromEntries(Object.entries(step.body).map(([k, v]) => [k, renderTemplate(v, templateContext)])) } } };
    case "end":
      return { kind: "end" };
  }
};

/** The step a `run_steps.step_id` belongs to: the part before the `.{NN}.{kind}` suffix. */
export const stepIdOfRow = (rowStepId: string): string => rowStepId.split(".")[0] ?? rowStepId;

/** Does an inbound event satisfy a wait condition? Returns extracted vars on match. */
export const matchCondition = (
  condition: WaitCondition,
  event: { kind: string; payload: Record<string, unknown> },
  runVars: Record<string, unknown>,
): { matched: true; vars: Record<string, unknown> } | { matched: false } => {
  const predicateContext = { event: event.payload, vars: runVars };
  if (condition.kind === "message") {
    if (event.kind !== "message.received") return { matched: false };
    if (condition.matches && !evalPredicate(condition.matches, predicateContext)) return { matched: false };
    if (condition.extract) {
      const regexMatch = compileCustomerRegex(condition.extract.pattern).exec(String(event.payload["text"] ?? ""));
      if (!regexMatch) return { matched: false };
      return { matched: true, vars: { [condition.extract.var]: regexMatch[1] ?? regexMatch[0] } };
    }
    return { matched: true, vars: {} };
  }
  if (condition.kind === "comment") {
    if (event.kind !== "comment.created") return { matched: false };
    if (condition.matches && !evalPredicate(condition.matches, predicateContext)) return { matched: false };
    return { matched: true, vars: {} };
  }
  return { matched: false }; // timer conditions are satisfied by the clock, not by an event
};
