import { newId, queueKeyForAccount, repromptIdempotencyKey } from "../automation/ids.js";
import { nextStepId, stepById, type AutomationDefinition, type Step, type WaitCondition } from "../automation/dsl.js";
import { matchCondition, plan, type PlanContext, type PlannedWait } from "../automation/plan.js";
import { query, queryOne, type Tx } from "../db/pool.js";
import { IS_NOT_REPROMPT_ROW_SQL, IS_REPROMPT_ROW_SQL, registerWork, outboxQueueName } from "../db/queues.js";
import type { RunRow, RunStepRow } from "../db/rows.js";
import { saveContactField } from "../db/contacts.js";
import { cancelSiblingRows, completeTimerRow, markEventConsumedBy, tryConsumeWaitRow, expireWaitRows, rowsOfStep } from "../db/run-steps.js";
import { attemptNumberOf, finaliseRun, moveRunOn, repromptsQueued, withRepromptsQueued } from "./runs.js";

// Re-derivation of a waiting run from its step rows. Exhaustive and
// intent-free: the job carries no intent, so a late timer, a duplicate advance or a consumption that already
// happened are all harmless. Each case is one function; `rederiveWait` is the sequence.

/** `still_waiting`: nothing is due, the run stays on its wait. `wait_over`: the run left the wait, moved to a step or ended (check its status). */
type RederiveOutcome = { kind: "still_waiting" } | { kind: "wait_over"; run: RunRow };

/** The open wait as the current step plans it: its conditions, timeout and reprompt policy. */
type OpenWait = Readonly<{ run: RunRow; definition: AutomationDefinition; step: Step; wait: PlannedWait }>;

export const openWaitOf = (run: RunRow, definition: AutomationDefinition, planContext: PlanContext): OpenWait => {
  const step = stepById(definition, run.current_step_id);
  const planned = plan(planContext, step);
  if (planned.kind !== "wait") throw new Error(`run ${run.id} waiting on a non-wait step ${step.id}`);
  return { run, definition, step, wait: planned.wait };
};

export const rederiveWait = async (tx: Tx, openWait: OpenWait): Promise<RederiveOutcome> => {
  const { run, step } = openWait;
  let rows = await rowsOfStep(tx, run.id, step.id);
  // (a0) events that arrived before the rows existed (or while the run was paused)
  if (run.contact_id && rows.some(isWaiting)) {
    await consumeEventsSinceBoundary(tx, openWait, rows);
    rows = await rowsOfStep(tx, run.id, step.id);
  }
  // The database's clock, as every stored time and every claim uses it: a worker clock behind it would see a
  // deadline the job was claimed for as not yet due and re-arm it at once, spinning the job.
  const nowMs = (await queryOne<{ now: Date }>(tx, `select now() as now`))!.now.getTime();
  // (b) timer-only rows at their deadline are success, handled as (a)
  await completeDueTimerRows(tx, openWait, rows, nowMs);
  rows = await rowsOfStep(tx, run.id, step.id);
  return (await takeDoneRow(tx, openWait, rows))              // (a) a done row → wait over
    ?? (await expireStepIfTimedOut(tx, openWait, rows, nowMs))     // (b) the step's own timeout → on_timeout
    ?? (await handleUnmatchedMessage(tx, openWait, rows))       // (c) a non-matching message → reprompt or after_max
    ?? { kind: "still_waiting" };                  // (d) nothing is due
};

const isWaiting = (r: RunStepRow): boolean => r.status === "waiting";
const isDone = (r: RunStepRow): boolean => r.status === "done";

/**
 * Which condition does a waiting row stand for? Rows are `{step}{suffix}` (plan.ts): a single-condition step's
 * row has no suffix; a wait.any/wait.all row's `.{NN}.{kind}` carries the condition's declaration position.
 * Shared by the advancer (re-derivation) and the matcher (offering an event to open waits).
 */
export const conditionOfRow = (step: Step, row: RunStepRow): WaitCondition | undefined => {
  if (step.type === "wait.message") return { kind: "message", ...(step.extract ? { extract: step.extract } : {}), ...(step.matches ? { matches: step.matches } : {}) };
  if (step.type === "wait.delay") return { kind: "timer", secs: step.secs };
  if (step.type === "wait.any" || step.type === "wait.all") {
    const conditionIndex = Number(row.step_id.slice(step.id.length + 1).split(".")[0]);
    return step.conditions[conditionIndex];
  }
  return undefined;
};

/**
 * (a0): offer every unconsumed contact event newer than the boundary to the step's waiting rows, oldest
 * first. Each event is consumed at most once and each waiting row consumes at most one event. A single-condition
 * or wait.any step is done after one consumption; wait.all keeps scanning so that answers to several
 * conditions that all arrived before this advance are taken now, not one per advance.
 */
const consumeEventsSinceBoundary = async (tx: Tx, openWait: OpenWait, rows: RunStepRow[]): Promise<void> => {
  const { run, wait } = openWait;
  const boundary = await replyBoundary(tx, run);
  const events = await query<{ id: string; kind: string; payload: Record<string, unknown>; platform_ts: Date }>(
    tx,
    `select id, kind, payload, platform_ts from inbound_events
     where contact_id = $1 and platform_ts > $2 and consumed_by_run_id is null and kind in ('message.received', 'comment.created')
     order by platform_ts asc`,
    [run.contact_id, boundary],
  );
  const waitingRows = () => rows.filter(isWaiting);
  for (const event of events) {
    let consumed = false;
    for (const row of waitingRows()) {
      const condition = conditionOfRow(openWait.step, row);
      if (!condition) continue;
      const conditionMatch = matchCondition(condition, event, run.vars);
      if (!conditionMatch.matched) continue;
      if (!(await tryConsumeWaitRow(tx, row.id, { event_id: event.id, vars: conditionMatch.vars }))) continue;
      await markEventConsumedBy(tx, event, run.id);
      row.status = "done"; // local view: this row takes no second event
      consumed = true;
      break;
    }
    if (consumed && wait.waitsFor !== "all") break;
    if (waitingRows().length === 0) break;
  }
};

/** (b), timer rows: a waiting timer condition whose `started_at + delay` has passed is done, not expired. */
const completeDueTimerRows = async (tx: Tx, openWait: OpenWait, rows: readonly RunStepRow[], nowMs: number): Promise<void> => {
  if (openWait.wait.waitsFor === "any" && rows.some(isDone)) return; // first-wins: a condition already met closed the wait
  for (const row of rows.filter(isWaiting)) {
    const condition = conditionOfRow(openWait.step, row);
    if (condition?.kind === "timer" && row.started_at.getTime() + condition.secs * 1000 <= nowMs) await completeTimerRow(tx, row.id);
  }
};

/** (a): a done row → wait over (any: cancel siblings; all: still waiting unless every row is done). */
const takeDoneRow = async (tx: Tx, openWait: OpenWait, rows: readonly RunStepRow[]): Promise<RederiveOutcome | undefined> => {
  const { run, definition, step, wait } = openWait;
  const doneRows = rows.filter(isDone);
  if (doneRows.length === 0 || (wait.waitsFor === "all" && rows.some(isWaiting))) return undefined;
  // The condition met first wins (wait.any); declaration order breaks a tie.
  const firstDoneRow = [...doneRows].sort((a, b) => (a.finished_at?.getTime() ?? 0) - (b.finished_at?.getTime() ?? 0))[0]!;
  if (wait.waitsFor === "any") await cancelSiblingRows(tx, run.id, step.id);
  const vars = Object.assign({}, ...doneRows.map((r) => (r.output?.["vars"] as Record<string, unknown> | undefined) ?? {}));
  await saveCapturedAnswers(tx, openWait, doneRows);
  const targetStepId = branchTargetFor(step, firstDoneRow) ?? nextStepId(definition, step.id);
  return { kind: "wait_over", run: await moveRunOn(tx, run, targetStepId, vars) };
};

/**
 * A captured answer goes onto the contact in the transaction that ends the wait: the lead
 * exists exactly when the run has moved past the wait, and it outlives the run.
 */
const saveCapturedAnswers = async (tx: Tx, openWait: OpenWait, doneRows: readonly RunStepRow[]): Promise<void> => {
  const { run, step } = openWait;
  if (!run.contact_id) return;
  for (const row of doneRows) {
    const condition = conditionOfRow(step, row);
    if (condition?.kind !== "message" || !condition.extract?.save_to_contact) continue;
    const value = (row.output?.["vars"] as Record<string, unknown> | undefined)?.[condition.extract.var];
    if (typeof value === "string" && value !== "") await saveContactField(tx, { contactId: run.contact_id, key: condition.extract.var, value, runId: run.id });
  }
};

/** When the step's own timeout fires: the earliest row's start plus `timeout_secs`. */
const stepTimeoutAt = (rows: readonly RunStepRow[], wait: PlannedWait): Date =>
  new Date(Math.min(...rows.map((r) => r.started_at.getTime())) + wait.timeoutSecs * 1000);

/** (b): the step's own timeout → expire every waiting row, take on_timeout. */
const expireStepIfTimedOut = async (tx: Tx, openWait: OpenWait, rows: readonly RunStepRow[], nowMs: number): Promise<RederiveOutcome | undefined> => {
  const { run, step, wait } = openWait;
  if (stepTimeoutAt(rows, wait).getTime() > nowMs) return undefined;
  await expireWaitRows(tx, run.id, step.id);
  if (wait.onTimeout === "end") {
    await finaliseRun(tx, run, "completed", { timeout: step.id });
    return { kind: "wait_over", run: { ...run, status: "completed" } };
  }
  return { kind: "wait_over", run: await moveRunOn(tx, run, wait.onTimeout.goto) };
};

/**
 * (c): an unconsumed non-matching user message newer than the boundary → queue a reprompt, or at max:
 * after_max `end` finalises, `keep_waiting` leaves the message unconsumed (d). A reprompt is a side effect of
 * the wait, not a step: the run stays `waiting` with its deadline armed, and a reprompt still in the queue
 * answers every miss that arrives before it goes out, so a burst of misses costs one reprompt.
 * reprompts_queued lives in vars (design: count this step's run:step:reprompt:{n} outbox rows); same value, one read.
 */
const handleUnmatchedMessage = async (tx: Tx, openWait: OpenWait, rows: readonly RunStepRow[]): Promise<RederiveOutcome | undefined> => {
  const { run, step, wait } = openWait;
  if (!wait.reprompt || !run.contact_id) return undefined;
  const boundary = await replyBoundary(tx, run);
  const unmatchedMessages = await query<{ id: string; platform_ts: Date }>(
    tx,
    `select id, platform_ts from inbound_events where contact_id = $1 and platform_ts > $2 and consumed_by_run_id is null and kind = 'message.received'
     order by platform_ts asc`,
    [run.contact_id, boundary],
  );
  if (unmatchedMessages.length === 0) return undefined;
  const pendingReprompt = await queryOne(
    tx,
    `select 1 from outbox_actions where run_id = $1 and step_id = $2 and status in ('queued', 'sending') and ${IS_REPROMPT_ROW_SQL}`,
    [run.id, step.id],
  );
  if (pendingReprompt) {
    for (const event of unmatchedMessages) await markEventConsumedBy(tx, event, run.id);
    return undefined;
  }
  const repromptsSoFar = repromptsQueued(run, step.id);
  if (repromptsSoFar < wait.reprompt.max) {
    const repromptNumber = repromptsSoFar + 1;
    // One reprompt answers everything unanswered so far: every pending miss is consumed by it, so two
    // quick messages that both arrived before the reprompt went out count as one miss, not two.
    for (const event of unmatchedMessages) await markEventConsumedBy(tx, event, run.id);
    await query(
      tx,
      `insert into outbox_actions (id, run_id, step_id, attempt, social_account_id, queue_key, action_type, action_class, payload, idempotency_key)
       values ($1, $2, $3, $4, $5, $6, 'dm.send', 'dm', $7, $8)`,
      [newId(), run.id, step.id, attemptNumberOf(run, step.id), run.social_account_id, queueKeyForAccount(run.social_account_id), { text: wait.reprompt.text, reprompt: true, wait_deadline: stepTimeoutAt(rows, wait).toISOString() }, repromptIdempotencyKey(run.id, step.id, repromptNumber)],
    );
    await registerWork(tx, queueKeyForAccount(run.social_account_id), outboxQueueName("dm"), new Date());
    await query(tx, `update runs set vars = $2 where id = $1`, [run.id, withRepromptsQueued(run.vars, step.id, repromptNumber)]);
    return undefined; // keep waiting: the answer, not the reprompt, moves the run on
  }
  if (wait.reprompt.afterMax === "end") {
    await markEventConsumedBy(tx, unmatchedMessages[0]!, run.id);
    await expireWaitRows(tx, run.id, step.id, "after_max");
    await finaliseRun(tx, run, "completed", { after_max: step.id });
    return { kind: "wait_over", run: { ...run, status: "completed" } };
  }
  return undefined; // keep_waiting → (d)
};

const branchTargetFor = (step: Step, row: RunStepRow): string | undefined => {
  if (step.type !== "wait.any" || !step.branches) return undefined;
  const kind = (row.input?.["condition"] as { kind?: string } | undefined)?.kind;
  return kind ? step.branches[kind] : undefined;
};

/** next_deadline(step): the earliest of started_at + timeout and each waiting timer row's started_at + delay. */
export const nextDeadline = (rows: readonly RunStepRow[], wait: PlannedWait, stepId: string): Date => {
  const startedAtMs = Math.min(...rows.map((r) => r.started_at.getTime()));
  let deadlineMs = startedAtMs + wait.timeoutSecs * 1000;
  for (const row of rows) {
    if (row.status !== "waiting") continue;
    const condition = wait.rowSpecs.find((spec) => stepId + spec.suffix === row.step_id)?.condition;
    if (condition?.kind === "timer") deadlineMs = Math.min(deadlineMs, row.started_at.getTime() + condition.secs * 1000);
  }
  return new Date(deadlineMs);
};

/**
 * Time boundary for "this message counts as a reply": finished_at − 60 s of
 * the run's latest done DM step (not a reprompt: a reprompt sent late, after a
 * pause, must not push the boundary past an answer the user already gave),
 * but never earlier than the trigger event's platform_ts, which is the boundary
 * before any DM went out: a message written before the comment answers nothing.
 */
export const replyBoundary = async (tx: Tx, run: RunRow): Promise<Date> => {
  const latestDm = await queryOne<{ finished_at: Date }>(
    tx,
    `select finished_at from outbox_actions where run_id = $1 and action_type in ('dm.send', 'dm.private_reply') and status = 'done'
       and ${IS_NOT_REPROMPT_ROW_SQL}
     order by finished_at desc limit 1`,
    [run.id],
  );
  const triggerEvent = await queryOne<{ platform_ts: Date }>(tx, `select platform_ts from inbound_events where id = $1`, [run.trigger_event_id]);
  // A message counts if it is not older than the trigger: comments carry whole seconds, so a reply in the same
  // second as the trigger is a reply (the trigger itself is already consumed). Hence one millisecond before it.
  const notBefore = triggerEvent ? triggerEvent.platform_ts.getTime() - 1 : 0;
  // The 60 s grace covers a send recorded late; it never reaches back before the event that started the run.
  return new Date(latestDm ? Math.max(notBefore, latestDm.finished_at.getTime() - 60_000) : notBefore);
};
