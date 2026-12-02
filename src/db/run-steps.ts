import type { WaitRowSpec } from "../automation/plan.js";
import { newId } from "../automation/ids.js";
import { query, queryOne, type Tx } from "./pool.js";
import type { RunStepRow } from "./rows.js";

/**
 * The rows of a wait: `run_steps` in `waiting` ARE the open waits,
 * and the events they consume. One named function per statement; every
 * write's `status = 'waiting'` predicate is the invariant (a row consumed or
 * expired concurrently is left alone).
 */

export const waitingRowsOfRun = async (tx: Tx, runId: string): Promise<RunStepRow[]> =>
  query<RunStepRow>(tx, `select * from run_steps where run_id = $1 and status = 'waiting' order by step_id`, [runId]);

/** The step's own row and its `{step}.{NN}.{kind}` condition rows, latest attempt. starts_with, not LIKE: `_`/`%` in a step id are literal. */
export const rowsOfStep = async (tx: Tx, runId: string, stepId: string): Promise<RunStepRow[]> =>
  query<RunStepRow>(tx, `select * from run_steps where run_id = $1 and (step_id = $2 or starts_with(step_id, $2 || '.')) and attempt = (select max(attempt) from run_steps where run_id = $1 and (step_id = $2 or starts_with(step_id, $2 || '.'))) order by step_id`, [runId, stepId]);

/**
 * Is the run still waiting on this step, before `deadline`? A reprompt is wanted only while its wait is open;
 * the sender asks right before the call (locking the run row for share, so the run cannot leave the wait
 * between the answer and the call) and withdraws the reprompt otherwise.
 */
export const isWaitStillOpen = async (tx: Tx, runId: string, stepId: string, deadline: Date | null): Promise<boolean> =>
  Boolean(await queryOne(
    tx,
    `select 1 from runs r
     where r.id = $1 and r.status = 'waiting' and r.current_step_id = $2
       and ($3::timestamptz is null or now() < $3)
       and exists (select 1 from run_steps s where s.run_id = r.id and s.status = 'waiting' and (s.step_id = $2 or starts_with(s.step_id, $2 || '.')))
     for share of r`,
    [runId, stepId, deadline],
  ));

/** A fresh wait: one `waiting` row per condition, `{step}{suffix}` (plan.ts: the suffix orders rows in declaration order). */
export const insertWaitRows = async (tx: Tx, runId: string, stepId: string, attempt: number, rowSpecs: ReadonlyArray<WaitRowSpec>): Promise<void> => {
  for (const spec of rowSpecs) {
    await query(
      tx,
      `insert into run_steps (id, run_id, step_id, attempt, status, input) values ($1, $2, $3, $4, 'waiting', $5)`,
      [newId(), runId, stepId + spec.suffix, attempt, { condition: spec.condition }],
    );
  }
};

/** An event satisfied this row: `done` with the event and the extracted vars. False when it was consumed or expired concurrently. */
export const tryConsumeWaitRow = async (tx: Tx, rowId: string, output: { event_id: string; vars: Record<string, unknown> }): Promise<boolean> =>
  (await queryOne<{ id: string }>(tx, `update run_steps set status = 'done', finished_at = now(), output = $2 where id = $1 and status = 'waiting' returning id`, [rowId, output])) !== undefined;

/** A timer row at its deadline: reaching it is success (docs/worker.md, re-derivation (b)), not a timeout. */
export const completeTimerRow = async (tx: Tx, rowId: string): Promise<void> => {
  await query(tx, `update run_steps set status = 'done', finished_at = now(), output = '{"timer": true}' where id = $1 and status = 'waiting'`, [rowId]);
};

/** The step timed out (or hit after_max, recorded in `error_class` as `after_max`): every waiting row of the step expires. */
export const expireWaitRows = async (tx: Tx, runId: string, stepId: string, errorCode?: "after_max"): Promise<void> => {
  if (errorCode) {
    await query(tx, `update run_steps set status = 'expired', finished_at = now(), error_class = 'after_max' where run_id = $1 and status = 'waiting' and (step_id = $2 or starts_with(step_id, $2 || '.'))`, [runId, stepId]);
  } else {
    await query(tx, `update run_steps set status = 'expired', finished_at = now() where run_id = $1 and status = 'waiting' and (step_id = $2 or starts_with(step_id, $2 || '.'))`, [runId, stepId]);
  }
};

/** wait.any: one condition won, the step's other condition rows are cancelled. */
export const cancelSiblingRows = async (tx: Tx, runId: string, stepId: string): Promise<void> => {
  await query(tx, `update run_steps set status = 'cancelled', finished_at = now() where run_id = $1 and status = 'waiting' and starts_with(step_id, $2 || '.')`, [runId, stepId]);
};

/**
 * The run took this event (a consumed wait, a reprompt's miss, a trigger).
 * An event is consumed at most once: false when another run already took it.
 */
export const markEventConsumedBy = async (tx: Tx, event: { id: string }, runId: string): Promise<boolean> =>
  (await queryOne(tx, `update inbound_events set consumed_by_run_id = $2 where id = $1 and consumed_by_run_id is null returning id`, [event.id, runId])) !== undefined;
