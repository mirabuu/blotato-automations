import { newId } from "../automation/ids.js";
import { query, queryOne, type Tx } from "../db/pool.js";
import type { RunRow, RunStatus, RunStepRow } from "../db/rows.js";
import { IS_BLOCKING_ROW_SQL, IS_REPROMPT_ROW_SQL, decrementPending, outboxQueueName } from "../db/queues.js";
import { deleteRunJobs } from "../db/jobs.js";
import type { ActionClass } from "../automation/actions.js";

/**
 * Run lifecycle: status moves, the step timeline, finalisation,
 * and the typed accessors for the per-run bookkeeping kept in `runs.vars`
 * under `__` keys — the only place that knows those keys.
 */
export const ACTIVE_STATUSES: readonly RunStatus[] = ["running", "awaiting_action", "waiting", "paused_account", "needs_attention"];
/** Runs a dead-lettered job or outbox row may move to `needs_attention`: active, and not already there (the first record stays). */
export const DEAD_LETTERABLE_STATUSES: readonly RunStatus[] = ["running", "awaiting_action", "waiting", "paused_account"];
export const isTerminalStatus = (status: RunStatus): boolean => status === "completed" || status === "cancelled" || status === "failed";

// ---------------------------------------------------------------------------
// Bookkeeping in runs.vars
// ---------------------------------------------------------------------------
type Vars = Record<string, unknown>;
const ATTEMPT_KEY = "__attempt";                   // { [stepId]: attempt }: allocated by the UI retry
const REPROMPTS_KEY = "__reprompts";               // { [stepId]: n }: this step's run:step:reprompt:{n} rows, one read
const PRIVATE_REPLY_USED_KEY = "__private_reply_used"; // the one private reply of a comment context has gone out

const counterOf = (vars: Vars, key: string, stepId: string): number | undefined => {
  const counters = vars[key] as Record<string, number> | undefined;
  return counters && Object.hasOwn(counters, stepId) ? counters[stepId] : undefined;
};
const withCounter = (vars: Vars, key: string, stepId: string, count: number): Vars => ({ ...vars, [key]: { ...((vars[key] as object) ?? {}), [stepId]: count } });

export const attemptNumberOf = (run: Pick<RunRow, "vars">, stepId: string): number => Number(counterOf(run.vars, ATTEMPT_KEY, stepId) ?? 1);
export const withAttemptNumber = (vars: Vars, stepId: string, attempt: number): Vars => withCounter(vars, ATTEMPT_KEY, stepId, attempt);
/** This step's reprompt rows ever queued: sent, pending, dead or withdrawn. `max` caps this, so a broken send path cannot reprompt forever. */
export const repromptsQueued = (run: Pick<RunRow, "vars">, stepId: string): number => Number(counterOf(run.vars, REPROMPTS_KEY, stepId) ?? 0);
export const withRepromptsQueued = (vars: Vars, stepId: string, count: number): Vars => withCounter(vars, REPROMPTS_KEY, stepId, count);
export const privateReplyUsed = (vars: Vars): boolean => Boolean(vars[PRIVATE_REPLY_USED_KEY]);
export const withPrivateReplyUsed = (vars: Vars = {}): Vars => ({ ...vars, [PRIVATE_REPLY_USED_KEY]: true });

// ---------------------------------------------------------------------------
// Status and position
// ---------------------------------------------------------------------------
export const setRunStatus = async (tx: Tx, run: RunRow, status: RunStatus, error?: Record<string, unknown>): Promise<RunRow> =>
  (await queryOne<RunRow>(tx, `update runs set status = $2, error = coalesce($3, error) where id = $1 returning *`, [run.id, status, error ?? null]))!;

/** Move the run on, merging vars: to `toStepId`, or off the end when it is undefined, which completes the run. */
export const moveRunOn = async (tx: Tx, run: RunRow, toStepId: string | undefined, varsUpdate?: Record<string, unknown>): Promise<RunRow> => {
  const mergedVars = { ...run.vars, ...(varsUpdate ?? {}) };
  await withdrawQueuedReprompts(tx, run); // a reprompt belongs to the wait being left: it must not go out after it
  if (!toStepId) {
    await query(tx, `update runs set vars = $2 where id = $1`, [run.id, mergedVars]);
    await finaliseRun(tx, run, "completed");
    return { ...run, vars: mergedVars, status: "completed" };
  }
  return (await queryOne<RunRow>(tx, `update runs set current_step_id = $2, vars = $3, status = 'running' where id = $1 returning *`, [run.id, toStepId, mergedVars]))!;
};

/**
 * Cancel this run's reprompts still `queued`: the wait they belong to was answered or is over.
 * Bumps the token like any cancel, so a sender that leased the row meanwhile finds it gone. A reprompt
 * already `sending` cannot be un-sent and is left to finish.
 */
export const withdrawQueuedReprompts = async (tx: Tx, run: Pick<RunRow, "id">): Promise<void> => {
  const withdrawn = await query<{ queue_key: string; action_class: ActionClass }>(
    tx,
    `update outbox_actions set status = 'cancelled', finished_at = now(), attempts = attempts + 1
     where run_id = $1 and status = 'queued' and ${IS_REPROMPT_ROW_SQL}
     returning queue_key, action_class`,
    [run.id],
  );
  for (const row of withdrawn) await decrementPending(tx, row.queue_key, outboxQueueName(row.action_class));
};

/** The step timeline: close the (step, attempt)'s `running` row, else write one row for it. */
export const recordStepStatus = async (
  tx: Tx, run: RunRow, stepId: string, status: RunStepRow["status"], output: Record<string, unknown> | null = null, finishedAt: Date | null = null, errorCode?: string,
): Promise<void> => {
  const attempt = attemptNumberOf(run, stepId);
  const runningRow = await queryOne<{ id: string }>(tx, `select id from run_steps where run_id = $1 and step_id = $2 and attempt = $3 and status = 'running'`, [run.id, stepId, attempt]);
  if (runningRow) {
    await query(tx, `update run_steps set status = $2, output = coalesce($3, output), finished_at = coalesce($4, now()), error_class = $5 where id = $1`, [runningRow.id, status, output, finishedAt, errorCode ?? null]);
  } else {
    // One timeline row per (step, attempt): a duplicate advance that revisits a closed step adds nothing.
    await query(
      tx,
      `insert into run_steps (id, run_id, step_id, attempt, status, output, finished_at, error_class)
       select $1, $2, $3, $4, $5, $6, $7, $8
       where not exists (select 1 from run_steps where run_id = $2 and step_id = $3 and attempt = $4)`,
      [newId(), run.id, stepId, attempt, status, output, status === "running" ? null : (finishedAt ?? new Date()), errorCode ?? null],
    );
  }
};

/**
 * The contact is no longer the bot's to talk to (a person answered them from the inbox): cancel every active run
 * of theirs, whatever the automation. Under the contact lock; returns the runs cancelled.
 */
export const cancelActiveRunsOfContact = async (tx: Tx, contactId: string, cancelledBy: "human_takeover"): Promise<string[]> => {
  const runs = await query<RunRow>(tx, `select * from runs where contact_id = $1 and status = any($2) order by id for update`, [contactId, ACTIVE_STATUSES]);
  for (const run of runs) await finaliseRun(tx, run, "cancelled", { cancelled_by: cancelledBy });
  return runs.map((run) => run.id);
};

/**
 * Finalise a run: cancel its waiting and running step rows and its queued outbox rows, delete its jobs. Shared by cancel, restart
 * and the normal end of a run. Each cancelled row and deleted job gives back its pending_count unit; the
 * counts are approximate by design and the recount after an empty phase B repairs any drift (a row claimed
 * under a live lease, say).
 */
export const finaliseRun = async (tx: Tx, run: RunRow, status: "cancelled" | "completed" | "failed", endDetail?: Record<string, unknown>): Promise<void> => {
  await query(tx, `update runs set status = $2, finished_at = now(), error = coalesce($3, error) where id = $1`, [run.id, status, endDetail ?? null]);
  await query(tx, `update run_steps set status = 'cancelled', finished_at = now() where run_id = $1 and status in ('waiting', 'running')`, [run.id]);
  // A cancel takes the fencing token (attempts + 1) like a claim does: a sender that holds the row under a lease
  // and finishes late updates zero rows, so `cancelled` is never overwritten.
  // A run that ends on its own keeps its queued non-blocking rows (a public reply goes out though the funnel is
  // over); a cancel takes them too.
  const cancelledRows = await query<{ queue_key: string; action_class: ActionClass }>(
    tx,
    `update outbox_actions set status = 'cancelled', finished_at = now(), attempts = attempts + 1
     where run_id = $1 and status = 'queued' and ($2 = 'cancelled' or ${IS_BLOCKING_ROW_SQL})
     returning queue_key, action_class`,
    [run.id, status],
  );
  for (const row of cancelledRows) await decrementPending(tx, row.queue_key, outboxQueueName(row.action_class));
  await deleteRunJobs(tx, run.id);
};
