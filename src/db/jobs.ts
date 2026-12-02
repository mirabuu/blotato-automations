import { newId, queueKeyForAccount } from "../automation/ids.js";
import { query, queryOne, type Tx } from "./pool.js";
import { registerWork, decrementPending } from "./queues.js";

/**
 * scheduleAdvance(run, dueBy): the single way to schedule the advancer for a run. It upserts the run's one
 * pending `advance` job due no later than `dueBy`: now, after something happened to the run (an event taken,
 * a verdict, a cancel, a resume, the sweep), or a wait's deadline, which makes that job the wait's timer.
 * An earlier due time already pending is kept (least), so scheduling never delays an advance.
 *
 * Invariant: a run in `waiting` always has exactly one unleased `advance` job, at
 * next_deadline(step), and its key's next_due_at is never later than that job's run_at. The pending counter
 * is bumped only when a row was inserted.
 *
 * Callers: matcher (event consumed, deferred for a reprompt, a new run's first advance), sender verdicts,
 * advancer (yield after 20 steps, arm a wait's deadline), cancel, re-auth resume, UI retry, stuck-run sweep.
 */
export const scheduleAdvance = async (tx: Tx, run: { id: string; social_account_id: string }, dueBy: Date): Promise<void> => {
  const queueKey = queueKeyForAccount(run.social_account_id);
  const job = await queryOne<{ inserted: boolean; run_at: Date }>(
    tx,
    `insert into jobs (id, kind, queue_key, run_id, run_at) values ($1, 'advance', $2, $3, $4)
     on conflict (kind, run_id) where lease_until is null
       do update set run_at = least(jobs.run_at, excluded.run_at)
     returning (xmax = 0) as inserted, run_at`,
    [newId(), queueKey, run.id, dueBy],
  );
  // `job` is always defined (DO UPDATE returns the row); the fallbacks only satisfy the type.
  await registerWork(tx, queueKey, "jobs", job?.run_at ?? dueBy, job?.inserted ? 1 : 0);
};

/** Ingress: enqueue a `match` job for a freshly inserted event. */
export const enqueueMatchJob = async (tx: Tx, queueKey: string, eventId: string): Promise<void> => {
  await query(tx, `insert into jobs (id, kind, queue_key, event_id, run_at) values ($1, 'match', $2, $3, now())`, [
    newId(),
    queueKey,
    eventId,
  ]);
  await registerWork(tx, queueKey, "jobs", new Date(), 1);
};

/**
 * Delete every job of a run (finaliseRun: every end of a run, cancel and restart included), giving each one's
 * pending_count unit back. The job being processed right now is among them:
 * the worker's own delete then finds nothing and does not decrement again.
 * Approximate either way; recount repairs drift.
 */
export const deleteRunJobs = async (tx: Tx, runId: string): Promise<number> => {
  const deleted = await query<{ queue_key: string }>(tx, `delete from jobs where run_id = $1 returning queue_key`, [runId]);
  for (const j of deleted) await decrementPending(tx, j.queue_key, "jobs");
  return deleted.length;
};
