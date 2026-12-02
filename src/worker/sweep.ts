import type { AdapterLookup } from "../adapters/types.js";
import { withTx, query, type Db, type Tx } from "../db/pool.js";
import { IS_BLOCKING_ROW_SQL, IS_NOT_REPROMPT_ROW_SQL, claimRowsToReconcile, recountUndercountedQueues } from "../db/queues.js";
import { scheduleAdvance } from "../db/jobs.js";
import type { Logger } from "../log.js";
import { reconcileRow } from "../sender/sender.js";

/**
 * Stuck-run sweep (every minute): a safety net that should never fire.
 * - awaiting_action runs with no live outbox row (queued/sending) and no job → reschedule
 * - waiting runs with no pending advance job → reschedule (restores the one-advance-job invariant of db/jobs.ts)
 * - account_queues rows at pending_count 0 that still hold a claimable row → recount
 *   (phase A never picks them, so the empty-phase-B recount cannot self-heal them)
 * - `sending` rows whose lease ran out (a worker crashed mid-call) → take the token,
 *   reconcile once: found → done, absent → requeued, unavailable → dead (sender.ts)
 * Takes no scope, runs or run_steps lock; its writes are tail-of-order.
 */
export const sweepStuckRuns = async (db: Db, log: Logger, adapterLookup: AdapterLookup): Promise<{ rescheduled: number; recounted: number; reconciled: number }> => {
  const rescheduled = await withTx(db, async (tx) => {
    const runsToReschedule = await query<{ id: string; social_account_id: string; status: string }>(
      tx,
      `select r.id, r.social_account_id, r.status from runs r
       where r.status in ('awaiting_action', 'waiting')
         and not exists (select 1 from jobs j where j.run_id = r.id)
         and (r.status = 'waiting' or not exists (
               select 1 from outbox_actions o where o.run_id = r.id and o.status in ('queued', 'sending')
                 and ${IS_NOT_REPROMPT_ROW_SQL} and ${IS_BLOCKING_ROW_SQL}))
         and r.started_at < now() - interval '2 minutes'
       limit 500`,
    );
    for (const run of runsToReschedule) await scheduleAdvance(tx, run, new Date());
    if (runsToReschedule.length > 0) log.error({ runs: runsToReschedule.map((r) => r.id) }, "stuck-run sweep rescheduled runs (should never fire)");
    return runsToReschedule.length;
  });
  // Recounts take account_queues row locks; keep them out of the sweep's transaction so a sender
  // finishing at the same time (outbox → class row → jobs row) cannot deadlock with a long sweep.
  const recounted = await withTx(db, (tx) => recountUndercountedQueues(tx));
  if (recounted > 0) log.error({ recounted }, "stuck-run sweep recounted under-counted queues (should never fire)");
  // Abandoned `sending` rows: the token is taken in one short transaction (SKIP LOCKED: two sweeps share the
  // work), then each row is reconciled against the platform outside any transaction, like a send.
  const rowsToReconcile = await withTx(db, (tx) => claimRowsToReconcile(tx, 100));
  for (const row of rowsToReconcile) {
    const outcome = await reconcileRow(db, row, { adapterLookup: adapterLookup, log });
    log.error({ action: row.id, run: row.run_id, outcome }, "stuck-run sweep reconciled an abandoned sending row (should never fire)");
  }
  return { rescheduled, recounted, reconciled: rowsToReconcile.length };
};

/**
 * Give back the batch slots of workers that died mid-batch: run every few seconds by every worker (a slot pinned
 * until the minute sweep stopped a busy account for that long). Returns how many queues it lowered.
 */
export const releaseDeadWorkerSlots = async (db: Db, log: Logger): Promise<number> => {
  const lowered = await withTx(db, (tx) => releaseSlotsOfDeadWorkers(tx));
  if (lowered > 0) log.warn({ queues: lowered }, "freed batch slots held by workers with no live lease (a crashed worker)");
  return lowered;
};

/**
 * A batch in flight holds leases on its rows until it finishes; a worker that died holds none once they expire.
 * So `in_flight` is at most the number of distinct workers with a live lease on the key's rows of that queue
 * (jobs; outbox rows of the class, the sweep's own leases aside). Only ever lowered: a batch between its claim and
 * its first lease does not exist (phase A and B share a transaction), and a lowered count is approximate at worst.
 */
const releaseSlotsOfDeadWorkers = async (tx: Tx): Promise<number> =>
  (await query(
    tx,
    `with live as (
       select queue_key, 'jobs' as queue, count(distinct lease_owner)::int as workers
       from jobs where lease_until > now() group by queue_key
       union all
       select queue_key, 'outbox:' || action_class, count(distinct lease_owner)::int
       from outbox_actions where lease_until > now() and lease_owner <> 'sweep' and status in ('queued', 'sending') group by queue_key, action_class)
     update account_queues aq set in_flight = coalesce(live.workers, 0)
     from account_queues current_row left join live on live.queue_key = current_row.queue_key and live.queue = current_row.queue
     where aq.queue_key = current_row.queue_key and aq.queue = current_row.queue and aq.in_flight > coalesce(live.workers, 0)
     returning aq.queue_key`,
  )).length;
