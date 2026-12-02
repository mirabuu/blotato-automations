// Invariants every engine test should leave true, checked after each test by the setup file.
import { query, type Db } from "../../src/db/pool.js";

let counterDriftAllowed = false;

/** For a test that leaves `account_queues` counters wrong on purpose (an under-count the sweep repairs, say). */
export const allowCounterDrift = (): void => { counterDriftAllowed = true; };
export const resetCounterCheck = (): void => { counterDriftAllowed = false; };
export const counterCheckWanted = (): boolean => !counterDriftAllowed;

/**
 * Every `account_queues.pending_count` equals the live rows it counts: all jobs of the key for `jobs`, the
 * `queued`/`sending` rows of the key and class for an outbox queue. Counters are approximate by design while
 * work is in flight; at rest, after a test, they must be exact or something decremented twice or never.
 */
export const expectCountersExact = async (db: Db): Promise<void> => {
  const drift = await query<{ queue_key: string; queue: string; pending_count: number; live: number }>(
    db,
    `select aq.queue_key, aq.queue, aq.pending_count,
            case when aq.queue = 'jobs'
                 then (select count(*)::int from jobs j where j.queue_key = aq.queue_key)
                 else (select count(*)::int from outbox_actions o
                       where o.queue_key = aq.queue_key and o.action_class = substr(aq.queue, length('outbox:') + 1)
                         and o.status in ('queued', 'sending'))
            end as live
     from account_queues aq`,
  );
  const wrong = drift.filter((d) => d.pending_count !== d.live);
  if (wrong.length > 0) throw new Error(`account_queues counters drifted: ${JSON.stringify(wrong)}`);
};
