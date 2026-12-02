/**
 * The jobs queue: how one batch of `match` / `advance` jobs is processed.
 *
 * A job is a pointer, not an instruction: "look at event E" or "look at run R".
 * The matcher and the advancer re-derive what to do from the tables, so running
 * a job twice is harmless. That is what makes the simple
 * lease-and-retry model below safe.
 */
import { withTx, query, queryOne, type Db, type Tx } from "../db/pool.js";
import { claimJobs, claimAccountTurn, decrementPending, recountAccountQueue, releaseAccountTurn, renewLeases } from "../db/queues.js";
import type { JobRow } from "../db/rows.js";
import type { Logger } from "../log.js";
import { advanceRun } from "../advancer/advancer.js";
import { matchEvent } from "../matcher/matcher.js";
import type { AutomationCache } from "../matcher/automation-cache.js";
import { DEAD_LETTERABLE_STATUSES } from "../advancer/runs.js";

/**
 * How many jobs one batch takes. Small enough that a busy account's batch ends (and the rotation moves on) within
 * tens of milliseconds, large enough that one claim pays for several jobs. Outbox batches are 2.
 */
export const JOB_BATCH_SIZE = 10;
/** How many batches one account may have in flight at once across all workers. */
export const MAX_BATCHES_PER_ACCOUNT = 2;
/** A job claimed this many times that throws on the last claim is a bug, not something to retry. (`attempts` counts claims.) */
export const MAX_JOB_ATTEMPTS = 5;
/** How long a claimed job is ours. Renewed before a job once a third of it has passed since the claim or the last renewal. */
export const JOB_LEASE_SECS = 30;

export type JobBatch = { queueKey: string; jobs: JobRow[] };

/**
 * Process one batch of the jobs queue.
 * Returns how many jobs were claimed; 0 means no account had a due job.
 */
export const runNextJobBatch = async (
  db: Db,
  automationCache: AutomationCache,
  workerId: string,
  log: Logger,
  leaseSecs = JOB_LEASE_SECS,
  renewAfterMs = (leaseSecs * 1000) / 3,
): Promise<number> => {
  const batch = await claimJobBatch(db, workerId, leaseSecs, log);
  return batch ? runClaimedJobBatch(db, batch, automationCache, log, leaseSecs, renewAfterMs) : 0;
};

/** Run a claimed batch job by job, then end the account's turn. Returns how many jobs the batch held. */
export const runClaimedJobBatch = async (
  db: Db,
  batch: JobBatch,
  automationCache: AutomationCache,
  log: Logger,
  leaseSecs = JOB_LEASE_SECS,
  renewAfterMs = (leaseSecs * 1000) / 3,
): Promise<number> => {
  try {
    let renewedAt = Date.now(); // the claim set the leases
    for (let i = 0; i < batch.jobs.length; i++) {
      const job = batch.jobs[i]!;
      const remaining = batch.jobs.slice(i);

      // Renew the leases of everything we have not run yet once a third of the lease has passed, so a slow batch
      // never expires its tail (a renewal per job would double the transactions of a fast one). If this job is no
      // longer ours (its lease expired, another worker re-claimed it, or a finalise deleted it), skip it; a job a
      // finalise deleted between renewals is harmless to run, since the advancer finds the run over.
      if (Date.now() - renewedAt >= renewAfterMs) {
        const stillOurIds = await withTx(db, (tx) => renewLeases(tx, "jobs", remaining, leaseSecs));
        renewedAt = Date.now();
        if (!stillOurIds.includes(job.id)) {
          log.warn({ job: job.id }, "job no longer ours (lease expired, re-claimed or deleted); skipped");
          continue;
        }
      }

      try {
        await runJob(db, batch.queueKey, job, automationCache, log);
      } catch (error) {
        if (job.attempts >= MAX_JOB_ATTEMPTS) {
          log.error({ job: job.id, attempts: job.attempts, err: String(error) }, "job failed on its last allowed claim; dead-lettered (run → needs_attention, job deleted)");
          await deadLetterJob(db, batch.queueKey, job, error);
        } else {
          log.error({ job: job.id, attempts: job.attempts, err: String(error) }, "job failed; it will be retried when the lease expires");
        }
      }
    }
  } finally {
    await withTx(db, async (tx) => {
      await releaseAccountTurn(tx, batch.queueKey, "jobs");
      // A partial batch took every due job the account had: set its next due time from what is left (timers,
      // jobs this batch created) now, instead of letting the next phase A find out with an empty turn.
      if (batch.jobs.length < JOB_BATCH_SIZE) await recountAccountQueue(tx, batch.queueKey, "jobs");
    });
  }
  return batch.jobs.length;
};

/**
 * Claim a batch for one account:
 *   phase A: whose turn it is — the least-recently-served account that has due jobs and a free batch slot;
 *   phase B: lease up to JOB_BATCH_SIZE of its jobs, which also takes their fencing tokens.
 * Phase B returning nothing means the account's counters drifted: fix them and end the turn.
 * Phase B returning a partial batch means we took every due job the account had: recount now, so its next
 * due time moves past our leases and a second worker does not pick the account only to find nothing.
 */
export const claimJobBatch = async (db: Db, workerId: string, leaseSecs: number, log: Logger): Promise<JobBatch | undefined> =>
  withTx(db, async (tx) => {
    const queueKey = await claimAccountTurn(tx, "jobs", MAX_BATCHES_PER_ACCOUNT);
    if (!queueKey) return undefined;

    const jobs = await claimJobs(tx, queueKey, JOB_BATCH_SIZE, workerId, leaseSecs);
    log.debug({ metric: jobs.length === 0 ? "empty_turn" : "turn", queue: "jobs", claimed: jobs.length }, "account turn");
    if (jobs.length === 0) {
      await recountAccountQueue(tx, queueKey, "jobs");
      await releaseAccountTurn(tx, queueKey, "jobs");
      return undefined;
    }
    if (jobs.length < JOB_BATCH_SIZE) await recountAccountQueue(tx, queueKey, "jobs");
    return { queueKey, jobs };
  });

/** Run one job in its own transaction, then delete it. */
const runJob = async (db: Db, queueKey: string, job: JobRow, automationCache: AutomationCache, log: Logger): Promise<void> =>
  withTx(db, async (tx) => {
    if (job.kind === "match" && job.event_id) {
      const matchOutcome = await matchEvent(tx, job.event_id, automationCache);
      log.info({ job: job.id, event: job.event_id, outcome: matchOutcome }, "match");
    }
    if (job.kind === "advance" && job.run_id) {
      const advanceOutcome = await advanceRun(tx, job.run_id);
      log.info({ job: job.id, run: job.run_id, outcome: advanceOutcome }, "advance");
    }
    await deleteJobIfOurs(tx, queueKey, job);
  });

/**
 * Delete the job, but only if its fencing token is still ours. Someone else
 * may have deleted it already (a cancel, or a worker that re-claimed it after
 * our lease expired); whoever deletes it is the one who decrements the counter.
 */
const deleteJobIfOurs = async (tx: Tx, queueKey: string, job: JobRow): Promise<void> => {
  const deleted = await queryOne(tx, `delete from jobs where id = $1 and attempts = $2 returning id`, [job.id, job.attempts]);
  if (deleted) await decrementPending(tx, queueKey, "jobs");
};

/**
 * A poison job (claimed MAX_JOB_ATTEMPTS times and threw on the last): stop retrying. An `advance` job's run goes to
 * `needs_attention` with the error, which is the record for a human and keeps the sweep away; the job is deleted.
 * Same run statuses as deadLetterRow: a run already in `needs_attention` keeps its first record.
 */
const deadLetterJob = async (db: Db, queueKey: string, job: JobRow, error: unknown): Promise<void> =>
  withTx(db, async (tx) => {
    if (job.run_id) {
      await query(
        tx,
        `update runs set status = 'needs_attention', error = $2 where id = $1 and status = any($3)`,
        [job.run_id, { error_class: "bug", job: job.id, detail: String(error) }, DEAD_LETTERABLE_STATUSES],
      );
    }
    await deleteJobIfOurs(tx, queueKey, job);
  });
