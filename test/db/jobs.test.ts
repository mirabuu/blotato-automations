// Scheduling: a run's one pending advance (scheduleAdvance), an event's match job, and the delete at a run's end.
// Each keeps the jobs counter exact, which the setup file checks after every test.
import { describe, expect, it } from "vitest";
import { deleteRunJobs, enqueueMatchJob, scheduleAdvance } from "../../src/db/jobs.js";
import { query, withTx } from "../../src/db/pool.js";
import { testDb } from "../support/db.js";
import { accountQueueRow, insertRun, secsFromNowMs } from "../support/rows.js";

const db = testDb();
const advanceJobs = (runId: string) => query<{ run_at: Date; lease_until: Date | null }>(db, `select run_at, lease_until from jobs where run_id = $1 order by run_at`, [runId]);
const schedule = (run: { id: string; social_account_id: string }, secs: number) => withTx(db, (tx) => scheduleAdvance(tx, run, new Date(secsFromNowMs(secs))));

describe("scheduleAdvance", () => {
  it("inserts the run's advance at the due time and counts it", async () => {
    const run = await insertRun(db);
    await schedule(run, 60);
    const [job] = await advanceJobs(run.id);
    expect(Math.abs(job!.run_at.getTime() - secsFromNowMs(60))).toBeLessThan(2000);
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 1, next_due_at: job!.run_at });
  });

  it("keeps one pending advance per run: a later time is ignored, an earlier one pulls it forward, the count stays 1", async () => {
    const run = await insertRun(db);
    await schedule(run, 600);
    await schedule(run, 3600);
    expect(await advanceJobs(run.id)).toHaveLength(1);
    expect(Math.abs((await advanceJobs(run.id))[0]!.run_at.getTime() - secsFromNowMs(600))).toBeLessThan(2000);
    await schedule(run, 0);
    const [job] = await advanceJobs(run.id);
    expect(Math.abs(job!.run_at.getTime() - Date.now())).toBeLessThan(2000);
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 1, next_due_at: job!.run_at });
  });

  it("adds a second advance while the first is leased: the one being processed may already have read the run", async () => {
    const run = await insertRun(db);
    await schedule(run, 0);
    await query(db, `update jobs set lease_owner = 'w', lease_until = now() + interval '30 seconds', attempts = 1 where run_id = $1`, [run.id]);
    await schedule(run, 0);
    expect((await advanceJobs(run.id)).map((j) => j.lease_until === null)).toEqual(expect.arrayContaining([true, false]));
    expect((await accountQueueRow(db, "jobs"))!.pending_count).toBe(2);
  });
});

describe("enqueueMatchJob", () => {
  it("adds a match job due now and counts it", async () => {
    await withTx(db, (tx) => enqueueMatchJob(tx, "acct:acct_1", "ev_1"));
    expect(await query(db, `select kind, event_id, run_id from jobs`)).toEqual([{ kind: "match", event_id: "ev_1", run_id: null }]);
    expect((await accountQueueRow(db, "jobs"))!.pending_count).toBe(1);
  });
});

describe("deleteRunJobs", () => {
  it("deletes every job of the run, giving back each unit, and leaves other runs' jobs", async () => {
    const run = await insertRun(db);
    const other = await insertRun(db);
    await schedule(run, 0);
    await query(db, `update jobs set lease_until = now() + interval '30 seconds' where run_id = $1`, [run.id]);
    await schedule(run, 0);
    await schedule(other, 0);
    expect(await withTx(db, (tx) => deleteRunJobs(tx, run.id))).toBe(2);
    expect(await query(db, `select run_id from jobs`)).toEqual([{ run_id: other.id }]);
    expect((await accountQueueRow(db, "jobs"))!.pending_count).toBe(1);
  });
});
