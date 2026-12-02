// One batch of the jobs queue (worker/jobs.ts): lease renewal across a slow batch, a job lost mid-batch, a
// throwing job retried on its next claim, a poison job dead-lettered, and an empty phase B. Slowness is a gate
// in the matcher's automation lookup, never a sleep.
import { describe, expect, it } from "vitest";
import { query, type Tx } from "../../src/db/pool.js";
import type { AutomationRow } from "../../src/db/rows.js";
import { AutomationCache, clearDefinitionCacheForTests } from "../../src/matcher/automation-cache.js";
import { MAX_JOB_ATTEMPTS } from "../../src/worker/jobs.js";
import { PRICING_DEFINITION } from "../support/builders.js";
import { advanceClock, expireLease } from "../support/clock.js";
import { ACCOUNT } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import { allowCounterDrift } from "../support/expect.js";
import { latch, recordingLog } from "../support/fake-platform.js";
import { accountQueueRow, setAccountQueue } from "../support/rows.js";

const h = await createEngine();

/**
 * An automation cache whose every lookup stops at a gate of its own: lookup `i` (one per match job) waits until
 * `release(i)`; `entered(i)` resolves when it gets there. `releaseAll()` opens every gate, past and future.
 */
const steppedCache = () => {
  const gates: Array<ReturnType<typeof latch>> = [];
  let open = false;
  const gate = (i: number) => (gates[i] ??= latch());
  let calls = 0;
  const cache = new (class extends AutomationCache {
    override async activeAutomationsForAccount(tx: Tx, socialAccountId: string, clientId: string): Promise<AutomationRow[]> {
      const g = gate(calls++);
      if (open) g.release();
      await g.pass();
      return super.activeAutomationsForAccount(tx, socialAccountId, clientId);
    }
  })(0);
  const releaseAll = () => { open = true; for (const g of gates) g.release(); };
  return { cache, entered: (i: number) => gate(i).entered, release: (i: number) => gate(i).release(), releaseAll };
};

/** An automation cache that throws on its first `n` lookups. */
const failingCache = (n: number) => {
  let left = n;
  return new (class extends AutomationCache {
    override async activeAutomationsForAccount(tx: Tx, socialAccountId: string, clientId: string): Promise<AutomationRow[]> {
      if (left-- > 0) throw new Error("lookup broke");
      return super.activeAutomationsForAccount(tx, socialAccountId, clientId);
    }
  })(0);
};

const threeComments = async () => {
  await h.createAutomation(PRICING_DEFINITION);
  for (const n of [1, 2, 3]) await h.receiveComment({ id: `c${n}`, text: "pricing", from: `u${n}` });
  return query<{ id: string; event_id: string }>(h.db, `select id, event_id from jobs order by run_at, id`);
};

describe("a slow batch", () => {
  it("renews the leases of the jobs it has not run yet before each job", async () => {
    await threeComments();
    const stepped = steppedCache();
    const batch = h.runJobBatchAs("A", { automationCache: stepped.cache, leaseSecs: 30, renewAfterMs: 0 }); // renew before every job
    try {
      await stepped.entered(0); // A is inside job 1; jobs 2 and 3 are leased to it
      await query(h.db, `update jobs set lease_until = now() + interval '1 hour' where lease_owner = 'A'`); // a sentinel
      stepped.release(0);
      await stepped.entered(1); // A is inside job 2: the renewal before it has run
      const leases = await query<{ secs: number }>(h.db, `select extract(epoch from lease_until - now())::float as secs from jobs where lease_owner = 'A' order by run_at, id`);
      expect(leases.map((l) => l.secs > 25 && l.secs <= 30)).toEqual([true, true]); // jobs 2 and 3: renewed to 30 s, not the sentinel
    } finally {
      stepped.releaseAll();
    }
    expect(await batch).toBe(3);
    expect((await h.runs()).map((r) => r.status)).toEqual(["running", "running", "running"]);
  });

  it("skips a job another worker took after its lease ran out, and the job runs once", async () => {
    const [, , third] = await threeComments();
    const stepped = steppedCache();
    const recorded = recordingLog();
    const batch = h.runJobBatchAs("A", { automationCache: stepped.cache, log: recorded.log, renewAfterMs: 0 });
    try {
      await stepped.entered(0);
      await expireLease(h.db, "jobs", third!.id); // A stalled past job 3's lease …
      // … the account is due again when that lease ends (A's recount set next_due_at to it) …
      await query(h.db, `update account_queues set next_due_at = now() where queue = 'jobs'`);
      expect(await h.runJobBatchAs("B")).toBe(1); // … and B re-claims and runs it (its own lookup is not gated)
    } finally {
      stepped.releaseAll();
    }
    expect(await batch).toBe(3);
    expect(recorded.records.filter((r) => r.message.startsWith("job no longer ours"))).toEqual([expect.objectContaining({ fields: { job: third!.id } })]);
    expect(await h.runs()).toHaveLength(3); // one run per comment, none twice
  });
});

describe("a job that throws", () => {
  it("stays leased and is retried by the next claim once its lease runs out", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    const recorded = recordingLog();
    expect(await h.runJobBatchAs("A", { automationCache: failingCache(1), log: recorded.log })).toBe(1);
    expect(recorded.records.find((r) => r.level === "error")).toMatchObject({ fields: { attempts: 1, err: "Error: lookup broke" }, message: "job failed; it will be retried when the lease expires" });
    expect(await h.runJobBatchAs("B")).toBe(0); // still A's lease
    await advanceClock(h.db, 31); // A's 30 s lease runs out; the account is due again at its end
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["waiting"]);
  });

  it("is dead-lettered on its last allowed claim: the run needs attention with the error, the job is gone", async () => {
    const run = await h.startFunnel();
    await query(h.db, `update automation_versions set definition = '{"broken": true}'`); // the run's version no longer parses
    clearDefinitionCacheForTests();
    await query(h.db, `update jobs set run_at = now(), attempts = $1`, [MAX_JOB_ATTEMPTS - 1]); // claimed four times already
    await query(h.db, `update account_queues set next_due_at = now() where queue = 'jobs'`);
    const recorded = recordingLog();
    expect(await h.runJobBatchAs("A", { log: recorded.log })).toBe(1);
    expect(recorded.records.some((r) => r.message.startsWith("job failed on its last allowed claim"))).toBe(true);
    expect(await h.run(run.id)).toMatchObject({ status: "needs_attention", error: { error_class: "bug", detail: expect.any(String) } });
    expect(await h.jobs()).toHaveLength(0);
  });

  it("does not overwrite the first record of a run that already needs attention", async () => {
    const run = await h.startFunnel();
    await query(h.db, `update runs set status = 'needs_attention', error = '{"first": true}' where id = $1`, [run.id]);
    await query(h.db, `update automation_versions set definition = '{"broken": true}'`);
    clearDefinitionCacheForTests();
    await query(h.db, `update jobs set run_at = now(), attempts = $1`, [MAX_JOB_ATTEMPTS - 1]);
    await query(h.db, `update account_queues set next_due_at = now() where queue = 'jobs'`);
    await h.runJobBatchAs("A");
    expect(await h.run(run.id)).toMatchObject({ status: "needs_attention", error: { first: true } });
    expect(await h.jobs()).toHaveLength(0);
  });
});

describe("an empty phase B", () => {
  it("repairs the counter, gives the slot back and reports nothing found", async () => {
    allowCounterDrift();
    await setAccountQueue(h.db, "jobs", ACCOUNT, { pending: 4 }); // drifted: no jobs behind it
    const recorded = recordingLog();
    expect(await h.runJobBatchAs("A", { log: recorded.log })).toBe(0);
    expect(await accountQueueRow(h.db, "jobs")).toMatchObject({ pending_count: 0, in_flight: 0 });
    expect(recorded.emptyTurns("jobs")).toBe(1);
  });
});
