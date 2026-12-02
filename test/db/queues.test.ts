// account_queues and the claims, one statement at a time: phase A (whose turn), phase B (which rows), the sweep's
// claim, leases, and the approximate counters with their recount. Rows are written straight into the tables.
import { beforeEach, describe, expect, it } from "vitest";
import { query, withTx } from "../../src/db/pool.js";
import {
  claimAccountTurn, claimJobs, claimOutboxRows, claimRowsToReconcile, decrementPending, holdAccountQueueForReauth, isRepromptRow, pauseAccountQueue, recountAccountQueue,
  recountUndercountedQueues, registerWork, releaseAccountTurn, releaseUnsentRows, renewLeases, tryMarkSending, unpauseAccountQueues,
} from "../../src/db/queues.js";
import { ACCOUNT, ACCOUNT_B, queueKeyOf, testDb } from "../support/db.js";
import { allowCounterDrift } from "../support/expect.js";
import { accountQueueRow, insertJob, insertOutboxRow, insertRun, outboxRow, secsFromNowMs, setAccountQueue } from "../support/rows.js";

const db = testDb();
const KEY = queueKeyOf(ACCOUNT);
const KEY_B = queueKeyOf(ACCOUNT_B);
const tx = <T>(f: Parameters<typeof withTx<T>>[1]) => withTx(db, f);
const expectNear = (date: Date | undefined, expectedMs: number) => expect(Math.abs(date!.getTime() - expectedMs)).toBeLessThan(2000);

beforeEach(() => allowCounterDrift()); // counters are set by hand here: they are the subject

describe("registerWork", () => {
  it("creates the account's queue row with the work's count and due time", async () => {
    const dueAt = new Date(secsFromNowMs(60));
    await tx((t) => registerWork(t, KEY, "jobs", dueAt));
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 1, next_due_at: dueAt, in_flight: 0, paused_until: null });
  });

  it("adds to the count and only ever pulls the due time forward", async () => {
    await tx((t) => registerWork(t, KEY, "jobs", new Date(secsFromNowMs(60))));
    await tx((t) => registerWork(t, KEY, "jobs", new Date(secsFromNowMs(600))));
    const earlier = new Date(secsFromNowMs(10));
    await tx((t) => registerWork(t, KEY, "jobs", earlier));
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 3, next_due_at: earlier });
  });

  it("takes the new due time, later or not, when the queue had nothing pending", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { pending: 0, dueInSecs: -3600 });
    const later = new Date(secsFromNowMs(600));
    await tx((t) => registerWork(t, KEY, "jobs", later));
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 1, next_due_at: later });
  });

  it("moves only the due time when the delta is zero", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { pending: 2, dueInSecs: 600 });
    const sooner = new Date(secsFromNowMs(5));
    await tx((t) => registerWork(t, KEY, "jobs", sooner, 0));
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 2, next_due_at: sooner });
  });
});

describe("claimAccountTurn (phase A)", () => {
  it("finds no turn when no account has due work", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { pending: 0 });
    await setAccountQueue(db, "jobs", ACCOUNT_B, { pending: 3, dueInSecs: 60 });
    expect(await tx((t) => claimAccountTurn(t, "jobs", 2))).toBeUndefined();
  });

  it("gives the turn to the least recently served account, marks it served and counts the batch in flight", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { servedSecsAgo: 10 });
    await setAccountQueue(db, "jobs", ACCOUNT_B, { servedSecsAgo: 20 });
    expect(await tx((t) => claimAccountTurn(t, "jobs", 2))).toBe(KEY_B);
    const served = await accountQueueRow(db, "jobs", ACCOUNT_B);
    expect(served!.in_flight).toBe(1);
    expectNear(served!.last_served_at, Date.now());
  });

  it("rotates between accounts that both keep having work", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { servedSecsAgo: 2 });
    await setAccountQueue(db, "jobs", ACCOUNT_B, { servedSecsAgo: 1 });
    const turns: Array<string | undefined> = [];
    for (let i = 0; i < 3; i++) {
      const key = await tx((t) => claimAccountTurn(t, "jobs", 5));
      turns.push(key);
      await tx((t) => releaseAccountTurn(t, key!, "jobs"));
    }
    expect(turns).toEqual([KEY, KEY_B, KEY]);
  });

  it.each([
    ["paused until later", { pausedUntil: new Date(secsFromNowMs(60)) }],
    ["held until re-auth", { awaitingReauth: true }],
    ["at its cap of batches in flight", { inFlight: 2 }],
  ])("skips an account %s", async (_name, spec) => {
    await setAccountQueue(db, "jobs", ACCOUNT, spec);
    expect(await tx((t) => claimAccountTurn(t, "jobs", 2))).toBeUndefined();
  });

  it("serves an account whose pause has ended", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { pausedUntil: new Date(secsFromNowMs(-1)) });
    expect(await tx((t) => claimAccountTurn(t, "jobs", 2))).toBe(KEY);
  });

  it("looks only at the queue asked for", async () => {
    await setAccountQueue(db, "outbox:dm", ACCOUNT);
    expect(await tx((t) => claimAccountTurn(t, "outbox:comment_reply", 2))).toBeUndefined();
    expect(await tx((t) => claimAccountTurn(t, "outbox:dm", 2))).toBe(KEY);
  });

  it("does not hand the same account to a second worker while the first holds the row (SKIP LOCKED)", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT);
    const first = await db.connect();
    try {
      await first.query("begin");
      expect(await claimAccountTurn(first, "jobs", 5)).toBe(KEY);
      expect(await tx((t) => claimAccountTurn(t, "jobs", 5))).toBeUndefined();
    } finally {
      await first.query("rollback");
      first.release();
    }
  });
});

describe("releaseAccountTurn and decrementPending", () => {
  it("count down, never below zero", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { pending: 1, inFlight: 1 });
    for (let i = 0; i < 2; i++) {
      await tx((t) => releaseAccountTurn(t, KEY, "jobs"));
      await tx((t) => decrementPending(t, KEY, "jobs"));
    }
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 0, in_flight: 0 });
  });
});

describe("claimJobs (phase B, jobs)", () => {
  it("leases due, unleased or lease-expired jobs of the key, oldest first, taking the token", async () => {
    const older = await insertJob(db, { dueInSecs: -20 });
    const expired = await insertJob(db, { dueInSecs: -10, leaseInSecs: -1, attempts: 3 });
    await insertJob(db, { dueInSecs: 60 }); // not due
    await insertJob(db, { dueInSecs: -30, leaseInSecs: 30, attempts: 1 }); // leased by someone else
    await insertJob(db, { account: ACCOUNT_B, dueInSecs: -40 }); // another account
    const claimed = await tx((t) => claimJobs(t, KEY, 10, "me", 45));
    expect(claimed.map((j) => [j.id, j.attempts])).toEqual([[older.id, 1], [expired.id, 4]]);
    const [row] = await query<{ lease_owner: string; lease_until: Date }>(db, `select lease_owner, lease_until from jobs where id = $1`, [older.id]);
    expect(row!.lease_owner).toBe("me");
    expectNear(row!.lease_until, secsFromNowMs(45));
  });

  it("takes at most maxRows", async () => {
    for (let i = 0; i < 3; i++) await insertJob(db, { dueInSecs: -i });
    expect(await tx((t) => claimJobs(t, KEY, 2, "me"))).toHaveLength(2);
  });
});

describe("claimOutboxRows (phase B, outbox)", () => {
  it("leases due `queued` rows of the key and class, unleased or lease-expired, in due order, taking the token", async () => {
    const run = await insertRun(db);
    const second = await insertOutboxRow(db, run, { dueInSecs: -5 });
    const first = await insertOutboxRow(db, run, { dueInSecs: -10, leaseInSecs: -1, attempts: 2 }); // its worker died before the call
    await insertOutboxRow(db, run, { dueInSecs: 60 });                                    // in backoff
    await insertOutboxRow(db, run, { status: "sending", dueInSecs: -60, leaseInSecs: -1 }); // abandoned mid-call: the sweep's
    await insertOutboxRow(db, run, { dueInSecs: -60, leaseInSecs: 30, attempts: 1 });        // held by another worker
    await insertOutboxRow(db, run, { status: "done", dueInSecs: -60 });
    await insertOutboxRow(db, run, { actionClass: "dm", dueInSecs: -60 });                 // another class
    const claimed = await tx((t) => claimOutboxRows(t, KEY, "comment_reply", 10, "me", 90));
    expect(claimed.map((r) => [r.id, r.attempts, r.status])).toEqual([[first.id, 3, "queued"], [second.id, 1, "queued"]]);
    const stored = await outboxRow(db, first.id);
    expect(stored.lease_owner).toBe("me");
    expectNear(stored.lease_until!, secsFromNowMs(90));
  });
});

describe("claimRowsToReconcile (the sweep's claim)", () => {
  it("takes only `sending` rows whose lease ran out, under a fresh lease and a new token, leaving the status", async () => {
    const run = await insertRun(db);
    const abandoned = await insertOutboxRow(db, run, { status: "sending", leaseInSecs: -1, attempts: 1 });
    await insertOutboxRow(db, run, { status: "sending", leaseInSecs: 30, attempts: 1 }); // still mid-call
    await insertOutboxRow(db, run, { status: "queued", leaseInSecs: -1, attempts: 1 });  // a worker's to re-claim
    const claimed = await tx((t) => claimRowsToReconcile(t, 10));
    expect(claimed.map((r) => [r.id, r.attempts, r.status])).toEqual([[abandoned.id, 2, "sending"]]);
    expect((await outboxRow(db, abandoned.id)).lease_owner).toBe("sweep");
    expect(await tx((t) => claimRowsToReconcile(t, 10))).toEqual([]); // the fresh lease hides it from the next sweep
  });
});

describe("tryMarkSending", () => {
  it("marks a queued row we hold, and refuses a moved token or a row that is not queued", async () => {
    const run = await insertRun(db);
    const row = await insertOutboxRow(db, run, { attempts: 1, leaseInSecs: 60 });
    expect(await tx((t) => tryMarkSending(t, row.id, 2))).toBe(false);
    expect(await tx((t) => tryMarkSending(t, row.id, 1))).toBe(true);
    expect((await outboxRow(db, row.id)).status).toBe("sending");
    expect(await tx((t) => tryMarkSending(t, row.id, 1))).toBe(false);
  });
});

describe("renewLeases", () => {
  it("extends only the rows still ours: right token and a live lease", async () => {
    const ours = await insertJob(db, { leaseInSecs: 5, attempts: 1 });
    const reclaimed = await insertJob(db, { leaseInSecs: 5, attempts: 2 }); // someone took it after us
    const expired = await insertJob(db, { leaseInSecs: -1, attempts: 1 });
    const kept = await tx((t) => renewLeases(t, "jobs", [ours, { ...reclaimed, attempts: 1 }, expired], 120));
    expect(kept).toEqual([ours.id]);
    const [row] = await query<{ lease_until: Date }>(db, `select lease_until from jobs where id = $1`, [ours.id]);
    expectNear(row!.lease_until, secsFromNowMs(120));
  });

  it("works on outbox rows too", async () => {
    const run = await insertRun(db);
    const row = await insertOutboxRow(db, run, { leaseInSecs: 5, attempts: 1 });
    expect(await tx((t) => renewLeases(t, "outbox_actions", [row], 60))).toEqual([row.id]);
  });
});

describe("releaseUnsentRows", () => {
  it("drops the lease of rows never called, leaving a `sending` row and a row whose token moved", async () => {
    const run = await insertRun(db);
    const unsent = await insertOutboxRow(db, run, { leaseInSecs: 60, attempts: 1 });
    const sending = await insertOutboxRow(db, run, { status: "sending", leaseInSecs: 60, attempts: 1 });
    const moved = await insertOutboxRow(db, run, { leaseInSecs: 60, attempts: 2 });
    await tx((t) => releaseUnsentRows(t, [unsent, sending, { ...moved, attempts: 1 }]));
    expect((await outboxRow(db, unsent.id)).lease_until).toBeNull();
    expect((await outboxRow(db, sending.id)).lease_until).not.toBeNull();
    expect((await outboxRow(db, moved.id)).lease_until).not.toBeNull();
  });
});

describe("recountAccountQueue", () => {
  it("counts every job of the key, leased ones included; due is the earliest unleased job", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { pending: 0, dueInSecs: 3600 });
    const due = await insertJob(db, { dueInSecs: 30 });
    await insertJob(db, { dueInSecs: 90 });
    await insertJob(db, { dueInSecs: -60, leaseInSecs: 300 });
    await tx((t) => recountAccountQueue(t, KEY, "jobs"));
    expect(await accountQueueRow(db, "jobs")).toMatchObject({ pending_count: 3, next_due_at: due.run_at });
  });

  it("falls back on the earliest live lease, when it ends before any unleased job is due", async () => {
    await setAccountQueue(db, "jobs", ACCOUNT, { pending: 0 });
    await insertJob(db, { dueInSecs: 600 });
    await insertJob(db, { dueInSecs: -60, leaseInSecs: 20 });
    await tx((t) => recountAccountQueue(t, KEY, "jobs"));
    expectNear((await accountQueueRow(db, "jobs"))!.next_due_at, secsFromNowMs(20));
  });

  it("counts queued and sending rows of the class; an abandoned `sending` row counts but is never due", async () => {
    const run = await insertRun(db);
    await setAccountQueue(db, "outbox:comment_reply", ACCOUNT, { pending: 7 });
    const backoff = await insertOutboxRow(db, run, { dueInSecs: 120 });
    await insertOutboxRow(db, run, { status: "sending", dueInSecs: -600, leaseInSecs: -60 });
    await insertOutboxRow(db, run, { status: "done", dueInSecs: -600 });
    await insertOutboxRow(db, run, { actionClass: "dm", dueInSecs: -600 });
    await tx((t) => recountAccountQueue(t, KEY, "outbox:comment_reply"));
    expect(await accountQueueRow(db, "outbox:comment_reply")).toMatchObject({ pending_count: 2, next_due_at: backoff.next_attempt_at });
  });

  it("looks again in a second when nothing is left", async () => {
    await setAccountQueue(db, "outbox:dm", ACCOUNT, { pending: 4, dueInSecs: -60 });
    await tx((t) => recountAccountQueue(t, KEY, "outbox:dm"));
    const row = await accountQueueRow(db, "outbox:dm");
    expect(row!.pending_count).toBe(0);
    expectNear(row!.next_due_at, secsFromNowMs(1));
  });
});

describe("recountUndercountedQueues (sweep)", () => {
  it("recounts exactly the queues at zero that have live rows", async () => {
    const run = await insertRun(db);
    await setAccountQueue(db, "jobs", ACCOUNT, { pending: 0 });
    await insertJob(db);
    await setAccountQueue(db, "outbox:dm", ACCOUNT, { pending: 0 });
    await insertOutboxRow(db, run, { actionClass: "dm" });
    await setAccountQueue(db, "outbox:comment_reply", ACCOUNT, { pending: 0 });
    await insertOutboxRow(db, run, { status: "done" });         // nothing live: a correct zero
    await setAccountQueue(db, "jobs", ACCOUNT_B, { pending: 5 }); // an over-count is not this check's business
    expect(await tx((t) => recountUndercountedQueues(t))).toBe(2);
    expect((await accountQueueRow(db, "jobs"))!.pending_count).toBe(1);
    expect((await accountQueueRow(db, "outbox:dm"))!.pending_count).toBe(1);
    expect((await accountQueueRow(db, "jobs", ACCOUNT_B))!.pending_count).toBe(5);
    expect(await tx((t) => recountUndercountedQueues(t))).toBe(0);
  });
});

describe("pausing", () => {
  it("pauses one class of one account until a time, creating its row if needed; a pause only grows", async () => {
    const until = new Date(secsFromNowMs(900));
    await tx((t) => pauseAccountQueue(t, KEY, "outbox:dm", until));
    await tx((t) => pauseAccountQueue(t, KEY, "outbox:dm", new Date(secsFromNowMs(60))));
    expect((await accountQueueRow(db, "outbox:dm"))!.paused_until).toEqual(until);
  });

  it("holds a class for re-auth without touching its rate-limit pause", async () => {
    const until = new Date(secsFromNowMs(900));
    await tx((t) => pauseAccountQueue(t, KEY, "outbox:dm", until));
    await tx((t) => holdAccountQueueForReauth(t, KEY, "outbox:dm"));
    await tx((t) => holdAccountQueueForReauth(t, KEY, "outbox:comment_reply"));
    expect(await accountQueueRow(db, "outbox:dm")).toMatchObject({ paused_until: until, awaiting_reauth: true });
    expect(await accountQueueRow(db, "outbox:comment_reply")).toMatchObject({ paused_until: null, awaiting_reauth: true });
  });

  it("releases every held queue of the account on re-auth, due now, and leaves a rate-limit pause and other accounts alone", async () => {
    const until = new Date(secsFromNowMs(900));
    await setAccountQueue(db, "outbox:dm", ACCOUNT, { awaitingReauth: true, pausedUntil: until, dueInSecs: 3600 });
    await setAccountQueue(db, "jobs", ACCOUNT, { dueInSecs: -600 });
    await setAccountQueue(db, "jobs", ACCOUNT_B, { awaitingReauth: true });
    await tx((t) => unpauseAccountQueues(t, KEY));
    const dm = await accountQueueRow(db, "outbox:dm");
    expect(dm).toMatchObject({ awaiting_reauth: false, paused_until: until });
    expectNear(dm!.next_due_at, Date.now());
    expectNear((await accountQueueRow(db, "jobs"))!.next_due_at, secsFromNowMs(-600));
    expect((await accountQueueRow(db, "jobs", ACCOUNT_B))!.awaiting_reauth).toBe(true);
  });
});

describe("isRepromptRow", () => {
  it("reads the payload flag", () => {
    expect(isRepromptRow({ payload: { reprompt: true } })).toBe(true);
    expect(isRepromptRow({ payload: { text: "x" } })).toBe(false);
  });
});
