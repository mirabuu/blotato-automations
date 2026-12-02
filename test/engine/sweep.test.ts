// The stuck-run sweep, once a minute: it reschedules runs that lost their advance, reconciles `sending` rows whose
// worker never finished the call (found / absent / unavailable), recounts under-counted queues, and resets
// batch slots a crashed worker left raised. It should never find anything; each branch here is a failure mode.
import { describe, expect, it } from "vitest";
import { query } from "../../src/db/pool.js";
import { BLOCKING_REPLY_PRICING, PRICING_DEFINITION, REPROMPT_TEXT } from "../support/builders.js";
import { backdate, expireLease } from "../support/clock.js";
import { ACCOUNT, queueKeyOf } from "../support/db.js";
import { allowCounterDrift } from "../support/expect.js";
import type { PlatformAdapter } from "../../src/adapters/types.js";
import { createEngine } from "../support/engine.js";
import { platform } from "../support/fake-platform.js";
import { insertOutboxRow, insertRun, outboxRow, setAccountQueue } from "../support/rows.js";

const h = await createEngine();

/** A comment reply planned and claimed by a worker that marked it `sending` and died mid-call. */
const replyAbandonedMidCall = async () => {
  await h.createAutomation(BLOCKING_REPLY_PRICING);
  await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
  await h.runJobsUntilIdle();
  const [run] = await h.runs();
  const [row] = await h.outbox(run!.id);
  await h.markSendingAs(row!.id, "dead-worker");
  return { run: run!, row: row! };
};

describe("runs that lost their advance", () => {
  it("reschedules a waiting run whose timer job is missing", async () => {
    const run = await h.startFunnel();
    await query(h.db, `delete from jobs`);
    await query(h.db, `update account_queues set pending_count = 0 where queue = 'jobs'`);
    await backdate(h.db, "runs", run.id, "started_at", 3 * 60);
    expect(await h.sweep()).toMatchObject({ rescheduled: 1 });
    expect(await h.jobs()).toHaveLength(1);
  });

  it("reschedules an awaiting_action run whose only live row is a reprompt, which is not the run's action", async () => {
    const run = await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runJobsUntilIdle(); // a reprompt is queued
    await query(h.db, `update runs set status = 'awaiting_action' where id = $1`, [run.id]);
    await query(h.db, `delete from jobs`);
    await query(h.db, `update account_queues set pending_count = 0 where queue = 'jobs'`);
    await backdate(h.db, "runs", run.id, "started_at", 3 * 60);
    expect(await h.sweep()).toMatchObject({ rescheduled: 1 });
    expect((await h.jobs()).map((j) => [j.kind, j.run_id])).toEqual([["advance", run.id]]);
    expect((await h.outbox(run.id)).find((o) => o.step_id === "s3")!.payload["text"]).toBe(REPROMPT_TEXT); // the reprompt it ignored
  });

  it("leaves a run younger than two minutes alone", async () => {
    await h.startFunnel();
    await query(h.db, `delete from jobs`);
    await query(h.db, `update account_queues set pending_count = 0 where queue = 'jobs'`);
    expect(await h.sweep()).toMatchObject({ rescheduled: 0 });
  });
});

describe("rows whose worker never finished the call", () => {
  it("is never re-claimed by a worker; found on the platform → done, nothing sent twice", async () => {
    const { run } = await replyAbandonedMidCall();
    // The call reached the platform before the worker died: the reply exists there.
    await platform.send({ id: ACCOUNT.id, platform: "instagram", access_token: "tok", platform_user_id: ACCOUNT.platformUserId }, { type: "comment.reply", commentId: "c1", text: "Sent you a DM, user!" });
    expect((await h.sendBatch("comment_reply")).claimed).toBe(0); // not a worker's to take
    expect(await h.sweep()).toMatchObject({ reconciled: 1 });
    expect((await h.outbox(run.id)).map((o) => [o.status, o.attempts])).toEqual([["done", 2]]); // the sweep took the token
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["Sent you a DM, user!"]);
    expect((await h.run(run.id)).status).toBe("waiting");
  });

  it("is requeued when the platform shows nothing (absent), and sent once", async () => {
    const { run, row } = await replyAbandonedMidCall();
    expect(await h.sweep()).toMatchObject({ reconciled: 1 });
    const [requeued] = await query<{ status: string; attempts: number; lease_until: Date | null; due: boolean }>(h.db, `select status, attempts, lease_until, next_attempt_at <= now() as due from outbox_actions where id = $1`, [row.id]);
    expect(requeued).toEqual({ status: "queued", attempts: 2, lease_until: null, due: true });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["Sent you a DM, user!"]);
    expect((await h.run(run.id)).status).toBe("waiting");
  });

  it("goes dead when the platform cannot tell (unavailable): the run needs attention, nothing is sent, a UI retry sends it", async () => {
    const { run, row } = await replyAbandonedMidCall();
    platform.reconcileUnavailable = true;
    expect(await h.sweep()).toMatchObject({ reconciled: 1 });
    await h.runUntilIdle();
    expect(platform.sent).toHaveLength(0);
    expect((await h.outbox(run.id))[0]).toMatchObject({ status: "dead", error_class: "reconcile_unavailable" });
    expect((await h.run(run.id)).status).toBe("needs_attention");
    expect(await h.jobs()).toHaveLength(0);
    expect((await h.sweep()).reconciled).toBe(0); // nothing left to reconcile

    platform.reconcileUnavailable = false;
    expect((await h.app.inject({ method: "POST", url: `/outbox/${row.id}/retry` })).statusCode).toBe(200);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    expect(h.sentTexts("comment.reply")).toHaveLength(1);
  });

  it("goes dead without reopening a run that was cancelled while the call was in progress", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    const [run] = await h.runs();
    const [row] = await h.outbox(run!.id);
    await h.markSendingAs(row!.id, "w1", "live"); // mid-call when the user cancels: finalise cancels `queued` rows only
    expect((await h.app.inject({ method: "POST", url: `/runs/${run!.id}/cancel` })).statusCode).toBe(200);
    await h.runJobsUntilIdle();
    expect((await h.outbox(run!.id)).map((o) => o.status)).toEqual(["sending"]);

    await expireLease(h.db, "outbox_actions", row!.id); // that worker died
    expect((await h.sendBatch("comment_reply")).claimed).toBe(0);
    platform.reconcileUnavailable = true;
    expect(await h.sweep()).toMatchObject({ reconciled: 1 });
    expect((await h.outbox(run!.id))[0]).toMatchObject({ status: "dead", error_class: "reconcile_unavailable" });
    expect(await h.run(run!.id)).toMatchObject({ status: "cancelled" });
    expect((await h.run(run!.id)).finished_at).not.toBeNull();
  });
});

describe("reconcile asks before it judges", () => {
  it("records a reply that went out as done, even when the row is now past its max age", async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const row = await insertOutboxRow(h.db, run, { status: "sending", attempts: 1, leaseInSecs: -1, payload: { text: "hi", comment_id: "c1" } });
    await backdate(h.db, "outbox_actions", row.id, "created_at", 7 * 3600); // sent at 5 h 59 min, then the worker died
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 1, dueInSecs: -1 });
    let readBacks = 0;
    const delivered: PlatformAdapter = {
      send: async () => { throw new Error("must not resend"); },
      reconcile: async () => { readBacks += 1; return { kind: "found", receipt: { platformObjectId: "pf_1", mode: "comment.reply" } }; },
    };
    await h.sweep(delivered);
    expect(readBacks).toBe(1);
    expect((await outboxRow(h.db, row.id)).status).toBe("done");
  });

  it("makes a requeued row claimable at once, though a recount had set the account's due time later", async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const abandoned = await insertOutboxRow(h.db, run, { status: "sending", attempts: 1, leaseInSecs: -1, payload: { text: "x", comment_id: "c1" } });
    await insertOutboxRow(h.db, run, { stepId: "s9", dueInSecs: 1800, payload: { text: "later", comment_id: "c2" } }); // in backoff
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 2, dueInSecs: -1 });
    expect((await h.sendBatch("comment_reply")).claimed).toBe(0); // an empty turn: the recount moves next_due_at to the backoff row
    expect(await h.sweep()).toMatchObject({ reconciled: 1 }); // absent → requeued, due now
    expect((await h.sendBatch("comment_reply")).claimed).toBe(1);
    expect((await outboxRow(h.db, abandoned.id)).status).toBe("done");
  });
});

describe("runs whose public reply is still queued", () => {
  it("reschedules an awaiting_action run that lost its job, though its non-blocking reply is still queued", async () => {
    await h.createAutomation(PRICING_DEFINITION); // the public reply does not block
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    await h.sendBatch("dm"); // the private reply goes out: an advance is scheduled; the public reply stays queued
    const [run] = await h.runs();
    expect(run!.status).toBe("awaiting_action");
    await query(h.db, `delete from jobs where run_id = $1`, [run!.id]); // the advance goes missing
    await query(h.db, `update account_queues set pending_count = greatest(pending_count - 1, 0) where queue_key = $1 and queue = 'jobs'`, [queueKeyOf(ACCOUNT)]);
    await backdate(h.db, "runs", run!.id, "started_at", 180);
    expect((await h.sweep()).rescheduled).toBe(1);
  });
});

describe("counters", () => {
  it("recounts a queue whose counter hides a due row, so the row is sent on the next turn", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    await query(h.db, `update account_queues set pending_count = 0 where queue = 'outbox:comment_reply'`);
    expect((await h.sendBatch("comment_reply")).claimed).toBe(0); // invisible to phase A
    expect(await h.sweep()).toMatchObject({ recounted: 1 });
    expect((await h.accountQueue("outbox:comment_reply")).pending_count).toBe(1);
    expect((await h.sendBatch("comment_reply")).claimed).toBe(1);
    expect((await h.sweep()).recounted).toBe(0);
  });

  it("frees the slots of a worker that died with its batch, though the account stays busy", async () => {
    allowCounterDrift(); // pending counts are not the subject here
    await h.startFunnel();
    // Two batches were in flight on this account's jobs: worker A died (no live lease left), worker B is mid-batch.
    await query(h.db, `update account_queues set in_flight = 2, last_served_at = now() where queue = 'jobs'`);
    await query(h.db, `update jobs set lease_owner = 'B', lease_until = now() + interval '30 seconds', attempts = 1`);
    await h.releaseDeadSlots();
    expect((await h.accountQueue("jobs")).in_flight).toBe(1); // B's batch, backed by a live lease
    await query(h.db, `update jobs set lease_until = now() - interval '1 second'`); // B died too
    await h.releaseDeadSlots();
    expect((await h.accountQueue("jobs")).in_flight).toBe(0);
  });

  it("counts outbox batches by the workers leasing the class's rows, and never raises a slot", async () => {
    allowCounterDrift();
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.receiveComment({ id: "c2", text: "pricing", from: "u2" });
    await h.runJobsUntilIdle();
    await h.claimOutboxAs("A", 1);
    await h.claimOutboxAs("B", 1);
    await query(h.db, `update account_queues set in_flight = 2 where queue = 'outbox:comment_reply'`);
    await h.releaseDeadSlots();
    expect((await h.accountQueue("outbox:comment_reply")).in_flight).toBe(2); // two live batches: nothing to free
    await query(h.db, `update account_queues set in_flight = 1 where queue = 'outbox:comment_reply'`);
    await h.releaseDeadSlots();
    expect((await h.accountQueue("outbox:comment_reply")).in_flight).toBe(1); // lower than the leases: left alone
  });
});
