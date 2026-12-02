// Tokens and leases across workers: a worker that dies before the call, one that stalls past its lease, a cancel
// under a lease, and two senders on one account. The rule: every write carries the token the claim handed out,
// so whoever lost the row writes nothing.
import { describe, expect, it } from "vitest";
import { query } from "../../src/db/pool.js";
import { claimAccountTurn, claimOutboxRows, decrementPending, recountAccountQueue, releaseAccountTurn } from "../../src/db/queues.js";
import { BLOCKING_REPLY_PRICING } from "../support/builders.js";
import { backdate, expireLease } from "../support/clock.js";
import { queueKeyOf } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import type { PlatformAdapter } from "../../src/adapters/types.js";
import { gatedAdapter, latch, platform, sentOk } from "../support/fake-platform.js";

const h = await createEngine();

/** Two commenters, matched and planned: two comment replies queued for the account. */
const twoQueuedReplies = async () => {
  await h.createAutomation(BLOCKING_REPLY_PRICING);
  await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
  await h.receiveComment({ id: "c2", text: "pricing", from: "u2" });
  await h.runJobsUntilIdle();
  return h.outbox();
};

describe("a worker that dies or stalls", () => {
  it("sends rows whose worker died after the claim and before any call, without reconciling them", async () => {
    await twoQueuedReplies();
    const claimed = await h.claimOutboxAs("dead-worker", 2); // leased and tokened, still `queued`
    expect(claimed.map((r) => [r.status, r.attempts])).toEqual([["queued", 1], ["queued", 1]]);
    for (const row of claimed) await expireLease(h.db, "outbox_actions", row.id);
    platform.reconcileUnavailable = true; // a sweep would dead-letter them if they were `sending`; a worker never reconciles
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toHaveLength(2);
    expect((await h.outbox()).filter((o) => o.action_type === "comment.reply").map((o) => [o.status, o.attempts])).toEqual([["done", 2], ["done", 2]]);
    expect(await h.sweep()).toMatchObject({ reconciled: 0 });
  });

  it("loses a stalled worker's late send: the row was re-claimed and sent by another worker", async () => {
    const rows = await twoQueuedReplies();
    // Row 2 is in backoff for an hour and stays queued throughout, so a double decrement could not hide at zero.
    await query(h.db, `update outbox_actions set next_attempt_at = now() + interval '1 hour' where id = $1`, [rows[1]!.id]);
    const [stalled] = await h.claimOutboxAs("A", 1); // A claims row 1 (token 1) and stalls before calling …
    await expireLease(h.db, "outbox_actions", stalled!.id); // … past its lease; B re-claims (token 2) and sends.
    await h.runUntilIdle();
    const replies = async () => (await h.outbox()).filter((o) => o.action_type === "comment.reply").map((o) => [o.status, o.attempts]);
    expect(await replies()).toEqual([["done", 2], ["queued", 0]]);
    const jobsAfterB = await h.jobs();

    expect(await h.sendRow(stalled!)).toBe("lost"); // A resumes with token 1: zero rows match
    expect(h.sentTexts("comment.reply")).toHaveLength(1);
    expect(await replies()).toEqual([["done", 2], ["queued", 0]]);
    expect(await h.jobs()).toEqual(jobsAfterB); // no advance scheduled by the loser
  });
});

describe("a call that outlasts its lease", () => {
  it("loses the worker's verdict once the sweep has taken the row: the sweep's answer stands", async () => {
    await twoQueuedReplies();
    const [claimed] = await h.claimOutboxAs("slow", 1);
    const gated = gatedAdapter(sentOk("pf_late"));
    const call = h.sendRow(claimed!, gated.adapter);
    await gated.entered; // `sending`, the call in progress …
    try {
      await expireLease(h.db, "outbox_actions", claimed!.id); // … past the lease: the sweep takes the row (token 2) and reads back
      expect(await h.sweep()).toMatchObject({ reconciled: 1 }); // the fake platform has nothing: absent → requeued
    } finally {
      gated.release();
    }
    expect(await call).toBe("lost"); // the late `done` carries token 1
    expect((await h.outbox(claimed!.run_id)).map((o) => [o.status, o.attempts])).toEqual([["queued", 2]]);
  });
});

describe("a cancel under a lease", () => {
  it("takes the token, so the sender's late terminal verdict is lost and nothing is decremented twice", async () => {
    await twoQueuedReplies();
    const [claimed] = await h.claimOutboxAs("w1", 1);
    const run = await h.run(claimed!.run_id);
    expect((await h.app.inject({ method: "POST", url: `/runs/${run.id}/cancel` })).statusCode).toBe(200);
    await h.runJobsUntilIdle();
    expect((await h.run(run.id)).status).toBe("cancelled");
    expect((await h.outbox(run.id)).map((o) => [o.status, o.attempts])).toEqual([["cancelled", 2]]);

    // w1 reaches the row now and finds it stale (a terminal verdict before any call), but token 1 matches nothing.
    await backdate(h.db, "outbox_actions", claimed!.id, "created_at", 7 * 3600);
    expect(await h.sendRow(claimed!)).toBe("lost");
    expect((await h.outbox(run.id)).map((o) => o.status)).toEqual(["cancelled"]);
    expect(await h.jobs()).toHaveLength(0);
  });
});

describe("two sweeps on one abandoned row", () => {
  it.each([
    ["unavailable → dead", { kind: "unavailable" as const }],
    ["found → done", { kind: "found" as const, receipt: { platformObjectId: "pf_ghost", mode: "standard" } }],
  ])("loses a stalled sweep's late verdict (%s): a second sweep took the row after its lease and settled it", async (_name, lateAnswer) => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    const [row] = await h.outbox();
    await h.markSendingAs(row!.id, "dead-worker"); // a worker died mid-call
    const gate = latch();
    const stalledReadBack: PlatformAdapter = { send: (a, r) => platform.send(a, r), reconcile: async () => { await gate.pass(); return lateAnswer; } };
    const first = h.sweep(stalledReadBack);
    await gate.entered; // sweep 1 holds the row (token 2) and is asking the platform …
    try {
      await expireLease(h.db, "outbox_actions", row!.id); // … past its lease; sweep 2 takes token 3: absent → requeued
      expect(await h.sweep()).toMatchObject({ reconciled: 1 });
    } finally {
      gate.release();
    }
    await first; // sweep 1's verdict carries token 2: zero rows
    expect((await h.outbox()).map((o) => [o.status, o.attempts])).toEqual([["queued", 3]]);
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toHaveLength(1);
  });
});

describe("two senders on one account", () => {
  it("does not let worker B's recount hide the rows worker A holds under a live lease", async () => {
    const rows = await twoQueuedReplies();
    // Row 2's backoff ends before A's 60 s lease would: the recount must pick it, the earliest time anything is due.
    const backoffUntil = new Date(Date.now() + 30_000);
    await query(h.db, `update outbox_actions set next_attempt_at = $2 where id = $1`, [rows[1]!.id, backoffUntil]);
    const key = queueKeyOf();

    const a = await h.db.connect();
    const b = await h.db.connect();
    try {
      // A: phase A + B in one transaction, held open while B tries phase A (SKIP LOCKED: B gets no turn).
      await a.query("begin");
      expect(await claimAccountTurn(a, "outbox:comment_reply", 2)).toBe(key);
      expect((await claimOutboxRows(a, key, "comment_reply", 20, "A")).map((r) => [r.id, r.attempts])).toEqual([[rows[0]!.id, 1]]);
      await b.query("begin");
      expect(await claimAccountTurn(b, "outbox:comment_reply", 2)).toBeUndefined();
      await a.query("commit"); // A's row stays `queued` under a live lease until A marks it `sending`

      // B: a turn now, nothing claimable, recount.
      expect(await claimAccountTurn(b, "outbox:comment_reply", 2)).toBe(key);
      expect(await claimOutboxRows(b, key, "comment_reply", 20, "B")).toEqual([]);
      await recountAccountQueue(b, key, "outbox:comment_reply");
      await releaseAccountTurn(b, key, "outbox:comment_reply");
      await b.query("commit");
      const afterRecount = await h.accountQueue("outbox:comment_reply");
      expect(afterRecount.pending_count).toBe(2); // A's leased row still counts: its finish will decrement
      expect(afterRecount.next_due_at.getTime()).toBe(backoffUntil.getTime()); // row 2's backoff; A's leased row is not due

      // A finishes its row by hand.
      await h.withTx(async (tx) => {
        await query(tx, `update outbox_actions set status = 'done', finished_at = now(), lease_owner = null, lease_until = null where id = $1`, [rows[0]!.id]);
        await decrementPending(tx, key, "outbox:comment_reply");
        await releaseAccountTurn(tx, key, "outbox:comment_reply");
      });
    } finally {
      await a.query("rollback").catch(() => undefined);
      await b.query("rollback").catch(() => undefined);
      a.release();
      b.release();
    }
    expect((await h.sendBatch("comment_reply")).claimed).toBe(0); // row 2 is still in backoff
    await query(h.db, `update outbox_actions set next_attempt_at = now() where id = $1`, [rows[1]!.id]);
    await query(h.db, `update account_queues set next_due_at = now() where queue = 'outbox:comment_reply'`);
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toHaveLength(1); // only row 2 went through the platform; row 1 was A's
  });
});
