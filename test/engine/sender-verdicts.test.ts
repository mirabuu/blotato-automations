// What the sender records for each answer: sent, retryable (backoff, an account-level rate limit, retries used
// up), terminal (window closed, opted out), needs-human (pause, resume), bug (dead, UI retry), and the verdicts it
// reaches before any call (outbound policy, a missing adapter or contact).
import { describe, expect, it } from "vitest";
import type { AdapterError, AdapterLookup, PlatformAdapter } from "../../src/adapters/types.js";
import { err } from "../../src/automation/result.js";
import { query } from "../../src/db/pool.js";
import { OUTBOX_BATCH_SIZE } from "../../src/sender/sender.js";
import { MAX_SEND_ATTEMPTS, RETRY_BUDGET_SECS } from "../../src/sender/verdict.js";
import { onComment, onDm, BLOCKING_REPLY_PRICING, PRICING_DEFINITION } from "../support/builders.js";
import { ACCOUNT } from "../support/db.js";
import { advanceClock } from "../support/clock.js";
import { createEngine } from "../support/engine.js";
import { failOutboxUpdates } from "../support/faults.js";
import { bugError, isType, needsHumanError, platform, recordingLog, retryableError } from "../support/fake-platform.js";
import { insertOutboxRow, insertRun, outboxRow, setAccountQueue } from "../support/rows.js";

const h = await createEngine();

const resume = () => h.app.inject({ method: "POST", url: `/accounts/${ACCOUNT.id}/resume`, payload: { access_token: "new" } });

describe("sent", () => {
  it("warns when a private reply reaches a different user than the contact", async () => {
    const other: PlatformAdapter = {
      send: async () => ({ ok: true, value: { platformObjectId: "pf_1", mode: "private_reply", recipientId: "someone_else" } }),
      reconcile: async () => ({ kind: "absent" }),
    };
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    await h.sendBatch("comment_reply");
    await h.runJobsUntilIdle(); // the private reply is queued now
    const recorded = recordingLog();
    await h.sendBatch("dm", { adapter: other, log: recorded.log });
    expect(recorded.records.find((r) => r.fields["metric"] === "private_reply_recipient_mismatch")?.fields).toMatchObject({ expected: "u1", got: "someone_else" });
  });
});

describe("retryable", () => {
  it("puts the row back in the queue with a backoff; the run keeps waiting for it", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    platform.failNext(isType("comment.reply"), { ...retryableError, retryAfterSecs: 60 });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("awaiting_action");
    expect((await h.outbox(run!.id)).map((o) => [o.status, o.attempts])).toEqual([["queued", 1]]);
    expect(platform.sent).toHaveLength(0);
  });

  it("sends a row on its retry without reading the platform back", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    platform.failNext(isType("comment.reply"), retryableError);
    platform.reconcileUnavailable = true; // anything on the send path that reconciled would dead-letter the row
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect((await h.outbox(run!.id)).map((o) => [o.action_type, o.status, o.attempts])).toEqual([["comment.reply", "done", 2], ["dm.private_reply", "done", 1]]);
  });

  it("pauses only the rate-limited class: DMs keep flowing", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.createAutomation(onDm([{ id: "s1", type: "dm.send", text: "Hello from DMs" }], "hello"));
    platform.failNext(isType("comment.reply"), { errorClass: "retryable", code: "32", message: "rate limited", pause: { secs: 600 } });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.receiveDm({ mid: "m1", text: "hello", from: "u2" });
    await h.runUntilIdle();
    expect((await h.accountQueue("outbox:comment_reply")).paused_until).not.toBeNull();
    expect((await h.accountQueue("outbox:dm")).paused_until).toBeNull();
    expect(h.sentTexts("dm.send")).toEqual(["Hello from DMs"]); // sent while the comment-reply class is paused
    expect(h.sentTexts("comment.reply")).toEqual([]);
    expect((await h.outbox()).find((o) => o.action_type === "comment.reply")).toMatchObject({ status: "queued", error_class: "retryable" });
  });

  it(`fails the row as retry_exhausted on its ${MAX_SEND_ATTEMPTS}th claim and lets on_error decide`, async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "comment.reply", text: "hi" }, { id: "s2", type: "comment.reply", text: "after" }]));
    await h.receiveComment({ id: "c1", text: "hi", from: "u1" });
    await h.runJobsUntilIdle();
    await query(h.db, `update outbox_actions set attempts = $1`, [MAX_SEND_ATTEMPTS - 1]); // four claims already happened
    platform.failNext(isType("comment.reply"), retryableError);
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect((await h.outbox(run!.id))[0]).toMatchObject({ step_id: "s1", status: "failed", error_class: "retry_exhausted" });
    expect(h.sentTexts("comment.reply")).toEqual(["after"]); // comment.reply's default on_error is continue
  });
});

describe("terminal", () => {
  it("fails a standard DM without an open window as window_closed, with no call; on_error end fails the run", async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "dm.send", text: "first (private reply)" }, { id: "s2", type: "dm.send", text: "second (needs the window)" }]));
    await h.receiveComment({ id: "c1", text: "hi", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run).toMatchObject({ status: "failed", error: { error_class: "window_closed" } });
    expect((await h.outbox(run!.id)).map((o) => [o.action_type, o.status])).toEqual([["dm.private_reply", "done"], ["dm.send", "failed"]]);
    expect(await h.stepRow(run!.id, "s2")).toMatchObject({ status: "failed", error_class: "window_closed" }); // the timeline row is closed
  });

  it("fails a private reply more than 7 days after its comment as window_closed, with no call", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1", at: new Date(Date.now() - 8 * 24 * 3600_000) }); // a backlog a week old
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(h.sentTexts("dm.private_reply")).toEqual([]);
    expect(run).toMatchObject({ status: "failed", error: { error_class: "window_closed" } });
  });

  it("sends nothing to an opted-out contact: the DM fails as opted_out", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    await query(h.db, `update contacts set opted_out = true`);
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(h.sentTexts("dm.private_reply")).toEqual([]);
    expect(run).toMatchObject({ status: "failed", error: { error_class: "opted_out" } }); // dm.send's default on_error is end
  });
});

describe("needs a human", () => {
  it("pauses the account and its runs, keeps the row queued, and continues after re-auth", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    platform.failNext(isType("dm.private_reply"), needsHumanError);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run).toMatchObject({ status: "paused_account", paused_from: "awaiting_action" });
    expect((await h.outbox(run!.id)).map((o) => o.status)).toEqual(["done", "queued"]);

    expect((await resume()).json()).toEqual({ resumed: 1 });
    await h.runUntilIdle();
    expect((await h.run(run!.id)).status).toBe("waiting");
    expect(h.sentTexts("dm.private_reply")).toHaveLength(1);
  });

  it("hands back the rest of the batch unsent, and sends every row after re-auth with none dead", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    const commenters = Array.from({ length: OUTBOX_BATCH_SIZE + 1 }, (_, i) => `u${i + 1}`);
    for (const from of commenters) await h.receiveComment({ id: `c_${from}`, text: "pricing", from });
    await h.runJobsUntilIdle();
    platform.failNext(isType("comment.reply"), needsHumanError);
    await h.runUntilIdle();
    expect(platform.sent).toHaveLength(0);
    const rows = await query<{ status: string; lease_owner: string | null; error_class: string | null }>(h.db, `select status, lease_owner, error_class from outbox_actions order by error_class nulls last`);
    expect(rows.every((r) => r.status === "queued" && r.lease_owner === null)).toBe(true); // none left `sending`
    expect(rows.map((r) => r.error_class)).toEqual(["needs_human", ...commenters.slice(1).map(() => null)]);

    expect((await resume()).json()).toEqual({ resumed: commenters.length });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toHaveLength(commenters.length);
    expect((await h.outbox()).filter((o) => o.status === "dead")).toHaveLength(0);
  });
});

describe("bug", () => {
  it("dead-letters the row and stops the run, scheduling nothing (the UI retry is api/runs)", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    platform.failNext(isType("comment.reply"), bugError);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("needs_attention");
    const [dead] = await h.outbox(run!.id);
    expect(dead!.status).toBe("dead");
    expect(dead!.error_class).toBe("bug");
    expect(await h.jobs()).toHaveLength(0); // no advance scheduled
    expect(h.sentTexts()).toEqual([]);
  });

  it("dead-letters a row with no adapter for its platform", async () => {
    const noInstagram = await createEngine({ adapterLookup: (() => undefined) as AdapterLookup });
    await noInstagram.createAutomation(BLOCKING_REPLY_PRICING);
    await noInstagram.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await noInstagram.runUntilIdle();
    const [run] = await noInstagram.runs();
    expect((await noInstagram.outbox(run!.id))[0]).toMatchObject({ status: "dead", error_class: "bug", error_detail: { code: "no_adapter" } });
    expect(run!.status).toBe("needs_attention");
  });

  it("leaves a row `sending` for the sweep when the adapter throws instead of answering", async () => {
    const throwing: PlatformAdapter = { send: async () => { throw new Error("socket hang up"); }, reconcile: async () => ({ kind: "absent" }) };
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    expect(await h.sendBatch("comment_reply", { adapter: throwing })).toMatchObject({ claimed: 1, lost: 1 }); // the batch goes on
    expect((await h.outbox())[0]!.status).toBe("sending"); // the call may have happened: the sweep's to reconcile
    expect((await h.accountQueue("outbox:comment_reply")).pending_count).toBe(1);
  });
});


describe("rate limits and the retry budget", () => {
  const rateLimit: AdapterError = { errorClass: "retryable", code: "32", message: "rate limited", pause: { secs: 60 } };
  const answering = (error: AdapterError, onSend?: () => void): PlatformAdapter => ({
    send: async () => { onSend?.(); return err(error); },
    reconcile: async () => ({ kind: "absent" }),
  });
  /** Two comment replies of one awaiting run, row A due before row B, the counter set to match. */
  const twoReplies = async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const a = await insertOutboxRow(h.db, run, { dueInSecs: -2, payload: { text: "a", comment_id: "c1" } });
    const b = await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "b", comment_id: "c2" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 2, dueInSecs: -1 });
    return { run, a, b };
  };

  it("stops the batch on a rate limit: the batch-mate is not sent into the limit", async () => {
    await twoReplies();
    let calls = 0;
    expect(await h.sendBatch("comment_reply", { adapter: answering(rateLimit, () => { calls += 1; }) })).toMatchObject({ claimed: 2, rate_limited: 1 });
    expect(calls).toBe(1);
    expect((await h.accountQueue("outbox:comment_reply")).paused_until).not.toBeNull();
  });

  it("never shortens a re-auth pause with a rate-limit pause", async () => {
    const { a, b } = await twoReplies();
    const [rowA] = await h.claimOutboxAs("w1", 1); // two batches of one account in flight
    const [rowB] = await h.claimOutboxAs("w2", 1);
    expect([rowA!.id, rowB!.id]).toEqual([a.id, b.id]);
    expect(await h.sendRow(rowA!, answering(needsHumanError))).toBe("paused");
    expect(await h.sendRow(rowB!, answering(rateLimit))).toBe("rate_limited");
    expect(await h.accountQueue("outbox:comment_reply")).toMatchObject({ awaiting_reauth: true }); // the rate limit's pause sits beside it
    await advanceClock(h.db, 120);
    expect((await h.sendBatch("comment_reply")).claimed).toBe(0); // still waiting for re-auth
  });

  it(`gives up after ${RETRY_BUDGET_SECS / 60} minutes of failures, not after a handful of quick tries`, async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const row = await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "hi", comment_id: "c1" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 1, dueInSecs: -1 });
    const outage = answering({ errorClass: "retryable", code: "500", message: "boom" }); // no retryAfterSecs: the backoff applies
    let failingSecs = 0;
    for (let i = 0; i < 40; i++) {
      await h.sendBatch("comment_reply", { adapter: outage });
      const current = await outboxRow(h.db, row.id);
      if (current.status !== "queued") break;
      const wait = Math.ceil((current.next_attempt_at.getTime() - Date.now()) / 1000) + 1;
      failingSecs += wait;
      await advanceClock(h.db, wait);
    }
    expect(await outboxRow(h.db, row.id)).toMatchObject({ status: "failed", error_class: "retry_exhausted" });
    expect(failingSecs).toBeGreaterThanOrEqual(RETRY_BUDGET_SECS);
    expect(failingSecs).toBeLessThan(2 * RETRY_BUDGET_SECS);
  });

  it("starts a fresh budget when the row is requeued (re-auth, reconcile)", async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const row = await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "hi", comment_id: "c1" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 1, dueInSecs: -1 });
    await h.sendBatch("comment_reply", { adapter: answering(retryableError) });
    await advanceClock(h.db, RETRY_BUDGET_SECS); // failing for the whole budget already
    await query(h.db, `update outbox_actions set retrying_since = null where id = $1`, [row.id]); // what requeue does
    await h.sendBatch("comment_reply", { adapter: answering(retryableError) });
    expect((await outboxRow(h.db, row.id)).status).toBe("queued"); // a new run of failures, not the old one
  });
});

describe("a row that throws", () => {
  const twoReplies = async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const a = await insertOutboxRow(h.db, run, { dueInSecs: -2, payload: { text: "a", comment_id: "c1" } });
    await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "b", comment_id: "c2" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 2, dueInSecs: -1 });
    return a;
  };

  it("before the call: backs off, lets its batch-mates go, and is dead-lettered once capped", async () => {
    const removeFault = await failOutboxUpdates(h.db, `NEW.status = 'sending' and NEW.payload->>'text' = 'a'`, "pre-call fault");
    try {
      const a = await twoReplies();
      expect(await h.sendBatch("comment_reply")).toMatchObject({ claimed: 2, failed_before_call: 1, done: 1 });
      expect(h.sentTexts("comment.reply")).toEqual(["b"]);
      expect((await outboxRow(h.db, a.id)).next_attempt_at.getTime()).toBeGreaterThan(Date.now()); // not first in line any more
      await query(h.db, `update outbox_actions set attempts = $2, next_attempt_at = now() where id = $1`, [a.id, MAX_SEND_ATTEMPTS - 1]);
      await query(h.db, `update account_queues set next_due_at = now() where queue = 'outbox:comment_reply'`);
      expect(await h.sendBatch("comment_reply")).toMatchObject({ claimed: 1, dead: 1 });
      expect(await outboxRow(h.db, a.id)).toMatchObject({ status: "dead", error_class: "bug" });
    } finally {
      await removeFault();
    }
  });

  it("while recording a sent verdict, three times: the row stays `sending` for the sweep, and the batch goes on", async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const row = await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "hi", comment_id: "c1" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 1, dueInSecs: -1 });
    const removeFault = await failOutboxUpdates(h.db, `NEW.status = 'done'`, "database down", 3);
    try {
      expect(await h.sendBatch("comment_reply")).toMatchObject({ claimed: 1, lost: 1 });
      expect((await outboxRow(h.db, row.id)).status).toBe("sending"); // the call happened: only a read-back can tell
    } finally {
      await removeFault();
    }
  });

  it("while recording a sent verdict: the write is tried again, so a delivered message is recorded done", async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const row = await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "hi", comment_id: "c1" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 1, dueInSecs: -1 });
    const removeFault = await failOutboxUpdates(h.db, `NEW.status = 'done'`, "transient", 1);
    try {
      expect(await h.sendBatch("comment_reply")).toMatchObject({ done: 1 });
      expect(h.sentTexts("comment.reply")).toEqual(["hi"]);
      expect((await outboxRow(h.db, row.id)).status).toBe("done");
    } finally {
      await removeFault();
    }
  });
});

describe("rate limits are not failures", () => {
  const hourlyRateLimit: AdapterError = { errorClass: "retryable", code: "613", message: "rate limited", retryAfterSecs: 3600, pause: { secs: 3600 } };
  const answering = (error: AdapterError, onSend?: () => void): PlatformAdapter => ({
    send: async () => { onSend?.(); return err(error); },
    reconcile: async () => ({ kind: "absent" }),
  });

  it("keeps a private reply rate-limited twice across an hour-long reset: the pause does not spend the retry budget", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    expect(await h.sendBatch("dm", { adapter: answering(hourlyRateLimit) })).toMatchObject({ rate_limited: 1 });
    await advanceClock(h.db, 3601); // the platform's stated reset
    expect(await h.sendBatch("dm", { adapter: answering(hourlyRateLimit) })).toMatchObject({ rate_limited: 1 }); // the shared quota is still used up
    expect((await h.outbox()).find((o) => o.action_type === "dm.private_reply")).toMatchObject({ status: "queued" });
  });

  it("pauses the class and stops the batch even for a row whose retry budget is already spent", async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const a = await insertOutboxRow(h.db, run, { dueInSecs: -2, payload: { text: "a", comment_id: "c1" } });
    await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "b", comment_id: "c2" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 2, dueInSecs: -1 });
    await query(h.db, `update outbox_actions set retrying_since = now() - interval '31 minutes' where id = $1`, [a.id]); // failing for long already
    let calls = 0;
    await h.sendBatch("comment_reply", { adapter: answering(hourlyRateLimit, () => { calls += 1; }) });
    expect(calls).toBe(1); // the batch-mate is not sent into the limit
    expect((await h.accountQueue("outbox:comment_reply")).paused_until).not.toBeNull();
    expect((await outboxRow(h.db, a.id)).status).toBe("queued"); // a rate limit is a wait, not a failure
  });

  it(`still fails a row rate-limited on its ${MAX_SEND_ATTEMPTS}th claim: the claim cap holds when the budget does not`, async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    const row = await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "a", comment_id: "c1" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 1, dueInSecs: -1 });
    await query(h.db, `update outbox_actions set attempts = $1 where id = $2`, [MAX_SEND_ATTEMPTS - 1, row.id]);
    expect(await h.sendBatch("comment_reply", { adapter: answering(hourlyRateLimit) })).toMatchObject({ rate_limited: 1 });
    expect(await outboxRow(h.db, row.id)).toMatchObject({ status: "failed", error_class: "retry_exhausted" });
    expect((await h.accountQueue("outbox:comment_reply")).paused_until).not.toBeNull(); // the class still waits for the reset
  });

  it("keeps a class's rate-limit pause through a token error and the re-auth that follows", async () => {
    const run = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" });
    await insertOutboxRow(h.db, run, { dueInSecs: -1, payload: { text: "a", comment_id: "c1" } });
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pending: 1, dueInSecs: -1 });
    const rateLimitedUntil = new Date(Date.now() + 3600_000);
    await setAccountQueue(h.db, "outbox:dm", ACCOUNT, { pending: 0, pausedUntil: rateLimitedUntil }); // no DMs for an hour
    expect(await h.sendBatch("comment_reply", { adapter: answering(needsHumanError) })).toMatchObject({ paused: 1 });
    expect(await h.accountQueue("outbox:dm")).toMatchObject({ paused_until: rateLimitedUntil, awaiting_reauth: true });
    expect((await h.app.inject({ method: "POST", url: `/accounts/${ACCOUNT.id}/resume`, payload: { access_token: "new" } })).statusCode).toBe(200);
    expect(await h.accountQueue("outbox:dm")).toMatchObject({ paused_until: rateLimitedUntil, awaiting_reauth: false });
  });
});
