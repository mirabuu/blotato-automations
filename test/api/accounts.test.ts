// The account API (re-auth resume), health, and how the routes answer bad input.
import { describe, expect, it } from "vitest";
import { buildServer } from "../../src/api/server.js";
import { createPool } from "../../src/db/pool.js";
import { query } from "../../src/db/pool.js";
import { onComment } from "../support/builders.js";
import { ACCOUNT, ACCOUNT_B, untilSessionsWaitOnLocks } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import { allowCounterDrift } from "../support/expect.js";
import { gatedAdapter, needsHumanError, recordingLog } from "../support/fake-platform.js";
import { accountQueueRow, insertRun, setAccountQueue } from "../support/rows.js";

const h = await createEngine();
const resume = (accountId: string, payload: Record<string, unknown> = {}) => h.app.inject({ method: "POST", url: `/accounts/${accountId}/resume`, payload });

/** The account lost its token: a run paused from `waiting`, its queues paused until re-auth. */
const pausedAccount = async () => {
  allowCounterDrift(); // the queues are set by hand
  const run = await insertRun(h.db, { status: "paused_account" });
  await query(h.db, `update runs set paused_from = 'waiting' where id = $1`, [run.id]);
  await setAccountQueue(h.db, "outbox:dm", ACCOUNT, { awaitingReauth: true, dueInSecs: 3600 });
  return run;
};

describe("POST /accounts/:id/resume", () => {
  it("stores the new token, returns its paused runs to where they were, and unpauses its queues", async () => {
    const run = await pausedAccount();
    expect((await resume(ACCOUNT.id, { access_token: "tok_new" })).json()).toEqual({ resumed: 1 });
    expect(await query(h.db, `select access_token from social_accounts where id = $1`, [ACCOUNT.id])).toEqual([{ access_token: "tok_new" }]);
    expect(await h.run(run.id)).toMatchObject({ status: "waiting", paused_from: null });
    expect((await h.jobs()).map((j) => [j.kind, j.run_id])).toEqual([["advance", run.id]]); // the advancer re-derives
    const dm = await accountQueueRow(h.db, "outbox:dm");
    expect(dm!.awaiting_reauth).toBe(false);
    expect(dm!.next_due_at.getTime()).toBeLessThanOrEqual(Date.now());
  });

  it("keeps the old token when none is given", async () => {
    await pausedAccount();
    await resume(ACCOUNT.id);
    expect(await query(h.db, `select access_token from social_accounts where id = $1`, [ACCOUNT.id])).toEqual([{ access_token: "tok" }]);
  });

  it("touches only that account", async () => {
    await pausedAccount();
    expect((await resume(ACCOUNT_B.id)).json()).toEqual({ resumed: 0 });
    expect((await h.runs()).map((r) => r.status)).toEqual(["paused_account"]);
    expect((await accountQueueRow(h.db, "outbox:dm"))!.awaiting_reauth).toBe(true);
  });
});

describe("resume racing the sender", () => {
  /** A comment-triggered DM, planned and queued (the private reply). */
  const queuedDm = async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "dm.send", text: "hi" }]));
    await h.receiveComment({ id: "c1", text: "hi", from: "u1" });
    await h.runJobsUntilIdle();
  };

  it("does not let a token error from a call made with the old token disconnect the account just re-authorised", async () => {
    await queuedDm();
    const gate = gatedAdapter({ ok: false, error: needsHumanError });
    const batch = h.sendBatch("dm", { adapter: gate.adapter }); // the call goes out with the old token
    await gate.entered;
    try {
      expect((await resume(ACCOUNT.id, { access_token: "tok_new" })).statusCode).toBe(200); // the user re-authorises
    } finally {
      gate.release(); // the old token's call now answers 190
    }
    await batch;
    expect(await query(h.db, `select access_token from social_accounts where id = $1`, [ACCOUNT.id])).toEqual([{ access_token: "tok_new" }]);
    expect((await h.runs()).map((r) => r.status)).toEqual(["awaiting_action"]);
    expect((await h.outbox()).map((o) => [o.status, o.error_class])).toEqual([["queued", "stale_token"]]); // sent again with the new token
    await h.runUntilIdle();
    expect(h.sentTexts()).toEqual(["hi"]);
  });

  it("does not deadlock with the sender's re-auth pause: both take the account row first", async () => {
    await queuedDm();
    const gate = gatedAdapter({ ok: false, error: needsHumanError });
    const batch = h.sendBatch("dm", { adapter: gate.adapter });
    await gate.entered;
    // A third session holds the account row for a moment, so resume and the sender's verdict both queue on it:
    // the interleaving that deadlocked when the verdict took the account row last.
    const blocker = await h.db.connect();
    try {
      await blocker.query("begin");
      await blocker.query(`select 1 from social_accounts where id = $1 for update`, [ACCOUNT.id]);
      const resumed = resume(ACCOUNT.id, { access_token: "tok_new" });
      await untilSessionsWaitOnLocks(h.db, 1);
      gate.release();
      await untilSessionsWaitOnLocks(h.db, 2);
      await blocker.query("commit");
      const [resumeResult, batchResult] = await Promise.allSettled([resumed, batch]);
      expect(resumeResult).toMatchObject({ status: "fulfilled", value: { statusCode: 200 } });
      expect(batchResult.status).toBe("fulfilled");
    } finally {
      gate.release();
      await blocker.query("rollback").catch(() => undefined);
      blocker.release();
    }
    expect(await query(h.db, `select access_token from social_accounts where id = $1`, [ACCOUNT.id])).toEqual([{ access_token: "tok_new" }]);
  });

  it("answers 200 to a resume without a body: the token is optional", async () => {
    expect((await h.app.inject({ method: "POST", url: `/accounts/${ACCOUNT.id}/resume` })).json()).toEqual({ resumed: 0 });
  });

  it("keeps a rate-limit pause the platform set: only re-auth pauses are lifted", async () => {
    allowCounterDrift();
    const resetAt = new Date(Date.now() + 3600_000);
    await setAccountQueue(h.db, "outbox:comment_reply", ACCOUNT, { pausedUntil: resetAt, awaitingReauth: true }); // both at once
    await setAccountQueue(h.db, "outbox:dm", ACCOUNT, { awaitingReauth: true });
    await resume(ACCOUNT.id, { access_token: "tok_new" });
    expect(await accountQueueRow(h.db, "outbox:comment_reply")).toMatchObject({ paused_until: resetAt, awaiting_reauth: false });
    expect(await accountQueueRow(h.db, "outbox:dm")).toMatchObject({ paused_until: null, awaiting_reauth: false });
  });
});

describe("error answers", () => {
  it("answers 500 with a generic message: hosts, tables and stacks stay in the log", async () => {
    const recorded = recordingLog();
    const broken = createPool("postgres://localhost:1/nowhere", recorded.log);
    const app = await buildServer(broken, recorded.log);
    try {
      const res = await app.inject({ method: "GET", url: "/runs/r1" });
      expect(res.statusCode).toBe(500);
      expect(res.json()).toEqual({ error: "internal error" });
      expect(recorded.records.some((r) => r.level === "error" && r.message === "request failed")).toBe(true);
    } finally {
      await app.close();
      await broken.end();
    }
  });
});

describe("plumbing", () => {
  it("GET /health answers ok", async () => {
    expect((await h.app.inject({ method: "GET", url: "/health" })).json()).toEqual({ ok: true });
  });

  it.each(["/automations", "/events"])("POST %s answers 400 to malformed JSON, not 500 (a sender would retry a 5xx)", async (url) => {
    const res = await h.app.inject({ method: "POST", url, headers: { "content-type": "application/json" }, payload: "{not json" });
    expect(res.statusCode).toBe(400);
  });
});
