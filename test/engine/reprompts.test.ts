// Reprompts: a side effect of a wait, not a step. One reprompt per burst of misses, max and after_max, and the
// guarantees: the run never leaves its wait for a reprompt, and a reprompt never goes out after its wait is over,
// however the row got back into the queue (an answer, a timeout, a retry after a 5xx, a needs-human pause).
import { describe, expect, it } from "vitest";
import { resumeAccount } from "../../src/api/commands.js";
import { pauseAccountQueue } from "../../src/db/queues.js";
import { LINK_TEXT, PRICING_DEFINITION, REPROMPT_TEXT, pricingFunnel, secondsFromNow } from "../support/builders.js";
import { advanceClock, backdate } from "../support/clock.js";
import { ACCOUNT, queueKeyOf } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import { bugError, gatedAdapter, isDmText, needsHumanError, retryableError, sentOk } from "../support/fake-platform.js";

const h = await createEngine();

const HOURS_48 = 48 * 3600;
const isReprompt = isDmText(REPROMPT_TEXT);

/** A miss, then the reprompt claimed by a sender and stopped mid-call (`sending`) until `release()`. */
const repromptMidCall = async (answer: Parameters<typeof gatedAdapter>[0]) => {
  await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
  await h.runJobsUntilIdle();
  const [row] = await h.claimOutboxAs("w1", 1, "dm");
  expect(row!.payload["reprompt"]).toBe(true);
  const gated = gatedAdapter(answer);
  const call = h.sendRow(row!, gated.adapter);
  await gated.entered; // the row is `sending` now
  return { row: row!, release: gated.release, call };
};

describe("asking again", () => {
  it("queues one reprompt for a miss and keeps the run waiting; the email then completes it", async () => {
    const run = await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toEqual([REPROMPT_TEXT]);
    expect((await h.run(run.id)).status).toBe("waiting");
    expect(await h.jobs()).toHaveLength(1);

    await h.receiveDm({ mid: "m2", text: "ok bob@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("dm.send").at(-1)).toBe(LINK_TEXT("bob@example.com"));
  });

  it("renders the reprompt against the contact", async () => {
    await h.startFunnel(pricingFunnel({ wait: { on_no_match: { reprompt: "Just your email please, {{ user.username }}!", max: 2, after_max: "end" } } }),
      { id: "c1", text: "pricing", from: "u1", username: "alice" });
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toEqual(["Just your email please, alice!"]);
  });

  it("answers a burst of misses with one reprompt", async () => {
    const run = await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "nope", from: "u1", at: secondsFromNow(1) });
    await h.receiveDm({ mid: "m2", text: "nope again", from: "u1", at: secondsFromNow(2) });
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toEqual([REPROMPT_TEXT]);
    expect((await h.run(run.id)).vars["__reprompts"]).toEqual({ s3: 1 });
    expect((await h.event("m1"))!.consumed_by_run_id).toBe(run.id);
    expect((await h.event("m2"))!.consumed_by_run_id).toBe(run.id);
    // The second reprompt is still there for a later miss.
    await h.receiveDm({ mid: "m3", text: "still nope", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toHaveLength(2);
  });

  it("answers a miss that arrives while the reprompt is mid-call with that same reprompt", async () => {
    const run = await h.startFunnel();
    const reprompt = await repromptMidCall(sentOk());
    await h.receiveDm({ mid: "m2", text: "huh, what email?", from: "u1" });
    await h.runJobsUntilIdle();
    reprompt.release();
    expect(await reprompt.call).toBe("done");
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    expect((await h.run(run.id)).vars["__reprompts"]).toEqual({ s3: 1 });
    expect((await h.event("m2"))!.consumed_by_run_id).toBe(run.id);
  });

  it("ends the run on the miss after max with after_max: end", async () => {
    const run = await h.startFunnel();
    for (const mid of ["m1", "m2", "m3"]) {
      await h.receiveDm({ mid, text: "nope", from: "u1" });
      await h.runUntilIdle();
    }
    expect(await h.run(run.id)).toMatchObject({ status: "completed", error: { after_max: "s3" } });
    expect(h.sentTexts("dm.send")).toHaveLength(2); // max: 2 reprompts
  });

  it("keeps waiting after max with after_max: keep_waiting, consuming nothing", async () => {
    const run = await h.startFunnel(pricingFunnel({ wait: { on_no_match: { reprompt: REPROMPT_TEXT, max: 2, after_max: "keep_waiting" } } }));
    for (const mid of ["m1", "m2", "m3"]) {
      await h.receiveDm({ mid, text: "nope", from: "u1" });
      await h.runUntilIdle();
    }
    expect((await h.run(run.id)).status).toBe("waiting");
    expect(h.sentTexts("dm.send")).toHaveLength(2);
    expect((await h.event("m3"))!.consumed_by_run_id).toBeNull();
    expect(await h.jobs()).toHaveLength(1); // still armed at the timeout
    await h.receiveDm({ mid: "m4", text: "frank@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
  });
});

describe("a reprompt never goes out after its wait", () => {
  it("withdraws a queued reprompt when the user answers first", async () => {
    const run = await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runJobsUntilIdle(); // planned, no sender yet
    const reprompt = (await h.outbox(run.id)).find((o) => o.step_id === "s3")!;
    expect(reprompt.status).toBe("queued");
    expect((await h.run(run.id)).status).toBe("waiting");

    await h.receiveDm({ mid: "m2", text: "bob@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect((await h.outbox(run.id)).find((o) => o.id === reprompt.id)!.status).toBe("cancelled");
    expect(h.sentTexts("dm.send")).toEqual([LINK_TEXT("bob@example.com")]);
  });

  it("withdraws a reprompt a sender holds under its lease: the sender's call is lost, nothing is sent", async () => {
    await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runJobsUntilIdle();
    const [row] = await h.claimOutboxAs("w1", 1, "dm");
    await h.receiveDm({ mid: "m2", text: "bob@example.com", from: "u1" });
    await h.runJobsUntilIdle(); // the matcher withdraws the leased reprompt (and takes its token)
    expect(await h.sendRow(row!)).toBe("lost");
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).not.toContain(REPROMPT_TEXT);
  });

  it("withdraws a reprompt that was mid-call when the user answered and comes back after a 5xx", async () => {
    const run = await h.startFunnel();
    const reprompt = await repromptMidCall({ ok: false, error: retryableError });
    await h.receiveDm({ mid: "m2", text: "bob@example.com", from: "u1" });
    await h.runJobsUntilIdle(); // the answer is taken; the link DM is queued
    reprompt.release();
    expect(await reprompt.call).toBe("retry_scheduled");
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("dm.send")).toEqual([LINK_TEXT("bob@example.com")]);
    expect((await h.outbox(run.id)).find((o) => o.id === reprompt.row.id)!.status).toBe("cancelled");
  });

  it("withdraws a reprompt that was mid-call when the wait timed out and comes back after a 5xx", async () => {
    // A one-hour wait: past 24 h the DM window would close and the outbound policy, not the closed wait, would refuse it.
    const run = await h.startFunnel(pricingFunnel({ wait: { timeout_secs: 3600 } }));
    const reprompt = await repromptMidCall({ ok: false, error: retryableError });
    await advanceClock(h.db, 3601);
    await h.runJobsUntilIdle(); // the deadline job ends the run
    reprompt.release();
    expect(await reprompt.call).toBe("retry_scheduled");
    await advanceClock(h.db, 60); // the retry's backoff passes
    expect(await h.sendRow((await h.claimOutboxAs("w2", 1, "dm"))[0]!)).toBe("withdrawn");
    await h.runUntilIdle();
    expect((await h.run(run.id)).error).toMatchObject({ timeout: "s3" });
    expect((await h.outbox(run.id)).find((o) => o.id === reprompt.row.id)!.status).toBe("cancelled");
    expect(h.sentTexts("dm.send")).not.toContain(REPROMPT_TEXT);
  });

  it("withdraws a reprompt held by a needs-human pause past the deadline, even when a sender runs before the advancer", async () => {
    // A one-hour wait, so the 24 h DM window is still open when the sender looks: what refuses the reprompt is the
    // closed wait, not the outbound policy (past 24 h the policy would fail it as window_closed first).
    const run = await h.startFunnel(pricingFunnel({ wait: { timeout_secs: 3600 } }));
    h.platform.failNext(isReprompt, needsHumanError);
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("paused_account");
    await advanceClock(h.db, 3601);
    await resumeAccount(h.db, ACCOUNT.id);
    expect(await h.sendRow((await h.claimOutboxAs("w1", 1, "dm"))[0]!)).toBe("withdrawn"); // the sender first
    await h.runUntilIdle();
    expect((await h.run(run.id)).error).toMatchObject({ timeout: "s3" });
    expect(h.sentTexts("dm.send")).not.toContain(REPROMPT_TEXT);
  });

  it("keeps the run waiting while its reprompt is stuck in a paused queue; the timeout still fires and withdraws it", async () => {
    const run = await h.startFunnel(pricingFunnel({ wait: { on_timeout: { goto: "s5" } }, extraSteps: [{ id: "s5", type: "comment.reply", text: "Still here if you need pricing!" }] }));
    await h.withTx((tx) => pauseAccountQueue(tx, queueKeyOf(), "outbox:dm", secondsFromNow(7 * 24 * 3600)));
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runUntilIdle();
    const reprompt = (await h.outbox(run.id)).find((o) => o.step_id === "s3")!;
    expect(reprompt.status).toBe("queued");
    expect((await h.run(run.id)).status).toBe("waiting");
    expect((await h.jobs()).map((j) => j.kind)).toEqual(["advance"]); // the deadline is armed

    await advanceClock(h.db, HOURS_48 + 1);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect((await h.stepRow(run.id, "s3")).status).toBe("expired");
    expect(h.sentTexts("comment.reply")).toEqual(["Sent you a DM, user!", "Still here if you need pricing!"]);
    expect((await h.outbox(run.id)).find((o) => o.id === reprompt.id)!.status).toBe("cancelled");
  });
});

describe("a reprompt never stops the run", () => {
  it("keeps the run waiting when the reprompt goes dead, and the UI does not retry it", async () => {
    const run = await h.startFunnel();
    h.platform.failNext(isReprompt, bugError);
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    const dead = (await h.outbox(run.id)).find((o) => o.status === "dead")!;
    expect((await h.app.inject({ method: "POST", url: `/outbox/${dead.id}/retry` })).statusCode).toBe(404);
    await h.receiveDm({ mid: "m2", text: "bob@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
  });

  it.each(["sender", "advancer"] as const)("takes an answer given during a needs-human pause after resume, %s first", async (first) => {
    // A late reprompt (sent after the pause) must not move the reply boundary past the answer the user already gave.
    const run = await h.startFunnel();
    h.platform.failNext(isReprompt, needsHumanError);
    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("paused_account");
    await advanceClock(h.db, 10 * 60); // the comment and the question were 10 minutes ago
    await h.receiveDm({ mid: "m2", text: "bob@example.com", from: "u1", at: secondsFromNow(-5 * 60) }); // answered 5 minutes ago
    await h.runUntilIdle();
    await resumeAccount(h.db, ACCOUNT.id);
    if (first === "sender") await h.sendBatch("dm");
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
  });
});

describe("the reply boundary", () => {
  it("does not count a DM written before the comment as a miss of the question asked after it", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveDm({ mid: "m0", text: "hi there", from: "u1", at: secondsFromNow(-10) });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("waiting");
    expect(h.sentTexts("dm.send")).not.toContain(REPROMPT_TEXT);
    expect((await h.event("m0"))!.consumed_by_run_id).toBeNull();
  });
});
