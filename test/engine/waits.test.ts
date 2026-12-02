// Waits: wait.message / wait.any / wait.all / wait.delay, timeouts, and (a0): answers that arrived before the wait's
// rows existed (before the run reached the step, or while the account was paused).
import { describe, expect, it } from "vitest";
import { query } from "../../src/db/pool.js";
import { LINK_TEXT, PRICING_DEFINITION, onComment, pricingFunnel, secondsFromNow } from "../support/builders.js";
import { advanceClock } from "../support/clock.js";
import { ACCOUNT } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import { isType, needsHumanError } from "../support/fake-platform.js";

const h = await createEngine();

const HOURS_48 = 48 * 3600;
const dmOrComment = (kind: "wait.any" | "wait.all", extra: Record<string, unknown> = {}) => onComment([
  { id: "s1", type: "dm.send", text: "reply by DM and/or comment" },
  { id: "s2", type: kind, conditions: [{ kind: "message" }, { kind: "comment" }], ...extra },
  { id: "s3", type: "comment.reply", text: "got it", next: "s6" },
  { id: "s4", type: "comment.reply", text: "got your comment", next: "s6" },
  { id: "s5", type: "comment.reply", text: "timed out" },
  { id: "s6", type: "end" },
], "start");

describe("wait.message", () => {
  it("expires at its timeout and takes on_timeout", async () => {
    const run = await h.startFunnel(pricingFunnel({
      wait: { timeout_secs: HOURS_48, on_timeout: { goto: "s5" }, on_no_match: undefined },
      extraSteps: [{ id: "s5", type: "comment.reply", text: "Still here if you need pricing!" }],
    }));
    expect(run.status).toBe("waiting");
    await advanceClock(h.db, HOURS_48 + 1);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["Sent you a DM, user!", "Still here if you need pricing!"]);
    expect((await h.stepRow(run.id, "s3")).status).toBe("expired");
  });

  it("does not expire a moment before its timeout", async () => {
    const run = await h.startFunnel();
    await advanceClock(h.db, HOURS_48 - 60);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
  });

  it("only takes a reply that satisfies its `matches` predicate", async () => {
    const run = await h.startFunnel(onComment([
      { id: "s1", type: "comment.reply", text: "say yes or no" },
      { id: "s2", type: "wait.message", matches: { contains: ["event.text", "yes"] } },
      { id: "s3", type: "comment.reply", text: "great" },
    ], "pricing"));
    await h.receiveDm({ mid: "m1", text: "no", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    await h.receiveDm({ mid: "m2", text: "YES please", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
  });
});

describe("(a0): answers stored before the wait could take them", () => {
  it("takes a reply that arrived before the run reached the wait", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1", at: new Date() });
    // Ingested before the worker runs once: the run does not exist yet. It is a second "later" than the comment;
    // the private reply that opens the wait goes out after it, so only the boundary's 60 s grace admits it.
    await h.receiveDm({ mid: "m1", text: "carol@example.com", from: "u1", at: secondsFromNow(1) });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run).toMatchObject({ status: "completed" });
    expect(run!.vars["email"]).toBe("carol@example.com");
  });

  it("takes a DM that arrived while the account was paused, after re-auth", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    h.platform.failNext(isType("dm.private_reply"), needsHumanError);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("paused_account");

    expect(await h.receiveDm({ mid: "m1", text: "grace@example.com", from: "u1" })).toBe(1); // stored although the account is paused
    await h.runUntilIdle();
    expect((await h.run(run!.id)).status).toBe("paused_account");
    expect(await h.event("m1")).toMatchObject({ consumed_by_run_id: null }); // filed under the contact, nothing waiting yet
    expect((await h.event("m1"))!.contact_id).not.toBeNull();

    await h.app.inject({ method: "POST", url: `/accounts/${ACCOUNT.id}/resume`, payload: { access_token: "new" } });
    await h.runUntilIdle();
    expect((await h.run(run!.id)).vars["email"]).toBe("grace@example.com");
    expect(h.sentTexts("dm.send")).toEqual([LINK_TEXT("grace@example.com")]);
  });
});

describe("wait.all", () => {
  it("moves on only when every condition is satisfied", async () => {
    const run = await h.startFunnel(dmOrComment("wait.all"), { id: "c1", text: "start", from: "u1" });
    expect((await h.runSteps(run.id)).filter((s) => s.status === "waiting").map((s) => s.step_id)).toEqual(["s2.00.message", "s2.01.comment"]);

    await h.receiveDm({ mid: "m1", text: "here is my DM", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting"); // one of two: still waiting
    expect((await h.stepRow(run.id, "s2.00.message")).status).toBe("done");
    expect(await h.jobs()).toHaveLength(1);

    await h.receiveComment({ id: "c2", text: "and my comment", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["got it"]);
  });

  it("takes both answers stored before its rows existed in one pass", async () => {
    await h.createAutomation(dmOrComment("wait.all"));
    await h.receiveComment({ id: "c1", text: "start", from: "u1" });
    await h.receiveDm({ mid: "m1", text: "here is my DM", from: "u1", at: secondsFromNow(1) });
    await h.receiveComment({ id: "c2", text: "and my comment", from: "u1", at: secondsFromNow(2) });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("completed");
    expect((await h.event("m1"))!.consumed_by_run_id).toBe(run!.id);
    expect((await h.event("c2"))!.consumed_by_run_id).toBe(run!.id);
  });

  it("times out even when one condition was already satisfied", async () => {
    const run = await h.startFunnel(dmOrComment("wait.all", { timeout_secs: 3600, on_timeout: { goto: "s5" } }), { id: "c1", text: "start", from: "u1" });
    await h.receiveDm({ mid: "m1", text: "DM only", from: "u1" });
    await h.runUntilIdle();
    await advanceClock(h.db, 3601);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["timed out"]);
    expect((await h.stepRow(run.id, "s2.01.comment")).status).toBe("expired");
  });
});

describe("wait.any", () => {
  it("takes the first answer, cancels the sibling row and follows its branch", async () => {
    const run = await h.startFunnel(dmOrComment("wait.any", { branches: { message: "s3", comment: "s4" } }), { id: "c1", text: "start", from: "u1" });
    await h.receiveComment({ id: "c2", text: "here is my comment", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["got your comment"]);
    expect((await h.stepRow(run.id, "s2.01.comment")).status).toBe("done");
    expect((await h.stepRow(run.id, "s2.00.message")).status).toBe("cancelled");
  });

  it("takes on_timeout when nothing answers", async () => {
    const run = await h.startFunnel(dmOrComment("wait.any", { timeout_secs: 3600, on_timeout: { goto: "s5" } }), { id: "c1", text: "start", from: "u1" });
    await advanceClock(h.db, 3601);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["timed out"]);
  });

  it("treats a timer condition reaching its time as an answer, not a timeout", async () => {
    const run = await h.startFunnel(onComment([
      { id: "s1", type: "wait.any", conditions: [{ kind: "message" }, { kind: "timer", secs: 600 }], branches: { message: "s2", timer: "s3" }, timeout_secs: 3600, on_timeout: "end" },
      { id: "s2", type: "comment.reply", text: "you wrote" },
      { id: "s3", type: "comment.reply", text: "ten minutes passed" },
    ], "start"), { id: "c1", text: "start", from: "u1" });
    expect((await h.jobs())[0]!.run_at.getTime()).toBeLessThan(Date.now() + 601_000); // armed at the timer, not the timeout
    await advanceClock(h.db, 601);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["ten minutes passed"]);
  });
});

describe("wait.delay", () => {
  it("continues when the delay has passed", async () => {
    const run = await h.startFunnel(onComment([{ id: "s1", type: "wait.delay", secs: 3600 }, { id: "s2", type: "comment.reply", text: "delayed reply" }]));
    expect(run.status).toBe("waiting");
    await advanceClock(h.db, 3601);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["delayed reply"]);
  });

  it("is still waiting before the delay has passed", async () => {
    const run = await h.startFunnel(onComment([{ id: "s1", type: "wait.delay", secs: 3600 }, { id: "s2", type: "comment.reply", text: "delayed reply" }]));
    await advanceClock(h.db, 3500);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    expect(h.sentTexts("comment.reply")).toEqual([]);
    expect(await query(h.db, `select 1 from jobs`)).toHaveLength(1);
  });
});

describe("wait.any is first-wins", () => {
  const firstWins = (conditions: unknown[], branches: Record<string, string>) => onComment([
    { id: "s1", type: "comment.reply", text: "reply by DM or comment" },
    { id: "s2", type: "wait.any", conditions, branches, timeout_secs: 48 * 3600 },
    { id: "s3", type: "comment.reply", text: "branch A", next: "s5" },
    { id: "s4", type: "comment.reply", text: "branch B", next: "s5" },
    { id: "s5", type: "end" },
  ], "start");

  it("follows the condition met first, though a later event matched a sibling before the advance ran", async () => {
    await h.startFunnel(firstWins([{ kind: "message" }, { kind: "comment" }], { message: "s3", comment: "s4" }), { id: "c1", text: "start", from: "u1" });
    await h.receiveComment({ id: "c2", text: "here is my comment", from: "u1", at: secondsFromNow(1) });
    await h.receiveDm({ mid: "m1", text: "and a DM", from: "u1", at: secondsFromNow(2) });
    await h.runJobBatchAs("w1"); // both match jobs in one batch: the advance they schedule comes in the next one
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["reply by DM or comment", "branch B"]);
    expect((await h.event("m1"))!.consumed_by_run_id).toBeNull(); // the wait was over: the DM was not its to take
  });

  it("keeps a reply given before the timer's deadline, though the advance runs after it", async () => {
    const run = await h.startFunnel(firstWins([{ kind: "timer", secs: 3600 }, { kind: "message" }], { timer: "s3", message: "s4" }), { id: "c1", text: "start", from: "u1" });
    await h.receiveDm({ mid: "m1", text: "I am here", from: "u1", at: secondsFromNow(1) });
    await h.runJobBatchAs("w1"); // the matcher takes the reply; the advance is not run yet
    await advanceClock(h.db, 3601); // a backlog: the advance runs after the timer's deadline
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["reply by DM or comment", "branch B"]);
    expect((await h.stepRow(run.id, "s2.00.timer")).status).toBe("cancelled");
  });
});
