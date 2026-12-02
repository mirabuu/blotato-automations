// What each step does once the advancer reaches it: end, branch, set_vars, http.webhook (the internal queue), the
// on_error policies, the one private reply per comment, a DM-context comment.reply, the 20-step yield, and the
// status guards a job checks before planning anything.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { WebhookAdapter } from "../../src/adapters/webhook.js";
import type { AdapterLookup } from "../../src/adapters/types.js";
import { advanceRun } from "../../src/advancer/advancer.js";
import { query } from "../../src/db/pool.js";
import { MAX_STEPS_PER_JOB } from "../../src/advancer/advancer.js";
import { BLOCKING_REPLY_PRICING, onComment, onDm, PRICING_DEFINITION } from "../support/builders.js";
import { advanceClock } from "../support/clock.js";
import { createEngine } from "../support/engine.js";
import { bugError, isType, platform } from "../support/fake-platform.js";

const h = await createEngine();

// A second engine whose internal platform (`blotato`) is the real WebhookAdapter over a stub fetch.
const webhookCalls: Array<{ url: string; headers: Record<string, string>; body: unknown }> = [];
let webhookStatus = 200;
const stubFetch = (async (url: string, init: RequestInit) => {
  webhookCalls.push({ url, headers: init.headers as Record<string, string>, body: JSON.parse(String(init.body)) });
  return new Response(null, { status: webhookStatus, statusText: `status ${webhookStatus}` });
}) as unknown as typeof fetch;
const webhookAdapter = new WebhookAdapter(stubFetch, async () => [{ address: "93.184.216.34" }]); // public DNS, no network
const w = await createEngine({ adapterLookup: ((p) => (p === "blotato" ? webhookAdapter : platform)) as AdapterLookup });

describe("steps that plan no action", () => {
  it("completes the run at an end step and closes its timeline row", async () => {
    const run = await h.startFunnel(onComment([{ id: "s1", type: "end" }, { id: "s2", type: "comment.reply", text: "never" }]));
    expect((await h.run(run.id)).status).toBe("completed");
    expect((await h.stepRow(run.id, "s1")).status).toBe("done");
    expect(h.sentTexts()).toEqual([]);
  });

  it.each([
    ["then", "pricing please", "you asked for pricing"],
    ["else", "hello", "hi there"],
  ])("follows a branch's %s on a predicate over the trigger", async (_side, text, reply) => {
    await h.startFunnel(onComment([
      { id: "s1", type: "branch", if: { contains: ["trigger.text", "pricing"] }, then: "s2", else: "s3" },
      { id: "s2", type: "comment.reply", text: "you asked for pricing", next: "s4" },
      { id: "s3", type: "comment.reply", text: "hi there" },
      { id: "s4", type: "end" },
    ]), { id: "c1", text, from: "u1" });
    expect(h.sentTexts("comment.reply")).toEqual([reply]);
  });

  it("renders set_vars into the run's vars, where a later template reads them", async () => {
    const run = await h.startFunnel(onComment([
      { id: "s1", type: "set_vars", vars: { greeting: "Hello {{ user.username | upper }}" } },
      { id: "s2", type: "comment.reply", text: "{{ vars.greeting }}!" },
    ]), { id: "c1", text: "hi", from: "u1", username: "ann" });
    expect((await h.run(run.id)).vars["greeting"]).toBe("Hello ANN");
    expect(h.sentTexts("comment.reply")).toEqual(["Hello ANN!"]);
  });

  it(`yields after ${MAX_STEPS_PER_JOB} steps in one job and finishes in the next`, async () => {
    const steps = Array.from({ length: MAX_STEPS_PER_JOB + 1 }, (_, i) => ({ id: `v${i}`, type: "set_vars", vars: { [`k${i}`]: "x" } }));
    await h.createAutomation(onComment(steps));
    await h.receiveComment({ id: "c1", text: "hi", from: "u1" });
    await h.runJobBatchAs("test"); // the match job: the run exists, its first advance is scheduled
    await h.runJobBatchAs("test"); // twenty steps, then a fresh advance
    const [run] = await h.runs();
    expect(run).toMatchObject({ status: "running", current_step_id: `v${MAX_STEPS_PER_JOB}` });
    expect((await h.jobs()).map((j) => j.kind)).toEqual(["advance"]);
    await h.runUntilIdle();
    expect((await h.run(run!.id)).status).toBe("completed");
  });
});

describe("on_error", () => {
  const failingReply = (onError: unknown) => onComment([
    { id: "s1", type: "comment.reply", text: "first", on_error: onError, blocking: true }, // on_error needs a reply that blocks
    { id: "s2", type: "comment.reply", text: "second", next: "s4" },
    { id: "s3", type: "comment.reply", text: "rescue" },
    { id: "s4", type: "end" },
  ]);
  const terminal = { errorClass: "terminal" as const, code: "not_found", message: "comment deleted" };

  it("moves on to the next step with continue", async () => {
    platform.failNext(isType("comment.reply"), terminal);
    const run = await h.startFunnel(failingReply("continue"));
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("comment.reply")).toEqual(["second"]);
    expect(await h.stepRow(run.id, "s1")).toMatchObject({ status: "failed", error_class: "not_found" });
  });

  it("jumps with goto", async () => {
    platform.failNext(isType("comment.reply"), terminal);
    await h.startFunnel(failingReply({ goto: "s3" }));
    expect(h.sentTexts("comment.reply")).toEqual(["rescue"]);
  });

  it("fails the run with end, recording the error", async () => {
    platform.failNext(isType("comment.reply"), terminal);
    const run = await h.startFunnel(failingReply("end"));
    expect(await h.run(run.id)).toMatchObject({ status: "failed", error: { error_class: "not_found" } });
  });

  it("completes the run when continue fails the last step", async () => {
    platform.failNext(isType("comment.reply"), terminal);
    const run = await h.startFunnel(onComment([{ id: "s1", type: "comment.reply", text: "only", blocking: true }]));
    expect((await h.run(run.id)).status).toBe("completed");
  });
});

describe("the one private reply per comment", () => {
  it("fails a second run's private reply to the same comment as already_replied, at plan time", async () => {
    const both = { policy: { exclusive: false, match_mode: "all" } };
    const a = await h.createAutomation({ ...BLOCKING_REPLY_PRICING, ...both }, { priority: 10 });
    const b = await h.createAutomation(onComment([{ id: "x", type: "dm.send", text: "B's DM", on_error: "end" }], "pricing", both), { priority: 20 });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    // B's DM is its first step, A's comes after A's public reply: B plans the private reply first and holds it.
    const runs = await h.runs();
    expect(h.sentTexts("dm.private_reply")).toEqual(["B's DM"]);
    expect(runs.find((r) => r.automation_id === b)!.status).toBe("completed");
    expect(runs.find((r) => r.automation_id === a)).toMatchObject({ status: "failed", error: { error_class: "already_replied" } });
  });
});

describe("context", () => {
  it("skips a comment.reply when the run was started by a DM, and goes on", async () => {
    await h.createAutomation(onDm([{ id: "d1", type: "comment.reply", text: "nothing to reply to" }, { id: "d2", type: "dm.send", text: "dm instead" }]));
    await h.receiveDm({ mid: "m1", text: "hi", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual([]);
    expect(h.sentTexts("dm.send")).toEqual(["dm instead"]);
  });
});

describe("http.webhook, the internal queue", () => {
  beforeEach(() => { webhookCalls.length = 0; webhookStatus = 200; });
  const LEAD = onComment([
    { id: "s1", type: "http.webhook", url: "https://hooks.example.com/lead", body: { comment: "{{ trigger.text }}", user: "{{ user.username }}" } },
    { id: "s2", type: "comment.reply", text: "thanks" },
  ], "lead");

  it("posts the rendered body with its idempotency key from a row with no social account, then goes on", async () => {
    const run = await w.startFunnel(LEAD, { id: "c1", text: "lead me", from: "u1", username: "ann" });
    expect(webhookCalls).toHaveLength(1);
    expect(webhookCalls[0]).toMatchObject({ url: "https://hooks.example.com/lead", body: { comment: "lead me", user: "ann" } });
    expect(webhookCalls[0]!.headers["x-blotato-idempotency-key"]).toMatch(new RegExp(`^run:${run.id}:step:s1:attempt:1$`));
    const [row] = await query<{ action_class: string; social_account_id: string | null; platform_result: Record<string, unknown> }>(w.db, `select action_class, social_account_id, platform_result from outbox_actions where step_id = 's1'`);
    expect(row).toEqual({ action_class: "internal", social_account_id: null, platform_result: { platform_object_id: "", mode: "webhook", http_status: 200 } });
    expect((await w.run(run.id)).status).toBe("completed");
  });

  it("treats a 4xx as terminal: the step fails and the default on_error continue goes on", async () => {
    webhookStatus = 404;
    const run = await w.startFunnel(LEAD, { id: "c1", text: "lead me", from: "u1" });
    expect(await w.stepRow(run.id, "s1")).toMatchObject({ status: "failed", error_class: "404" });
    expect(w.sentTexts("comment.reply")).toEqual(["thanks"]);
  });
});

describe("guards before planning", () => {
  it.each(["needs_attention", "paused_account", "completed"] as const)("leaves a %s run alone", async (status) => {
    const run = await h.startFunnel();
    await query(h.db, `update runs set status = $2 where id = $1`, [run.id, status]);
    const outcome = await h.withTx((tx) => advanceRun(tx, run.id));
    expect(outcome.status).toBe(status);
    expect((await h.run(run.id)).current_step_id).toBe("s3");
  });

  it("finalises a run whose cancel was requested", async () => {
    const run = await h.startFunnel();
    await query(h.db, `update runs set cancel_requested = true where id = $1`, [run.id]);
    expect(await h.withTx((tx) => advanceRun(tx, run.id))).toMatchObject({ status: "cancelled" });
    expect((await h.run(run.id)).status).toBe("cancelled");
  });

  it("reports a run that no longer exists", async () => {
    expect(await h.withTx((tx) => advanceRun(tx, "run_gone"))).toEqual({ status: "failed", stepId: "", reason: "run vanished" });
  });

  it("moves a run whose current action went dead to needs_attention", async () => {
    // Seeded: the sender sets needs_attention itself when it dead-letters; this is the advancer's own check of the row.
    platform.failNext(isType("comment.reply"), bugError);
    const run = await h.startFunnel(BLOCKING_REPLY_PRICING);
    await query(h.db, `update runs set status = 'awaiting_action', error = null where id = $1`, [run.id]);
    expect(await h.withTx((tx) => advanceRun(tx, run.id))).toMatchObject({ status: "needs_attention", reason: "dead action" });
  });

  // Known gap, left open on purpose: a `cancelled` row of the step's current attempt makes the advancer plan a fresh
  // row with the same idempotency key, which is unique, so the insert throws. No flow reaches it today (a UI retry
  // bumps the attempt, finalise ends the run). This pins what happens today.
  it("throws on the idempotency key when the current attempt's row was cancelled (gap)", async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "comment.reply", text: "again", blocking: true }]));
    await h.receiveComment({ id: "c1", text: "hi", from: "u1" });
    await h.runJobsUntilIdle();
    const [run] = await h.runs();
    await query(h.db, `update outbox_actions set status = 'cancelled' where run_id = $1`, [run!.id]);
    await query(h.db, `update account_queues set pending_count = 0 where queue = 'outbox:comment_reply'`);
    await expect(h.withTx((tx) => advanceRun(tx, run!.id))).rejects.toThrow(/duplicate key value violates unique constraint "outbox_actions_idempotency_key_key"/);
  });
});

describe("clocks", () => {
  afterEach(() => { vi.useRealTimers(); });

  it("judges deadlines by the database's clock, so a worker clock behind it does not spin the job", async () => {
    await h.startFunnel(onComment([
      { id: "s1", type: "comment.reply", text: "a" },
      { id: "s2", type: "wait.delay", secs: 60 },
      { id: "s3", type: "comment.reply", text: "b" },
    ], "pricing"));
    await advanceClock(h.db, 60); // due now by Postgres' now()
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date(Date.now() - 5000)); // the worker's clock is 5 s behind the database's
    let claimed = 0;
    for (let i = 0; i < 10; i++) claimed += await h.runJobBatchAs("w1");
    expect(claimed).toBe(1); // one advance: the delay is over
    vi.useRealTimers();
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["a", "b"]);
  });
});
