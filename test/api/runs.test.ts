// The runs API: the timeline, cancel, and the UI retry of a dead action.
import { describe, expect, it } from "vitest";
import { BLOCKING_REPLY_PRICING, PRICING_DEFINITION, onComment } from "../support/builders.js";
import { createEngine } from "../support/engine.js";
import { bugError, isType, platform } from "../support/fake-platform.js";

const h = await createEngine();
const post = (url: string) => h.app.inject({ method: "POST", url });

/** A funnel whose public reply hit a bug-class error: the reply is dead and the run needs attention. */
const runWithDeadReply = async () => {
  await h.createAutomation(BLOCKING_REPLY_PRICING);
  await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
  platform.failNext(isType("comment.reply"), bugError);
  await h.runUntilIdle();
  const [run] = await h.runs();
  const [dead] = (await h.outbox(run!.id)).filter((o) => o.status === "dead");
  return { run: run!, dead: dead! };
};

describe("GET /runs/:id", () => {
  it("shows the run, its step timeline, its actions (with the stored receipt) and its pending jobs, in snake_case", async () => {
    const run = await h.startFunnel();
    const res = await h.app.inject({ method: "GET", url: `/runs/${run.id}` });
    expect(res.statusCode).toBe(200);
    const timeline = res.json() as { run: { id: string; status: string }; run_steps: Array<{ step_id: string; status: string }>; actions: Array<{ action_type: string; status: string; platform_result: unknown }>; jobs: Array<{ kind: string }> };
    expect(timeline.run).toMatchObject({ id: run.id, status: "waiting" });
    expect(timeline.run_steps.map((s) => [s.step_id, s.status])).toEqual([["s1", "done"], ["s2", "done"], ["s3", "waiting"]]);
    expect(timeline.actions.map((a) => [a.action_type, a.status])).toEqual([["comment.reply", "done"], ["dm.private_reply", "done"]]);
    expect(timeline.actions[0]!.platform_result).toMatchObject({ platform_object_id: expect.any(String), mode: expect.any(String) });
    expect(timeline.jobs.map((j) => j.kind)).toEqual(["advance"]); // the wait's timer
  });

  it("answers 404 for a run that does not exist", async () => {
    expect((await h.app.inject({ method: "GET", url: "/runs/nope" })).statusCode).toBe(404);
  });
});

describe("POST /runs/:id/cancel", () => {
  it("schedules an advance now instead of leaving a waiting run until its deadline, and the advancer finalises it", async () => {
    const run = await h.startFunnel();
    expect((await post(`/runs/${run.id}/cancel`)).json()).toEqual({ ok: true });
    expect((await h.run(run.id)).cancel_requested).toBe(true);
    const due = (await h.jobs()).filter((j) => j.run_at.getTime() <= Date.now());
    expect(due).toHaveLength(1);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("cancelled");
    expect(await h.jobs()).toHaveLength(0);
    expect((await h.stepRow(run.id, "s3")).status).toBe("cancelled");
  });

  it("answers 404 for a run that does not exist or has ended", async () => {
    expect((await post("/runs/nope/cancel")).statusCode).toBe(404);
    const run = await h.startFunnel();
    await post(`/runs/${run.id}/cancel`);
    await h.runUntilIdle();
    expect((await post(`/runs/${run.id}/cancel`)).statusCode).toBe(404);
  });
});

describe("POST /outbox/:id/retry", () => {
  it("retries a dead action as attempt 2 and the funnel continues", async () => {
    const { run, dead } = await runWithDeadReply();
    expect(run.status).toBe("needs_attention");
    expect((await post(`/outbox/${dead.id}/retry`)).json()).toEqual({ ok: true });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    expect((await h.outbox(run.id)).filter((o) => o.step_id === "s1").map((o) => o.status)).toEqual(["cancelled", "done"]);
    expect((await h.runSteps(run.id)).filter((s) => s.step_id === "s1").map((s) => [s.attempt, s.status])).toEqual([[1, "failed"], [2, "done"]]);
  });

  it("answers 404 for a row that does not exist or is not dead", async () => {
    expect((await post("/outbox/nope/retry")).statusCode).toBe(404);
    const run = await h.startFunnel();
    const [done] = await h.outbox(run.id);
    expect((await post(`/outbox/${done!.id}/retry`)).statusCode).toBe(404);
  });

  it("refuses to retry a dead public reply, which never stopped its run, even while the run needs attention", async () => {
    await h.createAutomation(PRICING_DEFINITION); // the public reply is non-blocking
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    platform.failNext(isType("comment.reply"), bugError);
    platform.failNext(isType("dm.private_reply"), bugError);
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("needs_attention"); // because of the private reply
    const reply = (await h.outbox(run!.id)).find((o) => o.action_type === "comment.reply")!;
    const dm = (await h.outbox(run!.id)).find((o) => o.action_type === "dm.private_reply")!;
    expect([reply.status, dm.status]).toEqual(["dead", "dead"]);
    expect((await post(`/outbox/${reply.id}/retry`)).statusCode).toBe(404);
    expect((await post(`/outbox/${dm.id}/retry`)).statusCode).toBe(200);
    await h.runUntilIdle();
    expect((await h.outbox(run!.id)).find((o) => o.id === reply.id)!.status).toBe("dead"); // left as the record
  });

  it("refuses a second retry of the same row", async () => {
    const { dead } = await runWithDeadReply();
    expect((await post(`/outbox/${dead.id}/retry`)).statusCode).toBe(200);
    expect((await post(`/outbox/${dead.id}/retry`)).statusCode).toBe(404);
    await h.runUntilIdle();
  });

  it("refuses to reopen a run that was cancelled meanwhile: the dead row stays the record", async () => {
    const { run, dead } = await runWithDeadReply();
    await post(`/runs/${run.id}/cancel`);
    await h.runUntilIdle();
    expect((await post(`/outbox/${dead.id}/retry`)).statusCode).toBe(404);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("cancelled");
    expect((await h.outbox(run.id)).map((o) => o.status)).toEqual(["dead"]);
    expect(await h.jobs()).toHaveLength(0);
  });
});

describe("POST /accounts/:id/retry-dead", () => {
  const retryDead = (body?: Record<string, unknown>) => h.app.inject({ method: "POST", url: "/accounts/acct_1/retry-dead", ...(body ? { payload: body } : {}) });

  it("retries every dead step action of the account in one call", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    platform.failNext(isType("comment.reply"), bugError, 3);
    for (const user of ["u1", "u2", "u3"]) await h.receiveComment({ id: `c_${user}`, text: "pricing", from: user });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["needs_attention", "needs_attention", "needs_attention"]);

    expect((await retryDead()).json()).toEqual({ retried: 3, more: false });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["waiting", "waiting", "waiting"]);
    expect((await retryDead()).json()).toEqual({ retried: 0, more: false });
  });

  it("retries only the rows with the given error code, and none of another account", async () => {
    const { run } = await runWithDeadReply();
    expect((await retryDead({ error_class: "outcome_unknown" })).json()).toEqual({ retried: 0, more: false });
    expect((await h.app.inject({ method: "POST", url: "/accounts/acct_2/retry-dead" })).json()).toEqual({ retried: 0, more: false });
    expect((await h.run(run.id)).status).toBe("needs_attention");
    expect((await retryDead({ error_class: "bug" })).json()).toEqual({ retried: 1, more: false });
  });

  it("retries a dead customer webhook too: an internal row carries no account, its run does", async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "http.webhook", url: "https://hooks.example.com/lead" }], "pricing"));
    platform.failNext(isType("http.webhook"), bugError);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["needs_attention"]);
    expect((await retryDead()).json()).toEqual({ retried: 1, more: false });
  });
});
