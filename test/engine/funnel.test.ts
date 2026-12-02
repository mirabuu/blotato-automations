// The funnels end to end: the take-home's comment-triggered pricing funnel and its DM-triggered twin.
import { describe, expect, it } from "vitest";
import { query } from "../../src/db/pool.js";
import type { RunRow } from "../../src/db/rows.js";
import { LINK_TEXT, PRICING_DEFINITION, onComment, onDm, pricingFunnel } from "../support/builders.js";
import { ACCOUNT } from "../support/db.js";
import { designExample } from "../support/design-example.js";
import { createEngine } from "../support/engine.js";
import { isType, platform } from "../support/fake-platform.js";

const h = await createEngine();

describe("the pricing funnel", () => {
  it("comment → public reply → private DM → wait → email → link DM → completed", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveComment({ id: "c1", text: "What's the pricing?", from: "u1", username: "alice" });
    await h.runUntilIdle();

    expect(h.sentTexts("comment.reply")).toEqual(["Sent you a DM, alice!"]);
    expect(h.sentTexts("dm.private_reply")).toEqual(["Hi! Drop your email and I will send the pricing."]);
    const [run] = await h.runs();
    expect(run).toMatchObject({ status: "waiting", current_step_id: "s3" });
    const [timer] = await h.jobs();
    expect(timer!.run_at.getTime()).toBeGreaterThan(Date.now() + 47 * 3600_000); // one timer job, at the 48 h deadline
    expect((await h.runSteps(run!.id)).filter((s) => s.status === "waiting").map((s) => s.step_id)).toEqual(["s3"]);
    expect((await h.outbox(run!.id)).map((o) => [o.action_type, o.status])).toEqual([["comment.reply", "done"], ["dm.private_reply", "done"]]);

    await h.receiveDm({ mid: "m1", text: "sure, alice@example.com", from: "u1" });
    await h.runUntilIdle();

    const done = await h.run(run!.id);
    expect(done.status).toBe("completed");
    expect(done.vars["email"]).toBe("alice@example.com");
    expect(h.sentTexts("dm.send")).toEqual([LINK_TEXT("alice@example.com")]);
    expect(h.platform.sent).toHaveLength(3);
    expect(await h.jobs()).toHaveLength(0); // the timer job was pulled forward and consumed, not duplicated
    expect((await h.event("m1"))!.consumed_by_run_id).toBe(run!.id);
  });

  it("runs once for a redelivered webhook", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    const at = new Date();
    expect(await h.receiveComment({ id: "c1", text: "pricing", from: "u1", at })).toBe(1);
    expect(await h.receiveComment({ id: "c1", text: "pricing", from: "u1", at })).toBe(0);
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(1);
    expect(h.sentTexts("comment.reply")).toHaveLength(1);
  });

  it("renders a version stored before templates named the trigger payload `trigger` (the `event` alias)", async () => {
    // Publishing refuses `{{ event.* }}` today (unit/automation/dsl); a version written by the old publish path still runs.
    const id = await h.createAutomation({ trigger: { type: "ig.comment.created" }, steps: [{ id: "s1", type: "comment.reply", text: "You said: {{ trigger.text }}" }] });
    const stored = { trigger: { type: "ig.comment.created" }, steps: [{ id: "s1", type: "comment.reply", text: "You said: {{ event.text }}" }] };
    await query(h.db, `update automation_versions set definition = $2 where automation_id = $1`, [id, stored]);
    await h.receiveComment({ id: "c1", text: "pricing please", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["You said: pricing please"]);
  });
});

describe("a DM-triggered funnel", () => {
  // "guide" in a DM → link → ask for an email → wait → thanks. The window is open (the user just wrote), and there
  // is no comment, so the first DM is a standard DM, not a private reply.
  const GUIDE = onDm([
    { id: "d1", type: "dm.send", text: "Here is the guide: https://blotato.com/guide. Want updates? Send your email." },
    { id: "d2", type: "wait.message", extract: { var: "email", pattern: "([\\w.+-]+@[\\w-]+\\.[\\w.]+)" } },
    { id: "d3", type: "dm.send", text: "Subscribed {{ vars.email }}" },
  ], "guide");

  it("answers in the open window with standard DMs and completes on the email", async () => {
    await h.createAutomation(GUIDE);
    await h.receiveDm({ mid: "m1", text: "send me the guide", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("waiting");
    expect(h.sentTexts("dm.private_reply")).toEqual([]);
    expect(h.sentTexts("dm.send")).toEqual(["Here is the guide: https://blotato.com/guide. Want updates? Send your email."]);

    await h.receiveDm({ mid: "m2", text: "me@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run!.id)).status).toBe("completed");
    expect(h.sentTexts("dm.send").at(-1)).toBe("Subscribed me@example.com");
  });

  it("does not start for a DM without the keyword", async () => {
    await h.createAutomation(GUIDE);
    await h.receiveDm({ mid: "m1", text: "hello", from: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(0);
  });
});

describe("the public reply does not hold up the funnel", () => {
  it("sends the private reply while the reply class is rate-limited", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    platform.failNext(isType("comment.reply"), { errorClass: "retryable", code: "32", message: "rate limited", pause: { secs: 3600 } });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("waiting"); // on the email question already
    expect(h.sentTexts("dm.private_reply")).toEqual(["Hi! Drop your email and I will send the pricing."]);
    expect(h.sentTexts("comment.reply")).toEqual([]);
    expect((await h.accountQueue("outbox:comment_reply")).paused_until).not.toBeNull();
    expect(await h.stepRow(run!.id, "s1")).toMatchObject({ status: "done", output: { blocking: false } });
  });

  it("keeps the funnel going when the reply goes dead: the dead row is the record, the run does not need attention", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    platform.failNext(isType("comment.reply"), { errorClass: "bug", code: "schema", message: "unexpected" });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect(run!.status).toBe("waiting");
    expect((await h.outbox(run!.id)).map((o) => [o.action_type, o.status])).toEqual([["comment.reply", "dead"], ["dm.private_reply", "done"]]);
  });

  it("still sends a reply queued when its run ended", async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "comment.reply", text: "bye" }, { id: "s2", type: "end" }], "pricing"));
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle(); // the run is over before the reply is sent
    expect((await h.runs()).map((r) => r.status)).toEqual(["completed"]);
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["bye"]);
  });

  it("withdraws a queued reply when its run is cancelled", async () => {
    await h.createAutomation(pricingFunnel());
    await h.receiveComment({ id: "c2", text: "pricing", from: "u2" });
    await h.runJobsUntilIdle();
    const [waiting] = await h.runs() as [RunRow];
    expect((await h.app.inject({ method: "POST", url: `/runs/${waiting.id}/cancel` })).statusCode).toBe(200);
    await h.runUntilIdle();
    expect((await h.outbox(waiting.id)).map((o) => [o.action_type, o.status])).toEqual([["comment.reply", "cancelled"], ["dm.private_reply", "cancelled"]]);
  });
});

describe("the design.md example", () => {
  it("runs as written: public reply, the email question, the answer, the link", async () => {
    const body = { ...designExample(), client_id: ACCOUNT.clientId, social_account_id: ACCOUNT.id };
    expect((await h.app.inject({ method: "POST", url: "/automations", payload: body })).statusCode).toBe(201);
    await h.receiveComment({ id: "c1", text: "What's the PRICING?", from: "u1", username: "ann" });
    await h.runUntilIdle();
    await h.receiveDm({ mid: "m1", text: "sure, ann@example.com", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts()).toEqual(["Sent you a DM!", "Hey ann — what's your email address?", "Thanks, ann@example.com! Here's the link: https://blotato.com/pricing"]);
    expect((await h.runs()).map((r) => r.status)).toEqual(["completed"]);
  });
});
