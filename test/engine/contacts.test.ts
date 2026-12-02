// What a contact told us, and when the bot stops talking to them: the collected answer stored on the contact
// (leads), the opt-out flag, and a person answering from the inbox (human takeover).
import { describe, expect, it } from "vitest";
import { query } from "../../src/db/pool.js";
import { LINK_TEXT, PRICING_DEFINITION, REPROMPT_TEXT, pricingFunnel } from "../support/builders.js";
import { advanceClock } from "../support/clock.js";
import { ACCOUNT_B } from "../support/db.js";
import { createEngine } from "../support/engine.js";

const h = await createEngine();

describe("leads: the collected answer is stored on the contact", () => {
  it("stores the email when the run moves past the wait, with the run it came from", async () => {
    const run = await h.startFunnel();
    expect(await h.leads()).toEqual([]); // asked, not answered
    await h.receiveDm({ mid: "m1", text: "it is alice@example.com", from: "u1" });
    await h.runUntilIdle();
    expect(await h.leads()).toMatchObject([{ platform_user_id: "u1", key: "email", value: "alice@example.com", source_run_id: run.id }]);
    expect(await h.leads(ACCOUNT_B)).toEqual([]); // another account sees none of it
  });

  it("replaces the value when a later run collects a newer answer", async () => {
    await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "old@example.com", from: "u1" });
    await h.runUntilIdle();
    await h.receiveComment({ id: "c2", text: "pricing again", from: "u1" });
    await h.runUntilIdle();
    await h.receiveDm({ mid: "m2", text: "new@example.com", from: "u1" });
    await h.runUntilIdle();
    const [, second] = await h.runs();
    expect(await h.leads()).toMatchObject([{ key: "email", value: "new@example.com", source_run_id: second!.id }]);
  });

  it("stores nothing for a wrong answer or a timeout", async () => {
    await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "no thanks", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toEqual([REPROMPT_TEXT]);
    await advanceClock(h.db, 49 * 3600); // past the 48 h timeout
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["completed"]);
    expect(await h.leads()).toEqual([]);
  });

  it("keeps the answer in the run only with `save_to_contact: false`", async () => {
    await h.startFunnel(pricingFunnel({ wait: { extract: { var: "email", pattern: "(\\S+@\\S+)", save_to_contact: false } } }));
    await h.receiveDm({ mid: "m1", text: "bob@example.com", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toEqual([LINK_TEXT("bob@example.com")]);
    expect(await h.leads()).toEqual([]);
  });
});

describe("an opted-out contact", () => {
  const optOut = (platformUserId: string) => query(h.db, `update contacts set opted_out = true where platform_user_id = $1`, [platformUserId]);

  it("starts nothing: no run, and no public reply for a DM that would not be sent", async () => {
    const run = await h.startFunnel();
    await h.receiveDm({ mid: "m1", text: "alice@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    await optOut("u1");

    await h.receiveComment({ id: "c2", text: "pricing", from: "u1" });
    await h.receiveComment({ id: "c3", text: "pricing", from: "u2" });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["completed", "waiting"]); // u2's run only
    expect(h.sentTexts("comment.reply")).toHaveLength(2);
  });

  it("is not answered by a waiting run either", async () => {
    const run = await h.startFunnel();
    await optOut("u1");
    await h.receiveDm({ mid: "m1", text: "alice@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    expect(h.sentTexts("dm.send")).toEqual([]);
    expect(await h.leads()).toEqual([]);
  });
});

describe("human takeover: an echo the engine did not send", () => {
  it("cancels the contact's runs when a person answers from the inbox", async () => {
    const run = await h.startFunnel();
    const echoAt = new Date();
    await h.receiveDmEcho({ mid: "m_human", text: "Hi, this is Ann from the team", to: "u1", at: echoAt });
    await h.runUntilIdle();
    expect(await h.run(run.id)).toMatchObject({ status: "cancelled", error: { cancelled_by: "human_takeover" } });

    await h.receiveDm({ mid: "m1", text: "alice@example.com", from: "u1" }); // the answer is the person's to read now
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toEqual([]);
    expect(await h.leads()).toEqual([]);
  });

  it("leaves the run alone for the echo of the engine's own DM", async () => {
    const run = await h.startFunnel();
    await h.receiveDmEcho({ mid: await h.platformIdOf(run.id, "dm.private_reply"), text: "Hi! Drop your email and I will send the pricing.", to: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
  });

  it("leaves the run alone while one of its DMs is mid-call: the echo may be that DM's", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    const [run] = await h.runs();
    const dm = (await h.outbox(run!.id)).find((o) => o.action_type === "dm.private_reply")!;
    await h.markSendingAs(dm.id, "w1", "live"); // the call is out, its platform id not recorded yet
    await h.receiveDmEcho({ mid: "pf_not_recorded_yet", text: "Hi! Drop your email and I will send the pricing.", to: "u1" });
    await h.runJobsUntilIdle();
    expect((await h.run(run!.id)).status).toBe("awaiting_action");
  });

  it("ignores an echo to a user the engine has never seen, and one to a contact with no run", async () => {
    await h.receiveDmEcho({ mid: "m_stranger", text: "hello", to: "u_stranger" });
    await h.runUntilIdle();
    expect(await h.contacts()).toHaveLength(0);

    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveDm({ mid: "m1", text: "hello", from: "u1" }); // a contact, no run
    await h.receiveDmEcho({ mid: "m_human", text: "hi there", to: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(0);
  });
});
