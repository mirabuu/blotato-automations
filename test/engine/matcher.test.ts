// Whose is an event? Self-authored events and echoes, open waits (newest run first, the reply boundary), and which
// automations start: trigger kind, filters, post_ids, client-wide automations, disabled ones, and the policies
// (exclusive, match_mode, one active run, conflict restart, cooldown).
import { describe, expect, it } from "vitest";
import { requestRunCancel, setAutomationStatus } from "../../src/api/commands.js";
import { query, withTx } from "../../src/db/pool.js";
import { ingest } from "../../src/ingress/ingress.js";
import { AutomationCache, clearDefinitionCacheForTests } from "../../src/matcher/automation-cache.js";
import { matchEvent } from "../../src/matcher/matcher.js";
import { PRICING_DEFINITION, REPROMPT_TEXT, onComment, onDm, pricingFunnel, secondsFromNow } from "../support/builders.js";
import { ACCOUNT, ACCOUNT_B } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import { allowCounterDrift } from "../support/expect.js";
import { latch, pausingTx } from "../support/fake-platform.js";

const h = await createEngine();

const replyStep = (text: string) => [{ id: "r1", type: "comment.reply", text }];

describe("events the account itself caused", () => {
  it("does not trigger on, or open a contact for, the account's own comment", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveComment({ id: "c_self", text: "pricing info here", from: ACCOUNT.platformUserId });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(0);
    expect(await h.contacts()).toHaveLength(0);
  });

  it("treats an echo of our own DM as no answer and no takeover", async () => {
    const run = await h.startFunnel();
    const echoAt = new Date();
    await h.receiveDmEcho({ mid: await h.platformIdOf(run.id, "dm.private_reply"), text: "Hi! Drop your email and I will send the pricing.", to: "u1", at: echoAt });
    await h.runUntilIdle();
    expect(await h.event(await h.platformIdOf(run.id, "dm.private_reply"))).toMatchObject({ kind: "message.echo", consumed_by_run_id: null });
    const contacts = await h.contacts();
    expect(contacts).toHaveLength(1); // no second contact keyed on the recipient
    expect((await h.runs()).map((r) => r.status)).toEqual(["waiting"]);
  });
});

describe("which automation starts", () => {
  it("ignores an automation whose trigger kind, filter or post list does not fit", async () => {
    await h.createAutomation({ trigger: { type: "ig.message.received" }, steps: replyStep("dm trigger") }, { name: "kind" });
    await h.createAutomation(onComment(replyStep("filtered"), "pricing"), { name: "filter" });
    await h.createAutomation({ trigger: { type: "ig.comment.created", post_ids: ["media_other"] }, steps: replyStep("post") }, { name: "post" });
    await h.receiveComment({ id: "c1", text: "hello", from: "u1", media: "media_1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(0);
  });

  it("starts an automation limited to the comment's post", async () => {
    await h.createAutomation({ trigger: { type: "ig.comment.created", post_ids: ["media_1"] }, steps: replyStep("on this post") });
    await h.receiveComment({ id: "c1", text: "hello", from: "u1", media: "media_1" });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["on this post"]);
  });

  it("does not start a disabled automation", async () => {
    const id = await h.createAutomation(PRICING_DEFINITION);
    await setAutomationStatus(h.db, id, "disabled");
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(0);
  });

  it("starts a client-wide automation for every account of its client, not for another client's", async () => {
    const sibling = { id: "acct_3", clientId: ACCOUNT.clientId, platformUserId: "ig_owner_3" };
    await query(h.db, `insert into social_accounts (id, client_id, platform, platform_user_id, access_token) values ($1, $2, 'instagram', $3, 'tok')`, [sibling.id, sibling.clientId, sibling.platformUserId]);
    await h.createAutomation(onComment(replyStep("client-wide")), { account: null });
    await h.receiveComment({ id: "c1", text: "hi", from: "u1", account: ACCOUNT });
    await h.receiveComment({ id: "c2", text: "hi", from: "u2", account: sibling });
    await h.receiveComment({ id: "c3", text: "hi", from: "u3", account: ACCOUNT_B });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.social_account_id).sort()).toEqual([ACCOUNT.id, sibling.id]);
  });

  it("starts a client-wide automation on each account even when both accounts' comments have the same id", async () => {
    const sibling = { id: "acct_3", clientId: ACCOUNT.clientId, platformUserId: "ig_owner_3" };
    await query(h.db, `insert into social_accounts (id, client_id, platform, platform_user_id, access_token) values ($1, $2, 'instagram', $3, 'tok')`, [sibling.id, sibling.clientId, sibling.platformUserId]);
    await h.createAutomation(onComment(replyStep("client-wide")), { account: null });
    await h.receiveComment({ id: "c1", text: "hi", from: "u1", account: ACCOUNT });
    await h.receiveComment({ id: "c1", text: "hi", from: "u1", account: sibling });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.social_account_id).sort()).toEqual([ACCOUNT.id, sibling.id]);
  });
});

describe("policies", () => {
  it("starts only the highest-priority automation for one comment by default (exclusive, match_mode first)", async () => {
    await h.createAutomation(PRICING_DEFINITION, { priority: 10, name: "A" });
    await h.createAutomation(onComment(replyStep("B replied"), "pricing"), { priority: 20, name: "B" });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(1);
    expect(h.sentTexts("comment.reply")).toEqual(["Sent you a DM, user!"]);
  });

  it("starts only the highest-priority one with match_mode first even when not exclusive", async () => {
    const policy = { policy: { exclusive: false, match_mode: "first" } };
    await h.createAutomation(onComment(replyStep("A"), "pricing", policy), { priority: 10 });
    await h.createAutomation(onComment(replyStep("B"), "pricing", policy), { priority: 20 });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["A"]);
  });

  it("starts every matching automation with match_mode all and exclusive false", async () => {
    const policy = { policy: { exclusive: false, match_mode: "all" } };
    await h.createAutomation(onComment(replyStep("A"), "pricing", policy), { priority: 10 });
    await h.createAutomation(onComment(replyStep("B"), "pricing", policy), { priority: 20 });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply").sort()).toEqual(["A", "B"]);
  });

  it("does not start an exclusive automation for a contact mid-funnel in another automation", async () => {
    await h.startFunnel(); // the contact is waiting in the pricing funnel
    await h.createAutomation(onComment(replyStep("demo booked"), "demo"), { name: "demo" });
    await h.receiveComment({ id: "c2", text: "demo please", from: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(1);
    expect(h.sentTexts("comment.reply")).not.toContain("demo booked");
  });

  it("starts a non-exclusive automation for a contact mid-funnel in another automation", async () => {
    await h.startFunnel();
    await h.createAutomation(onComment(replyStep("demo booked"), "demo", { policy: { exclusive: false } }), { name: "demo" });
    await h.receiveComment({ id: "c2", text: "demo please", from: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(2);
    expect(h.sentTexts("comment.reply")).toContain("demo booked");
  });

  it("ignores a second trigger while the contact's run of the same automation is active", async () => {
    await h.startFunnel();
    await h.receiveComment({ id: "c2", text: "pricing again", from: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(1);
  });

  it("restarts with conflict: restart, cancelling the old run and its timer", async () => {
    const old = await h.startFunnel(pricingFunnel({ policy: { conflict: "restart" } }));
    await h.receiveComment({ id: "c2", text: "pricing again", from: "u1" });
    await h.runUntilIdle();
    const [first, second] = await h.runs();
    expect(first).toMatchObject({ id: old.id, status: "cancelled" });
    expect((await h.stepRow(old.id, "s3")).status).toBe("cancelled");
    expect(second!.status).toBe("waiting");
    expect((await h.jobs()).map((j) => j.run_id)).toEqual([second!.id]); // only the new run's timer
    expect(h.sentTexts("comment.reply")).toHaveLength(2);
  });

  it("ignores a trigger within cooldown_secs even after the first run completed; another contact is not in cooldown", async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "comment.reply", text: "thanks" }], "pricing", { policy: { cooldown_secs: 3600 } }));
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["completed"]);
    await h.receiveComment({ id: "c2", text: "pricing again", from: "u1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(1);
    await h.receiveComment({ id: "c3", text: "pricing?", from: "u2" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(2);
  });
});

describe("open waits", () => {
  it("does not offer a reply sent before the question to the wait, nor count it as a miss", async () => {
    const run = await h.startFunnel();
    await h.receiveDm({ mid: "m_old", text: "old@example.com", from: "u1", at: secondsFromNow(-10 * 60) });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting");
    expect((await h.event("m_old"))!.consumed_by_run_id).toBeNull();
    expect(h.sentTexts("dm.send")).toEqual([]); // no reprompt either
  });

  it("gives a reply to the contact's newest waiting run, and only the newest reprompts", async () => {
    const pricing = await h.startFunnel(pricingFunnel({ policy: { exclusive: false } }));
    const demo = onComment([
      { id: "d1", type: "comment.reply", text: "demo: what is your email?" },
      { id: "d2", type: "wait.message", extract: { var: "email", pattern: "(\\S+@\\S+)" }, on_no_match: { reprompt: "demo: just the email", max: 1 } },
    ], "demo", { policy: { exclusive: false } });
    await h.createAutomation(demo, { name: "demo" });
    await h.receiveComment({ id: "c2", text: "demo", from: "u1" });
    await h.runUntilIdle();
    const newest = (await h.runs()).find((r) => r.id !== pricing.id)!;
    expect(newest.status).toBe("waiting");

    await h.receiveDm({ mid: "m1", text: "what?", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("dm.send")).toEqual(["demo: just the email"]); // not the pricing funnel's REPROMPT_TEXT
    expect(h.sentTexts("dm.send")).not.toContain(REPROMPT_TEXT);

    await h.receiveDm({ mid: "m2", text: "me@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(newest.id)).status).toBe("completed");
    expect((await h.run(pricing.id)).status).toBe("waiting");
  });
});

describe("events nobody can take", () => {
  const ingestEvent = (over: Partial<Parameters<typeof ingest>[1]>) =>
    ingest(h.db, {
      platform: "instagram", socialAccountId: ACCOUNT.id, platformEventId: `e_${Math.random()}`,
      kind: "message.received", platformTs: new Date(), payload: { from_id: "u1", text: "hello" }, ...over,
    });
  const match = (eventId: string) => h.withTx((tx) => matchEvent(tx, eventId, h.automationCache));

  it.each([
    ["an unknown account", { socialAccountId: "acct_unknown" }, "unknown account"],
    ["an event without a platform user", { payload: { text: "hello" } }, "no platform user"],
    ["a DM no automation and no wait wants", {}, "no automation matched"],
    ["an event kind no trigger has", { kind: "story.mention" }, "no trigger for story.mention"],
  ])("ignores %s", async (_name, over, reason) => {
    const eventId = (await ingestEvent(over))!;
    expect(await match(eventId)).toEqual({ kind: "ignored", reason });
    await query(h.db, `delete from jobs`); // the match job we ran by hand
    await query(h.db, `update account_queues set pending_count = 0`);
  });

  it("ignores an event that is no longer there", async () => {
    expect(await match("ev_gone")).toEqual({ kind: "ignored", reason: "event vanished" });
  });

  it("starts a run only for a comment on one of the trigger's posts", async () => {
    await h.createAutomation({ trigger: { type: "ig.comment.created", post_ids: ["post_9"] }, steps: [{ id: "s1", type: "comment.reply", text: "hi" }] });
    await h.receiveComment({ id: "c1", text: "hi", from: "u1", media: "media_1" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(0);
    await h.receiveComment({ id: "c2", text: "hi", from: "u1", media: "post_9" });
    await h.runUntilIdle();
    expect(await h.runs()).toHaveLength(1);
  });

  it("ignores an event already consumed", async () => {
    await h.createAutomation(onComment(replyStep("hi"), undefined));
    await h.receiveComment({ id: "c1", text: "hi", from: "u1" });
    await h.runUntilIdle();
    const [{ id }] = (await query<{ id: string }>(h.db, `select id from inbound_events where platform_event_id = 'c1'`)) as [{ id: string }];
    expect(await match(id)).toEqual({ kind: "ignored", reason: "already consumed" });
  });

  it("starts no second run when an event is matched again after its run ended: the trigger index decides", async () => {
    await h.createAutomation(onComment([{ id: "s1", type: "end" }], undefined));
    await h.receiveComment({ id: "c1", text: "hi", from: "u1" });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["completed"]);
    const [{ id }] = (await query<{ id: string }>(h.db, `update inbound_events set consumed_by_run_id = null where platform_event_id = 'c1' returning id`)) as [{ id: string }];
    expect(await match(id)).toEqual({ kind: "triggered", runIds: [] }); // the one-run-per-trigger index refused the insert
    expect(await h.runs()).toHaveLength(1);
  });
});

describe("a trigger event delivered twice", () => {
  // The dedup key is the platform's id, not its time: a redelivery with another time is dropped at ingress.
  it("starts one run, and with conflict: restart the redelivery does not cancel it", async () => {
    await h.createAutomation(pricingFunnel({ policy: { conflict: "restart" } }));
    expect(await h.receiveComment({ id: "c1", text: "pricing", from: "u1", at: secondsFromNow(-10) })).toBe(1);
    await h.runUntilIdle();
    expect(await h.receiveComment({ id: "c1", text: "pricing", from: "u1", at: secondsFromNow(-5) })).toBe(0); // dropped
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["waiting"]);
    expect(h.sentTexts("comment.reply")).toHaveLength(1);
  });

  it("starts nothing for a copy the dedup key cannot see: one run per trigger event is the backstop", async () => {
    await h.createAutomation(pricingFunnel({ policy: { conflict: "restart" } }));
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    // The same comment stored again under another platform name: a different dedup key, the same trigger event.
    await ingest(h.db, {
      platform: "instagram_copy", socialAccountId: ACCOUNT.id, platformEventId: "c1",
      kind: "comment.created", platformTs: new Date(), payload: { comment_id: "c1", text: "pricing", from_id: "u1" },
    });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => r.status)).toEqual(["waiting"]);
    expect(h.sentTexts("comment.reply")).toHaveLength(1);
  });
});

describe("restart and cooldown together", () => {
  it("ignores a trigger inside the cooldown: the run in flight is neither cancelled nor replaced", async () => {
    await h.createAutomation(onComment([
      { id: "s1", type: "comment.reply", text: "hi" },
      { id: "s2", type: "wait.message", timeout_secs: 48 * 3600 },
      { id: "s3", type: "comment.reply", text: "bye" },
    ], "pricing", { policy: { conflict: "restart", cooldown_secs: 3600 } }));
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    const [first] = await h.runs();
    await h.receiveComment({ id: "c2", text: "pricing again", from: "u1" });
    await h.runUntilIdle();
    expect((await h.runs()).map((r) => [r.id, r.status])).toEqual([[first!.id, "waiting"]]);
  });
});

describe("one event, one consumer", () => {
  it("does not consume an event again when a stalled matcher resumes after the job was re-run", async () => {
    const run = await h.startFunnel(onComment([
      { id: "s1", type: "dm.send", text: "your email?" },
      { id: "s2", type: "wait.message", extract: { var: "email", pattern: "([\\w.+-]+@[\\w-]+\\.[\\w.]+)" } },
      { id: "s3", type: "dm.send", text: "anything else?" },
      { id: "s4", type: "wait.message" },
      { id: "s5", type: "comment.reply", text: "done" },
    ], "pricing"), { id: "c1", text: "pricing", from: "u1" });
    await h.receiveDm({ mid: "m1", text: "a@b.com", from: "u1" });
    const [{ id: eventId }] = (await query<{ id: string }>(h.db, `select id from inbound_events where platform_event_id = 'm1'`)) as [{ id: string }];
    // Worker 1 read the event and stalls before the contact lock; its job is re-run meanwhile: the DM answers s2,
    // the run asks s3 and waits on s4.
    const gate = latch();
    const stalled = withTx(h.db, (tx) => matchEvent(pausingTx(tx, "insert into contacts", gate), eventId, new AutomationCache(0)));
    await gate.entered;
    try {
      await h.runUntilIdle();
      expect((await h.run(run.id)).current_step_id).toBe("s4");
    } finally {
      gate.release();
    }
    expect(await stalled).toEqual({ kind: "ignored", reason: "already consumed" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("waiting"); // s4 is still open: the one DM answered s2 only
  });
});

describe("a run whose cancel was requested", () => {
  it("does not take the user's reply: it is finalised, and the reply triggers another automation", async () => {
    const run = await h.startFunnel(onComment([
      { id: "s1", type: "comment.reply", text: "DM me" },
      { id: "s2", type: "wait.message", timeout_secs: 48 * 3600 },
      { id: "s3", type: "comment.reply", text: "thanks" },
    ], "pricing"));
    await h.createAutomation(onDm([{ id: "d1", type: "dm.send", text: "here is the guide" }], "guide"), { name: "guide", priority: 1 });
    // The DM arrives first, then the cancel: the DM's match job runs ahead of the cancel's advance.
    await h.receiveDm({ mid: "m1", text: "guide please", from: "u1", at: secondsFromNow(1) });
    expect(await requestRunCancel(h.db, run.id)).toBe(true);
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("cancelled");
    const consumer = (await h.event("m1"))!.consumed_by_run_id;
    expect(consumer).not.toBeNull();
    expect(consumer).not.toBe(run.id);
    expect(h.sentTexts("dm.send")).toEqual(["here is the guide"]);
  });
});

describe("a waiting run on a version that no longer loads", () => {
  it("is skipped, so the contact's DM still starts another automation", async () => {
    const noReprompt = { ...PRICING_DEFINITION, steps: PRICING_DEFINITION.steps.map((s) => (s.id === "s3" ? { id: "s3", type: "wait.message", extract: s.extract } : s)) };
    const funnel = await h.createAutomation(noReprompt, { name: "funnel", priority: 1 });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    // The funnel's stored version is one today's schema refuses (stored by an older release, say).
    await query(h.db, `update automation_versions v set definition = jsonb_set(v.definition, '{policy,legacy_flag}', 'true')
                       from automations a where a.current_version_id = v.id and a.id = $1`, [funnel]);
    clearDefinitionCacheForTests();
    await h.createAutomation(onDm([{ id: "g1", type: "dm.send", text: "here is the guide" }], "guide", { policy: { exclusive: false } }), { name: "guide", priority: 2 });
    await h.receiveDm({ mid: "m1", text: "guide please", from: "u1" });
    await h.runJobsUntilIdle(5).catch(() => undefined); // the broken run's own advance keeps failing
    await h.sendBatch("dm");
    expect(h.sentTexts("dm.send")).toContain("here is the guide");
    allowCounterDrift(); // the broken run's failing advance job is left leased
  });
});

describe("a broken definition", () => {
  it("is skipped, so the account's other automations still fire", async () => {
    const broken = await h.createAutomation(onComment(replyStep("broken"), "pricing"), { name: "broken", priority: 1 });
    await h.createAutomation(onComment(replyStep("healthy"), "pricing"), { name: "healthy", priority: 2 });
    // A version stored before publish-time checks: a regex RE2 cannot compile.
    await query(h.db, `update automation_versions v set definition = jsonb_set(v.definition, '{trigger,filters}', '{"matches": ["event.text", "(unclosed"]}')
                       from automations a where a.current_version_id = v.id and a.id = $1`, [broken]);
    clearDefinitionCacheForTests();
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle();
    expect(h.sentTexts("comment.reply")).toEqual(["healthy"]);
  });
});
