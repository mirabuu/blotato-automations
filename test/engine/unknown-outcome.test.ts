// A call that got no answer (a timeout, a worker dead mid-call) may have been delivered, and the platform accepts no
// idempotency key. It is never repeated on a guess: proof that it went out settles it (a DM's own echo), proof that
// it did not sends it again, and without either the row waits for a human.
import { describe, expect, it } from "vitest";
import { query, queryOne } from "../../src/db/pool.js";
import type { AdapterError } from "../../src/adapters/types.js";
import { PRICING_DEFINITION } from "../support/builders.js";
import { advanceClock, expireLease } from "../support/clock.js";
import { createEngine } from "../support/engine.js";
import { isType, platform } from "../support/fake-platform.js";

const h = await createEngine();
const timedOut: AdapterError = { errorClass: "outcome_unknown", code: "timeout", message: "TimeoutError: the operation timed out" };
const QUESTION = "Hi! Drop your email and I will send the pricing.";
const dmRow = async (runId: string) => (await h.outbox(runId)).find((o) => o.action_type === "dm.private_reply")!;
const receiptOf = async (rowId: string) => (await queryOne<{ platform_result: Record<string, unknown> | null }>(h.db, `select platform_result from outbox_actions where id = $1`, [rowId]))!.platform_result;

/** The funnel up to its private reply, whose call times out; `delivered` says whether the platform carried it out. */
const funnelWhosePrivateReplyTimesOut = async (delivered: boolean) => {
  await h.createAutomation(PRICING_DEFINITION);
  await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
  platform.failNext(isType("dm.private_reply"), timedOut, 1, { delivered });
  await h.runUntilIdle();
  const [run] = await h.runs();
  return run!;
};

describe("a DM whose call timed out", () => {
  it("is not sent again when nothing proves either outcome: the row is dead and the run needs attention", async () => {
    platform.reconcileUnavailable = true; // the platform cannot be asked
    const run = await funnelWhosePrivateReplyTimesOut(true);
    expect(await dmRow(run.id)).toMatchObject({ status: "dead", error_class: "outcome_unknown" });
    expect((await h.run(run.id)).status).toBe("needs_attention");
    expect(h.sentTexts("dm.private_reply")).toEqual([QUESTION]); // once, by the timed-out call itself
    await advanceClock(h.db, 3600);
    await h.runUntilIdle();
    expect(h.sentTexts("dm.private_reply")).toEqual([QUESTION]);
  });

  it("is settled by its echo when that arrives later: the row is done, the run goes on, nobody was needed", async () => {
    platform.reconcileUnavailable = true;
    const run = await funnelWhosePrivateReplyTimesOut(true);
    await h.receiveDmEcho({ mid: "mid_echo_1", text: QUESTION, to: "u1" });
    await h.runUntilIdle();
    const row = await dmRow(run.id);
    expect(row.status).toBe("done");
    expect(await receiptOf(row.id)).toMatchObject({ platform_object_id: "mid_echo_1", mode: "proven_by_echo" });
    expect(await h.run(run.id)).toMatchObject({ status: "waiting", current_step_id: "s3", error: null });

    await h.receiveDm({ mid: "m1", text: "alice@example.com", from: "u1" });
    await h.runUntilIdle();
    expect((await h.run(run.id)).status).toBe("completed");
    expect(h.sentTexts("dm.private_reply")).toEqual([QUESTION]);
  });

  it("is settled at once when the platform can be asked and has it", async () => {
    const run = await funnelWhosePrivateReplyTimesOut(true);
    expect((await dmRow(run.id)).status).toBe("done");
    expect((await h.run(run.id)).status).toBe("waiting");
    expect(h.sentTexts("dm.private_reply")).toEqual([QUESTION]);
  });

  it("is sent again, as an ordinary retry, only when the platform says it never arrived", async () => {
    const run = await funnelWhosePrivateReplyTimesOut(false);
    expect(await dmRow(run.id)).toMatchObject({ status: "queued", error_class: "retryable" });
    expect(h.sentTexts("dm.private_reply")).toEqual([]);
    await advanceClock(h.db, 60); // past the backoff
    await h.runUntilIdle();
    expect((await dmRow(run.id)).status).toBe("done");
    expect(h.sentTexts("dm.private_reply")).toEqual([QUESTION]);
  });

  it("does not take another message's echo for proof: a different text, or an echo older than the row", async () => {
    platform.reconcileUnavailable = true;
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveDm({ mid: "m0", text: "hello", from: "u1" }); // the contact exists before the funnel
    await h.receiveDmEcho({ mid: "mid_old", text: QUESTION, to: "u1", at: new Date(Date.now() - 3600_000) }); // the same words, an hour ago
    await h.runUntilIdle();
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    platform.failNext(isType("dm.private_reply"), timedOut, 1, { delivered: true });
    await h.runUntilIdle();
    const [run] = await h.runs();
    expect((await dmRow(run!.id)).status).toBe("dead");

    await h.receiveDmEcho({ mid: "mid_other", text: "Hi, this is Ann from the team", to: "u1" }); // a person, not our DM
    await h.runUntilIdle();
    expect((await dmRow(run!.id)).status).toBe("dead");
    expect(await h.run(run!.id)).toMatchObject({ status: "cancelled", error: { cancelled_by: "human_takeover" } });
  });
});

describe("a DM whose worker died mid-call", () => {
  it("is settled by the echo that arrived meanwhile, instead of going dead", async () => {
    platform.reconcileUnavailable = true;
    await h.createAutomation(PRICING_DEFINITION);
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runJobsUntilIdle();
    const [run] = await h.runs();
    const row = await dmRow(run!.id);
    await h.markSendingAs(row.id, "dead-worker", "live"); // the call is out when the worker dies
    await h.receiveDmEcho({ mid: "mid_echo_1", text: QUESTION, to: "u1" });
    await h.runJobsUntilIdle();
    expect((await h.run(run!.id)).status).toBe("awaiting_action"); // the echo is taken for the call in progress

    await expireLease(h.db, "outbox_actions", row.id);
    expect((await h.sweep()).reconciled).toBe(1);
    await h.runUntilIdle();
    expect((await dmRow(run!.id)).status).toBe("done");
    expect(await receiptOf(row.id)).toMatchObject({ platform_object_id: "mid_echo_1", mode: "proven_by_echo" });
    expect((await h.run(run!.id)).status).toBe("waiting");
    expect(h.sentTexts("dm.private_reply")).toEqual([]); // never called again
  });

  it("uses one echo for one row only", async () => {
    platform.reconcileUnavailable = true;
    const run = await funnelWhosePrivateReplyTimesOut(true);
    await h.receiveDmEcho({ mid: "mid_echo_1", text: QUESTION, to: "u1" });
    await h.runUntilIdle();
    expect((await dmRow(run.id)).status).toBe("done");
    // A second row with the same words must not be proven by the echo the first one already holds.
    const second = { run_id: run.id, payload: { text: QUESTION }, created_at: new Date(Date.now() - 1000) };
    const { echoProvingSent } = await import("../../src/db/contacts.js");
    expect(await echoProvingSent(h.db, second)).toBeUndefined();
    expect(await query(h.db, `select 1 from outbox_actions where status = 'dead'`)).toHaveLength(0);
  });
});
