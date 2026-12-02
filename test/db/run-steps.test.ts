// The rows of a wait: `run_steps` in `waiting` are the open waits. Every write here is guarded by
// `status = 'waiting'`, so a row consumed or expired concurrently is left alone.
import { describe, expect, it } from "vitest";
import { query, withTx } from "../../src/db/pool.js";
import {
  cancelSiblingRows, completeTimerRow, expireWaitRows, insertWaitRows, isWaitStillOpen, markEventConsumedBy, rowsOfStep, tryConsumeWaitRow, waitingRowsOfRun,
} from "../../src/db/run-steps.js";
import { testDb } from "../support/db.js";
import { insertRun, runStepRows, secsFromNowMs } from "../support/rows.js";

const db = testDb();
const tx = <T>(f: Parameters<typeof withTx<T>>[1]) => withTx(db, f);
const statuses = async (runId: string) => Object.fromEntries((await runStepRows(db, runId)).map((r) => [`${r.step_id}@${r.attempt}`, r.status]));
const anyOf = [{ suffix: ".00.message", condition: { kind: "message" as const } }, { suffix: ".01.comment", condition: { kind: "comment" as const } }];

describe("insertWaitRows and rowsOfStep", () => {
  it("opens one waiting row per condition, with the condition as input", async () => {
    const run = await insertRun(db);
    await tx((t) => insertWaitRows(t, run.id, "s3", 1, anyOf));
    const rows = await tx((t) => rowsOfStep(t, run.id, "s3"));
    expect(rows.map((r) => [r.step_id, r.status, r.input])).toEqual([
      ["s3.00.message", "waiting", { condition: { kind: "message" } }],
      ["s3.01.comment", "waiting", { condition: { kind: "comment" } }],
    ]);
  });

  it("returns the latest attempt only", async () => {
    const run = await insertRun(db);
    await tx((t) => insertWaitRows(t, run.id, "s3", 1, [{ suffix: "", condition: { kind: "message" } }]));
    await tx((t) => insertWaitRows(t, run.id, "s3", 2, [{ suffix: "", condition: { kind: "message" } }]));
    expect((await tx((t) => rowsOfStep(t, run.id, "s3"))).map((r) => r.attempt)).toEqual([2]);
  });

  it("matches the step id literally: `_` and `%` are not wildcards, and `s3` is not `s30`", async () => {
    const run = await insertRun(db);
    await tx((t) => insertWaitRows(t, run.id, "s_1", 1, [{ suffix: "", condition: { kind: "message" } }]));
    await tx((t) => insertWaitRows(t, run.id, "sx1", 1, anyOf));
    await tx((t) => insertWaitRows(t, run.id, "s30", 1, [{ suffix: "", condition: { kind: "message" } }]));
    expect((await tx((t) => rowsOfStep(t, run.id, "s_1"))).map((r) => r.step_id)).toEqual(["s_1"]);
    expect(await tx((t) => rowsOfStep(t, run.id, "s3"))).toEqual([]);
  });
});

describe("consuming and closing rows", () => {
  it("consumes a waiting row once, recording the event and vars", async () => {
    const run = await insertRun(db);
    await tx((t) => insertWaitRows(t, run.id, "s3", 1, [{ suffix: "", condition: { kind: "message" } }]));
    const [row] = await tx((t) => waitingRowsOfRun(t, run.id));
    expect(await tx((t) => tryConsumeWaitRow(t, row!.id, { event_id: "ev_1", vars: { email: "a@b.co" } }))).toBe(true);
    expect(await tx((t) => tryConsumeWaitRow(t, row!.id, { event_id: "ev_2", vars: {} }))).toBe(false);
    expect((await runStepRows(db, run.id))[0]).toMatchObject({ status: "done", output: { event_id: "ev_1", vars: { email: "a@b.co" } } });
    expect(await tx((t) => waitingRowsOfRun(t, run.id))).toEqual([]);
  });

  it("completes a timer row as success, and leaves a row that is no longer waiting", async () => {
    const run = await insertRun(db);
    await tx((t) => insertWaitRows(t, run.id, "s3", 1, [{ suffix: "", condition: { kind: "timer", secs: 5 } }]));
    const [row] = await runStepRows(db, run.id);
    await tx((t) => completeTimerRow(t, row!.id));
    expect((await runStepRows(db, run.id))[0]).toMatchObject({ status: "done", output: { timer: true } });
    await query(db, `update run_steps set status = 'expired', output = null where id = $1`, [row!.id]);
    await tx((t) => completeTimerRow(t, row!.id));
    expect((await runStepRows(db, run.id))[0]).toMatchObject({ status: "expired", output: null });
  });

  it("expires every waiting row of the step, marking after_max when asked, and nothing of another step", async () => {
    const run = await insertRun(db);
    await tx((t) => insertWaitRows(t, run.id, "s3", 1, anyOf));
    await tx((t) => insertWaitRows(t, run.id, "s4", 1, [{ suffix: "", condition: { kind: "message" } }]));
    await tx((t) => expireWaitRows(t, run.id, "s3", "after_max"));
    expect(await statuses(run.id)).toEqual({ "s3.00.message@1": "expired", "s3.01.comment@1": "expired", "s4@1": "waiting" });
    expect((await runStepRows(db, run.id)).filter((r) => r.step_id.startsWith("s3.")).map((r) => r.error_class)).toEqual(["after_max", "after_max"]);
    await tx((t) => expireWaitRows(t, run.id, "s4"));
    expect((await runStepRows(db, run.id)).find((r) => r.step_id === "s4")).toMatchObject({ status: "expired", error_class: null });
  });

  it("cancels a wait.any's other condition rows, not the one that won", async () => {
    const run = await insertRun(db);
    await tx((t) => insertWaitRows(t, run.id, "s3", 1, anyOf));
    const [winner] = await runStepRows(db, run.id);
    await tx((t) => tryConsumeWaitRow(t, winner!.id, { event_id: "ev_1", vars: {} }));
    await tx((t) => cancelSiblingRows(t, run.id, "s3"));
    expect(await statuses(run.id)).toEqual({ "s3.00.message@1": "done", "s3.01.comment@1": "cancelled" });
  });
});

describe("isWaitStillOpen (the sender's reprompt gate)", () => {
  const openWait = async () => {
    const run = await insertRun(db, { status: "waiting", stepId: "s3" });
    await tx((t) => insertWaitRows(t, run.id, "s3", 1, anyOf));
    return run;
  };

  it("is open while the run waits on the step with a waiting row, before the deadline", async () => {
    const run = await openWait();
    expect(await tx((t) => isWaitStillOpen(t, run.id, "s3", new Date(secsFromNowMs(60))))).toBe(true);
    expect(await tx((t) => isWaitStillOpen(t, run.id, "s3", null))).toBe(true);
  });

  it.each([
    ["past the deadline", async () => undefined, new Date(Date.now() - 1000)],
    ["the run moved to another step", async (runId: string) => { await query(db, `update runs set current_step_id = 's4' where id = $1`, [runId]); }, null],
    ["the run is not waiting", async (runId: string) => { await query(db, `update runs set status = 'paused_account' where id = $1`, [runId]); }, null],
    ["no row is waiting", async (runId: string) => { await query(db, `update run_steps set status = 'expired' where run_id = $1`, [runId]); }, null],
  ])("is closed %s", async (_name, change, deadline) => {
    const run = await openWait();
    await change(run.id);
    expect(await tx((t) => isWaitStillOpen(t, run.id, "s3", deadline))).toBe(false);
  });
});

describe("markEventConsumedBy", () => {
  it("records the run on the event, once: a second run cannot take it", async () => {
    const run = await insertRun(db);
    const other = await insertRun(db);
    await query(db, `insert into inbound_events (id, platform, social_account_id, platform_event_id, kind, platform_ts, payload) values ('ev_1', 'instagram', 'acct_1', 'm1', 'message.received', now(), '{}')`);
    expect(await tx((t) => markEventConsumedBy(t, { id: "ev_1" }, run.id))).toBe(true);
    expect(await tx((t) => markEventConsumedBy(t, { id: "ev_1" }, other.id))).toBe(false);
    expect(await query(db, `select consumed_by_run_id from inbound_events`)).toEqual([{ consumed_by_run_id: run.id }]);
  });
});
