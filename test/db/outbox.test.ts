// The sender's writes to a row it holds: each one lands with the claim's token and is refused (LostRowError) once
// the token has moved — a re-claim or a cancel happened, and that side's verdict stands.
import { beforeEach, describe, expect, it } from "vitest";
import { query, withTx, type Tx } from "../../src/db/pool.js";
import { isStillOurs, LostRowError, markCancelled, markDead, markDone, markFailed, requeue, scheduleRetry } from "../../src/db/outbox.js";
import type { OutboxRow } from "../../src/db/rows.js";
import { testDb } from "../support/db.js";
import { allowCounterDrift } from "../support/expect.js";
import { insertOutboxRow, insertRun, outboxRow, secsFromNowMs } from "../support/rows.js";

const db = testDb();
beforeEach(() => allowCounterDrift()); // rows are inserted without their counters

/** A `sending` row we claimed with token 1. */
const heldRow = async (): Promise<OutboxRow> => insertOutboxRow(db, await insertRun(db), { status: "sending", attempts: 1, leaseInSecs: 60 });
const tokenMoved = (row: OutboxRow) => query(db, `update outbox_actions set attempts = attempts + 1 where id = $1`, [row.id]);

const writes: Array<[string, (tx: Tx, row: OutboxRow) => Promise<void>, Record<string, unknown>]> = [
  ["markDone", (tx, row) => markDone(tx, row, { platformObjectId: "pf_1" }), { status: "done", platform_result: { platformObjectId: "pf_1" }, lease_until: null }],
  ["markFailed", (tx, row) => markFailed(tx, row, "window_closed", { code: "window_closed" }), { status: "failed", error_class: "window_closed", error_detail: { code: "window_closed" }, lease_until: null }],
  ["markDead", (tx, row) => markDead(tx, row, "bug", { code: "schema" }), { status: "dead", error_class: "bug", error_detail: { code: "schema" }, lease_until: null }],
  ["scheduleRetry", (tx, row) => scheduleRetry(tx, row, 30, { code: "500" }), { status: "queued", error_class: "retryable", lease_until: null }],
  ["requeue", (tx, row) => requeue(tx, row, "needs_human", { code: "190" }), { status: "queued", error_class: "needs_human", lease_until: null }],
  ["markCancelled", (tx, row) => markCancelled(tx, row), { status: "cancelled", attempts: 2, lease_until: null }],
];

describe.each(writes)("%s", (_name, write, expected) => {
  it("lands while the token is ours", async () => {
    const row = await heldRow();
    await withTx(db, (tx) => write(tx, row));
    expect(await outboxRow(db, row.id)).toMatchObject(expected);
  });

  it("throws LostRowError and changes nothing once the token moved", async () => {
    const row = await heldRow();
    await tokenMoved(row);
    await expect(withTx(db, (tx) => write(tx, row))).rejects.toBeInstanceOf(LostRowError);
    expect(await outboxRow(db, row.id)).toMatchObject({ status: "sending", attempts: 2 });
  });
});

describe("the due time a write sets", () => {
  it("scheduleRetry backs off by the delay; requeue makes the row due now", async () => {
    const retried = await heldRow();
    await withTx(db, (tx) => scheduleRetry(tx, retried, 90, null));
    expect(Math.abs((await outboxRow(db, retried.id)).next_attempt_at.getTime() - secsFromNowMs(90))).toBeLessThan(2000);
    const requeued = await heldRow();
    await withTx(db, (tx) => requeue(tx, requeued, null, null));
    expect(Math.abs((await outboxRow(db, requeued.id)).next_attempt_at.getTime() - Date.now())).toBeLessThan(2000);
  });

  it("a finished row records when", async () => {
    const row = await heldRow();
    await withTx(db, (tx) => markDone(tx, row, {}));
    expect((await outboxRow(db, row.id)).finished_at).not.toBeNull();
  });
});

describe("isStillOurs", () => {
  it("is true until the token moves", async () => {
    const row = await heldRow();
    expect(await withTx(db, (tx) => isStillOurs(tx, row))).toBe(true);
    await tokenMoved(row);
    expect(await withTx(db, (tx) => isStillOurs(tx, row))).toBe(false);
  });
});
