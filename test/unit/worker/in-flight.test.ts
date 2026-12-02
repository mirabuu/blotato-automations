// Several batches of one queue in flight in one process: claimed one after another, run side by side, refilled as
// they end. No database: `claim` and `perform` are the test's.
import { describe, expect, it } from "vitest";
import { inFlightBatches } from "../../../src/worker/in-flight.js";
import { latch } from "../../support/fake-platform.js";

/** A queue of `count` batches whose `perform` waits on a latch per batch; records lease owners and overlapping claims. */
const queueOf = (count: number, limit: number) => {
  const gates = Array.from({ length: count }, () => latch());
  const owners: string[] = [];
  const errors: string[] = [];
  let next = 0;
  let claiming = 0;
  let overlappingClaims = false;
  const pool = inFlightBatches<number>({
    limit, workerId: "w",
    claim: async (leaseOwner) => {
      claiming += 1;
      if (claiming > 1) overlappingClaims = true;
      await Promise.resolve();
      claiming -= 1;
      if (next >= count) return undefined;
      owners.push(leaseOwner);
      return next++;
    },
    perform: async (batch) => { await gates[batch]!.pass(); if (batch === 99) throw new Error("never"); },
    log: { error: (fields: unknown) => { errors.push(String((fields as { err: string }).err)); } } as never,
  });
  return { ...pool, gates, owners, errors, overlapped: () => overlappingClaims, claimedSoFar: () => next };
};

describe("inFlightBatches", () => {
  it("answers 0 when nothing is due and nothing is in flight", async () => {
    const q = queueOf(0, 3);
    expect(await q.serve()).toBe(0);
    await q.drain();
  });

  it("claims one after another up to the limit, each place with its own lease owner, and does not wait for the work", async () => {
    const q = queueOf(5, 3);
    expect(await q.serve()).toBe(3); // returned while all three are still running
    expect(q.owners).toEqual(["w#0", "w#1", "w#2"]);
    expect(q.overlapped()).toBe(false);
    for (const gate of q.gates) gate.release();
    await q.drain();
  });

  it("waits for one batch to end when every place is taken, then refills the place that came free", async () => {
    const q = queueOf(4, 2);
    expect(await q.serve()).toBe(2);
    let returned = false;
    const full = q.serve().then((found) => { returned = true; return found; });
    await q.gates[0]!.entered;
    await q.gates[1]!.entered;
    expect(returned).toBe(false); // both places taken: it is waiting
    q.gates[1]!.release();
    expect(await full).toBe(1);
    expect(q.claimedSoFar()).toBe(2); // waiting claimed nothing
    expect(await q.serve()).toBe(1);
    expect(q.owners).toEqual(["w#0", "w#1", "w#1"]); // the freed place, with its owner
    for (const gate of q.gates) gate.release();
    await q.drain();
  });

  it("waits for a running batch when nothing more is due, and answers 0 once all have ended", async () => {
    const q = queueOf(1, 3);
    expect(await q.serve()).toBe(1);
    const waiting = q.serve();
    q.gates[0]!.release();
    expect(await waiting).toBe(1);
    expect(await q.serve()).toBe(0);
  });

  it("logs a batch that throws, frees its place, and lets the others finish", async () => {
    const errors: string[] = [];
    let handed = 0;
    const pool = inFlightBatches<number>({
      limit: 2, workerId: "w",
      claim: async () => (handed < 2 ? handed++ : undefined),
      perform: async (batch) => { if (batch === 0) throw new Error("boom"); },
      log: { error: (fields: unknown) => { errors.push(String((fields as { err: string }).err)); } } as never,
    });
    expect(await pool.serve()).toBe(2);
    await pool.drain();
    expect(errors).toEqual(["Error: boom"]);
    expect(await pool.serve()).toBe(0);
  });
});
