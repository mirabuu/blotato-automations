// The pool survives Postgres dropping its connections (a failover, a restart, a proxy recycling them), idle or in
// the middle of a transaction: the error is logged, not thrown at the process, and the next query opens a fresh
// connection. Without the listeners these errors are uncaught exceptions, which vitest reports as a failure.
import { describe, expect, it } from "vitest";
import { createPool, query, withTx } from "../../src/db/pool.js";
import { TEST_DATABASE_URL, testDb } from "../support/db.js";
import { recordingLog } from "../support/fake-platform.js";

const lost = (r: { message: string }) => r.message.startsWith("a Postgres connection was lost");

describe("createPool", () => {
  it("logs a dropped idle connection instead of crashing, and serves the next query", async () => {
    const recorded = recordingLog();
    const pool = createPool(TEST_DATABASE_URL, recorded.log);
    try {
      const [{ pid }] = (await query<{ pid: number }>(pool, "select pg_backend_pid() as pid")) as [{ pid: number }]; // now idle in the pool
      const dropped = recorded.when(lost);
      await query(testDb(), "select pg_terminate_backend($1)", [pid]);
      await dropped;
      expect(await query(pool, "select 1 as one")).toEqual([{ one: 1 }]);
    } finally {
      await pool.end();
    }
  });

  it("fails the transaction whose connection is dropped mid-way, without crashing, and serves the next query", async () => {
    const recorded = recordingLog();
    const pool = createPool(TEST_DATABASE_URL, recorded.log);
    try {
      const dropped = recorded.when(lost);
      const transaction = withTx(pool, async (tx) => {
        const [{ pid }] = (await query<{ pid: number }>(tx, "select pg_backend_pid() as pid")) as [{ pid: number }];
        await query(testDb(), "select pg_terminate_backend($1)", [pid]); // checked out, between two statements
        await dropped;
        return query(tx, "select 1");
      });
      await expect(transaction).rejects.toThrow();
      expect(await query(pool, "select 1 as one")).toEqual([{ one: 1 }]);
      expect(pool.totalCount).toBe(1); // the broken client was discarded, not handed out again
    } finally {
      await pool.end();
    }
  });
});
