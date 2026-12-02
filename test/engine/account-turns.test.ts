// Account turns through the engine: a viral account does not starve a quiet one, and a funnel runs without empty
// turns (phase A picking an account whose phase B finds nothing). The phase A rules themselves are db/queues.
import { describe, expect, it } from "vitest";
import { query } from "../../src/db/pool.js";
import { JOB_BATCH_SIZE } from "../../src/worker/jobs.js";
import { PRICING_DEFINITION } from "../support/builders.js";
import { ACCOUNT, ACCOUNT_B } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import { recordingLog } from "../support/fake-platform.js";

const h = await createEngine();

describe("account turns", () => {
  it("serves a quiet account on the turn after a viral account's first batch", async () => {
    await h.createAutomation(PRICING_DEFINITION, { account: ACCOUNT });
    await h.createAutomation(PRICING_DEFINITION, { account: ACCOUNT_B });
    // More than one batch of jobs for the viral account, then one job for the quiet one.
    for (let i = 0; i <= JOB_BATCH_SIZE; i++) await h.receiveComment({ id: `viral_${i}`, text: "pricing", from: `v${i}`, account: ACCOUNT });
    await h.receiveComment({ id: "quiet_1", text: "pricing", from: "q1", account: ACCOUNT_B });
    await h.runJobBatchAs("t"); // the viral account's first batch (least recently served first: both never served)
    await h.runJobBatchAs("t"); // the quiet account's turn comes before the viral account's second batch
    expect(await query(h.db, `select 1 from runs where social_account_id = $1`, [ACCOUNT_B.id])).toHaveLength(1);
    expect(await query(h.db, `select 1 from runs where social_account_id = $1`, [ACCOUNT.id])).toHaveLength(JOB_BATCH_SIZE);
  });

  it("runs the funnel without a single empty turn", async () => {
    await h.createAutomation(PRICING_DEFINITION);
    const recorded = recordingLog();
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await h.runUntilIdle({ log: recorded.log });
    await h.receiveDm({ mid: "m1", text: "me@example.com", from: "u1" });
    await h.runUntilIdle({ log: recorded.log });
    expect((await h.runs()).map((r) => r.status)).toEqual(["completed"]);
    for (const queue of ["jobs", "outbox:comment_reply", "outbox:dm"]) {
      expect(recorded.turns(queue)).toBeGreaterThan(0);
      expect(recorded.emptyTurns(queue)).toBe(0);
    }
  });
});
