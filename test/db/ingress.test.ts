// Ingress and the schema it writes into: one transaction stores the event and its match job; a redelivery is
// dropped by the dedup key. Plus migrate, run twice.
import { describe, expect, it } from "vitest";
import type { InboundEvent } from "../../src/adapters/types.js";
import { migrate } from "../../src/db/migrate.js";
import { query } from "../../src/db/pool.js";
import { ingest, ingestAll } from "../../src/ingress/ingress.js";
import { testDb } from "../support/db.js";
import { accountQueueRow } from "../support/rows.js";

const db = testDb();
const NOW = new Date();
const eventOf = (overrides: Partial<InboundEvent> = {}): InboundEvent => ({
  platform: "instagram", socialAccountId: "acct_1",
  platformEventId: "c1", kind: "comment.created", platformTs: NOW, payload: { text: "pricing" }, ...overrides,
});

describe("ingest", () => {
  it("stores the event and a match job for it, and counts the job", async () => {
    const id = await ingest(db, eventOf());
    expect(await query(db, `select id, kind, payload, consumed_by_run_id from inbound_events`)).toEqual([{ id, kind: "comment.created", payload: { text: "pricing" }, consumed_by_run_id: null }]);
    expect(await query(db, `select kind, event_id from jobs`)).toEqual([{ kind: "match", event_id: id }]);
    expect((await accountQueueRow(db, "jobs"))!.pending_count).toBe(1);
  });

  it("drops a redelivery (same platform, account, kind and platform id), whatever its time, without a second job", async () => {
    expect(await ingest(db, eventOf())).toBeDefined();
    expect(await ingest(db, eventOf({ payload: { text: "edited" }, platformTs: new Date(NOW.getTime() + 60_000) }))).toBeUndefined();
    expect(await query(db, `select 1 from jobs`)).toHaveLength(1);
  });

  it("keeps events that differ in any part of the key", async () => {
    const stored = await ingestAll(db, [
      eventOf(),
      eventOf({ kind: "message.received" }),
      eventOf({ platformEventId: "c2" }),
      eventOf({ socialAccountId: "acct_2" }),
      eventOf({ platform: "tiktok" }),
      eventOf(),
    ]);
    expect(stored).toBe(5);
    expect((await accountQueueRow(db, "jobs"))!.pending_count).toBe(4); // the fifth is acct_2's
  });
});

describe("migrate", () => {
  it("runs again without changing anything", async () => {
    const before = await query(db, `select name from schema_migrations order by name`);
    await migrate(db);
    expect(await query(db, `select name from schema_migrations order by name`)).toEqual(before);
  });
});
