import { newId, queueKeyForAccount } from "../automation/ids.js";
import { withTx, queryOne, type Db } from "../db/pool.js";
import { enqueueMatchJob } from "../db/jobs.js";
import type { InboundEvent } from "../adapters/types.js";


/**
 * Ingress: one transaction, two inserts (event with ON CONFLICT DO NOTHING,
 * match job) and `registerWork` on the account's jobs queue. No contact lookup, no lock, so the
 * ack never waits on advancer contention. Returns the event id, or undefined
 * when the event was a redelivery. Platform-specific normalisation is Blotato's
 * existing receiver, which posts each event to `POST /events`.
 */
export const ingest = async (db: Db, event: InboundEvent): Promise<string | undefined> =>
  withTx(db, async (tx) => {
    const id = newId();
    const inserted = await queryOne<{ id: string }>(
      tx,
      `insert into inbound_events (id, platform, social_account_id, platform_event_id, kind, platform_ts, payload)
       values ($1, $2, $3, $4, $5, $6, $7)
       on conflict (platform, social_account_id, kind, platform_event_id) do nothing
       returning id`,
      [id, event.platform, event.socialAccountId, event.platformEventId, event.kind, event.platformTs, event.payload],
    );
    if (!inserted) return undefined;
    await enqueueMatchJob(tx, queueKeyForAccount(event.socialAccountId), id);
    return id;
  });

export const ingestAll = async (db: Db, events: readonly InboundEvent[]): Promise<number> => {
  let insertedCount = 0;
  for (const event of events) if (await ingest(db, event)) insertedCount += 1;
  return insertedCount;
};
