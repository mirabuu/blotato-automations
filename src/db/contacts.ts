import { query, queryOne, type Db, type Tx } from "./pool.js";
import type { ContactFieldRow, ContactRow, OutboxRow } from "./rows.js";

/**
 * Contacts and what they told us: whose message an echo was, and `contact_fields`,
 * where a collected answer (the email) outlives its run. One named function per statement.
 */

/** The contact of a platform user on an account, locked: the scope lock of an event that has no upsert (an echo). */
export const lockContactOfPlatformUser = async (tx: Tx, socialAccountId: string, platform: string, platformUserId: string): Promise<ContactRow | undefined> =>
  queryOne<ContactRow>(tx, `select * from contacts where social_account_id = $1 and platform = $2 and platform_user_id = $3 for update`, [socialAccountId, platform, platformUserId]);

/**
 * Did the engine send this message to the contact? True for a DM row that recorded this platform id, and for any
 * DM row of theirs still `sending`: its call is in progress and its id not yet recorded, so the echo may be its own.
 * An echo that is neither is a message someone else sent from the account (a person in the inbox).
 */
export const wasSentByEngine = async (tx: Tx, contactId: string, platformObjectId: string): Promise<boolean> =>
  Boolean(await queryOne(
    tx,
    `select 1 from outbox_actions o join runs r on r.id = o.run_id
     where r.contact_id = $1 and o.action_class = 'dm'
       and (o.status = 'sending' or o.platform_result->>'platform_object_id' = $2)
     limit 1`,
    [contactId, platformObjectId],
  ));

/** An echo belongs to this contact (the matcher resolved who it was sent to): what the read-back below searches by. */
export const setEventContact = async (tx: Tx, event: { id: string }, contactId: string): Promise<void> => {
  await query(tx, `update inbound_events set contact_id = $2 where id = $1`, [event.id, contactId]);
};

/** How far the platform's clock and ours may disagree when an echo's time is compared with a row's. */
const ECHO_CLOCK_SKEW_SECS = 60;

/**
 * Proof that a DM went out: the platform echoes every message the account sends. The echo of this row's text to this
 * row's contact, not older than the row and not already the recorded id of another row, is that proof; its message
 * id is returned. Absence proves nothing (an echo can be late), so the caller never reads "not found" as "not sent".
 */
export const echoProvingSent = async (db: Db, row: Pick<OutboxRow, "run_id" | "payload" | "created_at">): Promise<string | undefined> =>
  (await queryOne<{ platform_event_id: string }>(
    db,
    `select e.platform_event_id
     from runs r join inbound_events e on e.contact_id = r.contact_id
     where r.id = $1 and e.kind = 'message.echo' and e.payload->>'text' = $2
       and e.platform_ts >= $3::timestamptz - make_interval(secs => $4)
       and not exists (
         select 1 from outbox_actions o join runs r2 on r2.id = o.run_id
         where r2.contact_id = r.contact_id and o.platform_result->>'platform_object_id' = e.platform_event_id)
     order by e.platform_ts limit 1`,
    [row.run_id, String(row.payload["text"] ?? ""), row.created_at, ECHO_CLOCK_SKEW_SECS],
  ))?.platform_event_id;

/**
 * The reverse lookup, for an echo that arrives after its row was given up on: the contact's oldest DM row that is
 * dead because nobody could tell whether it went out, with this text, planned before the echo.
 */
export const deadDmProvenByEcho = async (tx: Tx, contactId: string, echo: { text: string; at: Date }): Promise<OutboxRow | undefined> =>
  queryOne<OutboxRow>(
    tx,
    `select o.* from outbox_actions o join runs r on r.id = o.run_id
     where r.contact_id = $1 and o.action_class = 'dm' and o.status = 'dead'
       and o.error_class in ('outcome_unknown', 'reconcile_unavailable')
       and o.payload->>'text' = $2 and o.created_at <= $3::timestamptz + make_interval(secs => $4)
     order by o.created_at limit 1`,
    [contactId, echo.text, echo.at, ECHO_CLOCK_SKEW_SECS],
  );

/** Store a collected answer on the contact; a newer answer to the same key replaces the value. */
export const saveContactField = async (tx: Tx, field: { contactId: string; key: string; value: string; runId: string }): Promise<void> => {
  await query(
    tx,
    `insert into contact_fields (contact_id, social_account_id, key, value, source_run_id)
     select c.id, c.social_account_id, $2, $3, $4 from contacts c where c.id = $1
     on conflict (contact_id, key) do update set value = excluded.value, source_run_id = excluded.source_run_id, updated_at = now()`,
    [field.contactId, field.key, field.value, field.runId],
  );
};

export type LeadRow = Pick<ContactFieldRow, "contact_id" | "key" | "value" | "source_run_id" | "updated_at"> & Pick<ContactRow, "platform_user_id" | "username">;

/** An account's collected fields with their contacts, newest first. */
export const contactFieldsOfAccount = async (db: Db, socialAccountId: string, limit: number): Promise<LeadRow[]> =>
  query<LeadRow>(
    db,
    `select f.contact_id, c.platform_user_id, c.username, f.key, f.value, f.source_run_id, f.updated_at
     from contact_fields f join contacts c on c.id = f.contact_id
     where f.social_account_id = $1
     order by f.updated_at desc, f.contact_id, f.key limit $2`,
    [socialAccountId, limit],
  );
