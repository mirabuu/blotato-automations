// Time moves in the data, never by sleeping. Every time comparison in the engine is "a stored timestamp against
// now" (claims and leases use SQL now(), re-derivation uses Date.now()), so moving every stored time back by N
// seconds is the same as the clock moving forward by N, for every component at once.
import { query, type Db } from "../../src/db/pool.js";

/**
 * The clock moves forward by `secs`: every timestamptz of every table (found in the catalogue) and the one time
 * stored in JSON, a reprompt's `wait_deadline`. `±infinity` stays infinite, so a needs-human pause stays paused.
 * Past about 24 h every contact's DM window closes too (`last_inbound_at` moves back), so a test that asserts what
 * happens to a DM after the clock moves should use a wait under 24 h: otherwise the outbound policy refuses the DM
 * first and the test proves nothing.
 */
export const advanceClock = async (db: Db, secs: number): Promise<void> => {
  const columns = await query<{ table_name: string; column_name: string }>(
    db,
    `select col.table_name, col.column_name
     from information_schema.columns col
     join pg_class c on c.relname = col.table_name
     join pg_namespace n on n.oid = c.relnamespace and n.nspname = 'public'
     where col.table_schema = 'public' and col.data_type = 'timestamp with time zone'
       and c.relkind = 'r'`,
  );
  for (const { table_name, column_name } of columns) {
    await query(db, `update "${table_name}" set "${column_name}" = "${column_name}" - make_interval(secs => $1) where "${column_name}" is not null`, [secs]);
  }
  await query(
    db,
    `update outbox_actions set payload = jsonb_set(payload, '{wait_deadline}', to_jsonb((payload->>'wait_deadline')::timestamptz - make_interval(secs => $1)))
     where payload ? 'wait_deadline'`,
    [secs],
  );
};

/** One row's lease has run out (the worker holding it stalled or died). The token is untouched. */
export const expireLease = async (db: Db, table: "outbox_actions" | "jobs", id: string): Promise<void> => {
  await query(db, `update ${table} set lease_until = now() - interval '1 second' where id = $1`, [id]);
};

/** One row's `column` happened `secs` earlier than it says. */
export const backdate = async (db: Db, table: string, id: string, column: string, secs: number): Promise<void> => {
  await query(db, `update "${table}" set "${column}" = "${column}" - make_interval(secs => $2) where id = $1`, [id, secs]);
};
