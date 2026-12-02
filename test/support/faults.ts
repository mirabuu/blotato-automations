// Database faults on demand: a trigger that makes matching updates of outbox_actions raise, to stand in for a
// deadlock victim, a dropped connection or a bug in one row's data. Always removed by the returned function.
import { query, type Db } from "../../src/db/pool.js";

/**
 * Updates of `outbox_actions` rows that satisfy `when` (SQL over NEW) raise `message`: the next `times` of them,
 * or every one when `times` is omitted. The count lives in a sequence, which the raised error does not roll back.
 */
export const failOutboxUpdates = async (db: Db, when: string, message: string, times?: number): Promise<() => Promise<void>> => {
  await query(db, `drop sequence if exists test_fault_seq`);
  await query(db, `create sequence test_fault_seq`);
  await query(db, `create or replace function test_fail_outbox_update() returns trigger language plpgsql as $$
    begin
      if (${when}) then -- nested, not AND: Postgres may evaluate nextval first and spend the budget on any update
        if nextval('test_fault_seq') <= ${times ?? 2 ** 31 - 1} then
          raise exception '${message.replace(/'/g, "''")}';
        end if;
      end if;
      return NEW;
    end $$`);
  await query(db, `drop trigger if exists test_fail_outbox_update on outbox_actions`);
  await query(db, `create trigger test_fail_outbox_update before update on outbox_actions for each row execute function test_fail_outbox_update()`);
  return async () => {
    await query(db, `drop trigger if exists test_fail_outbox_update on outbox_actions`);
    await query(db, `drop sequence if exists test_fault_seq`);
  };
};
