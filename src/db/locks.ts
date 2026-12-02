import { query, type Tx } from "./pool.js";

/**
 * Global lock order: contact → runs → run_steps → outbox/jobs/account_queues. Everything about one person is
 * serialised on their contact row. No transaction locks two contacts.
 */
export const lockContact = async (tx: Tx, contactId: string): Promise<void> => {
  await query(tx, `select id from contacts where id = $1 for update`, [contactId]);
};
