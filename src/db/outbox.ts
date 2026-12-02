/**
 * Writes to one outbox row by the worker that holds it.
 *
 * Every statement here is fenced by the row's token (`attempts`, bumped by
 * every claim and by cancel): `where id = $1 and attempts = $2`. If the row
 * was re-claimed or cancelled since we took it, the token moved, the update
 * matches nothing and `LostRowError` is thrown — the other side's verdict
 * stands, ours is rolled back. Each write also requires
 * the row to be still in flight (`queued` or `sending`), so a verdict written a
 * second time — a retried write whose first commit did land — matches nothing.
 */
import { queryOne, type Tx } from "./pool.js";
import type { OutboxRow } from "./rows.js";

/** The row is no longer ours. withTx rolls the transaction back; the sender reports "lost". */
export class LostRowError extends Error {
  constructor() {
    super("outbox row no longer ours: lease expired, or token moved (re-claimed or cancelled)");
  }
}

const fencedUpdate = async (tx: Tx, row: OutboxRow, setClause: string, params: readonly unknown[]): Promise<void> => {
  const updated = await queryOne(
    tx,
    `update outbox_actions set ${setClause} where id = $1 and attempts = $2 and status in ('queued', 'sending') returning id`,
    [row.id, row.attempts, ...params],
  );
  if (!updated) throw new LostRowError();
};

/** The platform accepted the action. */
export const markDone = (tx: Tx, row: OutboxRow, platformResult: unknown): Promise<void> =>
  fencedUpdate(tx, row, `status = 'done', finished_at = now(), platform_result = $3, lease_owner = null, lease_until = null`, [platformResult]);

/** The action will never succeed (terminal error or retries exhausted); the run decides what to do next. */
export const markFailed = (tx: Tx, row: OutboxRow, errorCode: string, detail: unknown): Promise<void> =>
  fencedUpdate(tx, row, `status = 'failed', finished_at = now(), lease_owner = null, lease_until = null, error_class = $3, error_detail = $4`, [errorCode, detail]);

/** A bug or an unverifiable crash: the row is the record for a human; the run's status is set elsewhere. */
export const markDead = (tx: Tx, row: OutboxRow, errorCode: string, detail: unknown): Promise<void> =>
  fencedUpdate(tx, row, `status = 'dead', finished_at = now(), lease_owner = null, lease_until = null, error_class = $3, error_detail = $4`, [errorCode, detail]);

/** A retryable error: back to the queue, due after `delaySecs`. */
export const scheduleRetry = (tx: Tx, row: OutboxRow, delaySecs: number, detail: unknown): Promise<void> =>
  fencedUpdate(tx, row, `status = 'queued', lease_owner = null, lease_until = null, next_attempt_at = now() + make_interval(secs => $3), error_class = 'retryable', error_detail = $4`, [delaySecs, detail]);

/**
 * Back to the queue, due now, with a fresh retry budget (needs-human: the account's pause keeps it from being
 * claimed; a token replaced meanwhile or reconcile absent: send it normally).
 */
export const requeue = (tx: Tx, row: OutboxRow, errorCode: string | null, detail: unknown): Promise<void> =>
  fencedUpdate(tx, row, `status = 'queued', next_attempt_at = now(), lease_owner = null, lease_until = null, retrying_since = null, error_class = $3, error_detail = $4`, [errorCode, detail]);

/** Cancel the row: status `cancelled`, and take the token like every cancel. Used for a reprompt whose wait is over (the sender reports `withdrawn`). */
export const markCancelled = (tx: Tx, row: OutboxRow): Promise<void> =>
  fencedUpdate(tx, row, `status = 'cancelled', finished_at = now(), lease_owner = null, lease_until = null, attempts = attempts + 1`, []);

/** Is the token still ours? Used where a run update must not outlive the row's ownership. */
export const isStillOurs = async (tx: Tx, row: OutboxRow): Promise<boolean> =>
  Boolean(await queryOne(tx, `select 1 from outbox_actions where id = $1 and attempts = $2`, [row.id, row.attempts]));
