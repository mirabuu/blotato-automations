/**
 * Recording what happened to one outbox row after the adapter answered.
 *
 * One transaction per row. The four error classes each have one
 * function below; `recordVerdict` only dispatches. A fenced write that finds
 * the row no longer ours throws LostRowError, the transaction rolls back and
 * the sender reports "lost".
 */
import type { AdapterError, SendReceipt } from "../adapters/types.js";
import { accountIdOfQueueKey } from "../automation/ids.js";
import { markDead, markDone, markFailed, requeue, scheduleRetry, isStillOurs, LostRowError } from "../db/outbox.js";
import { withTx, query, queryOne, type Db, type Tx } from "../db/pool.js";
import { decrementPending, holdAccountQueueForReauth, isNonBlockingRow, isRepromptRow, outboxQueueName, pauseAccountQueue } from "../db/queues.js";
import type { OutboxRow } from "../db/rows.js";
import { DEAD_LETTERABLE_STATUSES } from "../advancer/runs.js";
import { scheduleAdvance } from "../db/jobs.js";
import type { Logger } from "../log.js";

/**
 * A retryable error becomes `failed` (error_class `retry_exhausted`) once the row has been failing for this long
 * (backoff from 5 s, capped at 30 min), so a platform outage of a few minutes does not drop the action.
 */
export const RETRY_BUDGET_SECS = 30 * 60;
/** A safety net under the time budget: claims count, and a row claimed this often gives up whatever the time. */
export const MAX_SEND_ATTEMPTS = 25;

/** What became of one row: `retry_scheduled` = the row is back in the queue, due after a backoff (nothing has been resent yet); `withdrawn` = a reprompt whose wait was over, cancelled instead of sent. */
export type SendOutcome = "done" | "failed" | "retry_scheduled" | "rate_limited" | "dead" | "paused" | "lost" | "withdrawn";

/**
 * The adapter's answer. An error from a platform call carries the access token the call was made with
 * (`usedAccessToken`), so a needs-human answer can tell a token that is still current from one replaced by a
 * re-auth while the call was in flight.
 */
type AdapterAnswer = { receipt: SendReceipt } | { error: AdapterError; usedAccessToken?: string | null };

export const recordVerdict = (db: Db, row: OutboxRow, log: Logger, answer: AdapterAnswer): Promise<SendOutcome> =>
  withTx(db, async (tx) => {
    if ("receipt" in answer) return recordSent(tx, row, answer.receipt, log);
    switch (answer.error.errorClass) {
      case "retryable":
        return recordRetryable(tx, row, answer.error);
      case "terminal":
        return recordTerminal(tx, row, answer.error);
      case "needs_human":
        return pauseAccountForReauth(tx, row, answer.error, "usedAccessToken" in answer ? answer.usedAccessToken : undefined);
      case "bug":
        return deadLetterRow(tx, row, "bug", answer.error);
      case "outcome_unknown":
        // Nobody could prove the call went out or did not (sender.ts, settleUnknownOutcome): a human decides.
        return deadLetterRow(tx, row, "outcome_unknown", answer.error);
    }
  });

/**
 * The echo of a DM we had given up on arrived: the platform itself says it went out.
 * The dead row becomes `done` with the echo's message id, and the run it stopped goes on. Under the contact
 * lock; lock order runs → outbox. Returns false when the row was retried or settled meanwhile.
 */
export const recordProvenByEcho = async (tx: Tx, row: OutboxRow, platformObjectId: string): Promise<boolean> => {
  const run = await queryOne<{ id: string; social_account_id: string; status: string; error: Record<string, unknown> | null }>(tx, `select id, social_account_id, status, error from runs where id = $1 for update`, [row.run_id]);
  const settled = await queryOne(
    tx,
    `update outbox_actions set status = 'done', platform_result = $2, error_class = null, finished_at = now()
     where id = $1 and status = 'dead' returning id`,
    [row.id, storedReceipt({ platformObjectId, mode: "proven_by_echo" })],
  );
  if (!settled) return false;
  // Only the run this row stopped: a run that needs attention for another reason stays where it is.
  if (run?.status === "needs_attention" && run.error?.["action"] === row.id) {
    await query(tx, `update runs set status = 'awaiting_action', error = null where id = $1`, [run.id]);
    await scheduleAdvance(tx, run, new Date());
  }
  return true;
};

/** Sent: record the platform's answer, free the counter, schedule the run's advance so the advancer moves on. */
const recordSent = async (tx: Tx, row: OutboxRow, receipt: SendReceipt, log: Logger): Promise<SendOutcome> => {
  await markDone(tx, row, storedReceipt(receipt));
  await decrementPending(tx, row.queue_key, outboxQueueName(row.action_class));
  if (receipt.recipientId) await warnOnRecipientMismatch(tx, row, receipt.recipientId, log);
  await scheduleRunAdvance(tx, row);
  return "done";
};

/**
 * Retryable: back to the queue with backoff, or `failed` once the retry budget is spent. An account-level rate
 * limit also pauses the class, and the outcome `rate_limited` tells the batch to stop calling that account.
 */
const recordRetryable = async (tx: Tx, row: OutboxRow, error: AdapterError): Promise<SendOutcome> => {
  if (error.pause) {
    // A rate limit is not a failure of the row: the class waits for the platform's reset, which can outlast the
    // retry budget, so the budget is neither started nor checked (only the claim cap is). The batch stops either way.
    await pauseAccountQueue(tx, row.queue_key, outboxQueueName(row.action_class), new Date(Date.now() + error.pause.secs * 1000));
    if (row.attempts >= MAX_SEND_ATTEMPTS) await failRetryExhausted(tx, row, error);
    else await scheduleRetry(tx, row, error.retryAfterSecs ?? backoffSecs(row.attempts), error);
    return "rate_limited";
  }
  const budget = await queryOne<{ spent: boolean }>(
    tx,
    `update outbox_actions set retrying_since = coalesce(retrying_since, now()) where id = $1 and attempts = $2
     returning now() - retrying_since >= make_interval(secs => $3) as spent`,
    [row.id, row.attempts, RETRY_BUDGET_SECS],
  );
  if (!budget) throw new LostRowError();
  if (budget.spent || row.attempts >= MAX_SEND_ATTEMPTS) {
    await failRetryExhausted(tx, row, error);
    return "failed";
  }
  await scheduleRetry(tx, row, error.retryAfterSecs ?? backoffSecs(row.attempts), error);
  return "retry_scheduled";
};

/** Out of retries: `failed` with `retry_exhausted`, and the step's on_error decides. */
const failRetryExhausted = async (tx: Tx, row: OutboxRow, error: AdapterError): Promise<void> => {
  await markFailed(tx, row, "retry_exhausted", error);
  await decrementPending(tx, row.queue_key, outboxQueueName(row.action_class));
  await scheduleRunAdvance(tx, row);
};

/** Terminal: the action can never succeed; the run's on_error policy decides what happens next. */
const recordTerminal = async (tx: Tx, row: OutboxRow, error: AdapterError): Promise<SendOutcome> => {
  await markFailed(tx, row, error.code, error);
  await decrementPending(tx, row.queue_key, outboxQueueName(row.action_class));
  await scheduleRunAdvance(tx, row); // the step's on_error decides
  return "failed";
};

/**
 * Needs a human (token expired, permission lost): nothing on this account can
 * be sent until someone re-authorises it. The account's active runs are paused
 * (remembering where they were), the row goes back to the queue, and the
 * account's platform queues are paused until re-auth lifts them.
 *
 * Lock order is social_accounts → runs → outbox_actions → account_queues: the
 * account row first, as re-auth resume takes it (api/commands.ts), so the two
 * cannot deadlock; runs are locked in id order so two senders cannot either.
 * This verdict is about the account, not the row, so it applies even if the
 * row itself is no longer ours, unless the call used a token that a re-auth has
 * replaced meanwhile: then the account is fine and the row is simply resent.
 */
const pauseAccountForReauth = async (tx: Tx, row: OutboxRow, error: AdapterError, usedAccessToken: string | null | undefined): Promise<SendOutcome> => {
  if (row.social_account_id) {
    const account = await queryOne<{ access_token: string | null }>(tx, `select access_token from social_accounts where id = $1 for update`, [row.social_account_id]);
    if (usedAccessToken !== undefined && account && account.access_token !== usedAccessToken) {
      await requeue(tx, row, "stale_token", error);
      return "retry_scheduled";
    }
  }
  await query(
    tx,
    `update runs set paused_from = status, status = 'paused_account'
     where id in (
       select id from runs
       where social_account_id = $1 and status in ('running', 'awaiting_action', 'waiting')
       order by id for update)`,
    [row.social_account_id],
  );
  await requeue(tx, row, "needs_human", error).catch(swallowLostRowError);
  for (const actionClass of ["comment_reply", "dm"] as const) {
    await holdAccountQueueForReauth(tx, row.queue_key, outboxQueueName(actionClass));
  }
  return "paused";
};

/**
 * Dead letter: the row is the record, the run goes to needs_attention and stays there until
 * a UI retry, nothing schedules its advance. Only an active run is set to needs_attention: one that
 * was cancelled or finished while the row was mid-send stays as it is. The
 * run is updated first (lock order) but only while the row is still ours;
 * the fenced row update then either lands or rolls everything back. A reprompt
 * is a side effect of its wait, not a step: its dead row is the record and the
 * alert, and the run keeps waiting for the user.
 */
export const deadLetterRow = async (tx: Tx, row: OutboxRow, errorCode: string, detail: unknown): Promise<SendOutcome> => {
  if (!isRepromptRow(row) && !isNonBlockingRow(row) && (await isStillOurs(tx, row))) {
    await query(
      tx,
      `update runs set status = 'needs_attention', error = $2 where id = $1 and status = any($3)`,
      [row.run_id, { error_class: "dead_action", action: row.id, detail }, DEAD_LETTERABLE_STATUSES],
    );
  }
  await markDead(tx, row, errorCode, detail);
  await decrementPending(tx, row.queue_key, outboxQueueName(row.action_class));
  return "dead";
};

/** The private-reply recipient should be the contact's user; a mismatch is a counted warning. */
const warnOnRecipientMismatch = async (tx: Tx, row: OutboxRow, recipientId: string, log: Logger): Promise<void> => {
  const contact = await queryOne<{ platform_user_id: string }>(
    tx,
    `select c.platform_user_id from contacts c join runs r on r.contact_id = c.id where r.id = $1`,
    [row.run_id],
  );
  if (contact && contact.platform_user_id !== recipientId) {
    log.warn(
      { metric: "private_reply_recipient_mismatch", run: row.run_id, action: row.id, expected: contact.platform_user_id, got: recipientId },
      "private reply recipient differs from the contact",
    );
  }
};

/** Exponential backoff with equal jitter (half fixed, half random): 5 s, 10 s, 20 s … capped at 30 min. */
export const backoffSecs = (attempts: number): number => Math.min(1800, 5 * 2 ** (attempts - 1)) * (0.5 + Math.random() / 2);

/**
 * The receipt as `outbox_actions.platform_result` stores it (and the timeline returns it): snake_case like every
 * other column and API field, spelled out here so renaming the TypeScript type never changes the stored format.
 */
const storedReceipt = (receipt: SendReceipt): Record<string, unknown> => ({
  platform_object_id: receipt.platformObjectId,
  mode: receipt.mode,
  ...(receipt.recipientId !== undefined ? { recipient_id: receipt.recipientId } : {}),
  ...(receipt.httpStatus !== undefined ? { http_status: receipt.httpStatus } : {}),
});

/** The verdict is the run's to act on: schedule its advance, unless the run did not wait for this row (a public reply). */
const scheduleRunAdvance = async (tx: Tx, row: OutboxRow): Promise<void> => {
  if (!isNonBlockingRow(row)) await scheduleAdvance(tx, { id: row.run_id, social_account_id: accountIdOfQueueKey(row.queue_key) }, new Date());
};

const swallowLostRowError = (e: unknown): void => {
  if (!(e instanceof LostRowError)) throw e;
};
