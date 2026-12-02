/**
 * The sender: the only component that calls a platform.
 *
 *   sendNextBatch        claim a batch for one account (claimOutboxBatch), send each row and release what we did not reach (sendClaimedBatch)
 *   sendClaimedRow       one row: load what the adapter needs, mark `sending`, call, record the verdict
 *   settleUnknownOutcome a call that timed out: look for proof it went out, never resend on a guess
 *   reconcileRow         the sweep's half: a `sending` row whose worker never finished the call, settled the same way
 *
 * Ownership of a row is a lease plus a token (`row.attempts`): every write is
 * fenced by the token (db/outbox.ts). A claimed row stays `queued` under the
 * lease until the moment of the call; `sending` means "a call is in progress".
 * So a row we never reached is simply sent later, and a row that expires as
 * `sending` is never re-claimed by a worker — only the sweep reconciles it.
 */
import type { AdapterError, PlatformAccount, AdapterLookup, PlatformAdapter, ReconcileAnswer, SendRequest } from "../adapters/types.js";
import { INTERNAL_ACCOUNT, INTERNAL_PLATFORM } from "../adapters/webhook.js";
import type { ActionClass } from "../automation/actions.js";
import { echoProvingSent } from "../db/contacts.js";
import { LostRowError, markCancelled, requeue, scheduleRetry } from "../db/outbox.js";
import { withTx, queryOne, type Db } from "../db/pool.js";
import { claimOutboxRows, claimAccountTurn, decrementPending, isRepromptRow, outboxQueueName, recountAccountQueue, registerWork, releaseAccountTurn, releaseUnsentRows, renewLeases, tryMarkSending } from "../db/queues.js";
import { isWaitStillOpen } from "../db/run-steps.js";
import type { ContactRow, OutboxRow, RunRow } from "../db/rows.js";
import type { Logger } from "../log.js";
import { buildSendRequest } from "./outbound.js";
import { backoffSecs, deadLetterRow, MAX_SEND_ATTEMPTS, recordVerdict, type SendOutcome } from "./verdict.js";

/**
 * Rows per batch. Small on purpose: a batch calls its rows one after another, so with two batches per account at
 * most two calls are in flight per class (four rows leased).
 */
export const OUTBOX_BATCH_SIZE = 2;
export const MAX_BATCHES_PER_ACCOUNT = 2;
/** How long a claimed row is ours; renewed right before the call. The platform call itself is capped at 10 s. */
export const OUTBOX_LEASE_SECS = 60;

/** `failed_before_call`: the row threw before any platform call; it was put back with a backoff, or dead-lettered once capped. */
type SendOutcomeCounts = Record<SendOutcome | "claimed" | "failed_before_call", number>;
type SenderDeps = Readonly<{ adapterLookup: AdapterLookup; log: Logger }>;

// ---------------------------------------------------------------------------
// One batch
// ---------------------------------------------------------------------------

const noCounts = (): SendOutcomeCounts => ({ claimed: 0, done: 0, failed: 0, retry_scheduled: 0, rate_limited: 0, dead: 0, paused: 0, lost: 0, withdrawn: 0, failed_before_call: 0 });

export const sendNextBatch = async (db: Db, actionClass: ActionClass, deps: SenderDeps, workerId: string): Promise<SendOutcomeCounts> => {
  const batch = await claimOutboxBatch(db, actionClass, workerId, deps.log);
  return batch ? sendClaimedBatch(db, actionClass, batch, deps) : noCounts();
};

/** Send a claimed batch row by row, then release what was not reached and end the account's turn. */
export const sendClaimedBatch = async (db: Db, actionClass: ActionClass, batch: OutboxBatch, deps: SenderDeps): Promise<SendOutcomeCounts> => {
  const counts = noCounts();
  const queue = outboxQueueName(actionClass);
  counts.claimed = batch.rows.length;

  try {
    for (const row of batch.rows) {
      let outcome: SendOutcome | "failed_before_call";
      try {
        outcome = await sendClaimedRow(db, row, deps);
      } catch (error) {
        // One row's failure must not cost its batch-mates their turn, nor keep the row first in line forever.
        outcome = await recoverFromThrow(db, row, error, deps);
      }
      counts[outcome] += 1;
      deps.log.info({ action: row.id, run: row.run_id, type: row.action_type, outcome }, "outbox row handled");
      // The account (needs-human) or this class (rate limit) is paused: calling it again would only hit the
      // same answer and spend another row's attempt. The rest is released below.
      if (outcome === "paused" || outcome === "rate_limited") break;
    }
  } finally {
    // Rows we did not reach are still `queued` under our lease: release them now instead of waiting for
    // the lease to run out. Finished rows have no lease; a row that threw mid-call stays `sending` for the sweep.
    await withTx(db, async (tx) => {
      await releaseUnsentRows(tx, batch.rows);
      await releaseAccountTurn(tx, batch.queueKey, queue);
      // The account's next due time is stale if this batch took every due row (a partial batch) or pushed a
      // row into backoff: set it from what is left now, instead of letting the next phase A find out empty.
      if (batch.rows.length < OUTBOX_BATCH_SIZE || counts.retry_scheduled > 0) await recountAccountQueue(tx, batch.queueKey, queue);
    });
  }
  return counts;
};

export type OutboxBatch = { queueKey: string; rows: OutboxRow[] };

/**
 * Two-phase claim in one transaction:
 *   phase A: whose turn it is — the least-recently-served account with due rows and a free batch slot;
 *   phase B: lease up to OUTBOX_BATCH_SIZE of its rows, taking their tokens.
 * An empty phase B means the counters drifted: fix them and end the turn.
 * A partial batch means we took every due row the account had: recount now, so its next due time moves
 * past our leases and a second worker does not pick the account only to find nothing.
 */
export const claimOutboxBatch = async (db: Db, actionClass: ActionClass, workerId: string, log: Logger): Promise<OutboxBatch | undefined> =>
  withTx(db, async (tx) => {
    const queue = outboxQueueName(actionClass);
    const queueKey = await claimAccountTurn(tx, queue, MAX_BATCHES_PER_ACCOUNT);
    if (!queueKey) return undefined;

    const rows = await claimOutboxRows(tx, queueKey, actionClass, OUTBOX_BATCH_SIZE, workerId, OUTBOX_LEASE_SECS);
    log.debug({ metric: rows.length === 0 ? "empty_turn" : "turn", queue, claimed: rows.length }, "account turn");
    if (rows.length === 0) {
      await recountAccountQueue(tx, queueKey, queue);
      await releaseAccountTurn(tx, queueKey, queue);
      return undefined;
    }
    if (rows.length < OUTBOX_BATCH_SIZE) await recountAccountQueue(tx, queueKey, queue);
    return { queueKey, rows };
  });

/**
 * A row whose send threw. Still `queued` under our token: it failed before any call (a lookup, a bad payload),
 * so it goes back with a backoff, or is dead-lettered once capped, like any bug. `sending`: the call may have
 * happened, so it is the sweep's to reconcile. Anything else: the row is no longer ours.
 */
const recoverFromThrow = async (db: Db, row: OutboxRow, error: unknown, deps: SenderDeps): Promise<SendOutcome | "failed_before_call"> => {
  deps.log.error({ action: row.id, run: row.run_id, err: String(error) }, "sending a row threw");
  const current = await queryOne<{ status: string }>(db, `select status from outbox_actions where id = $1 and attempts = $2`, [row.id, row.attempts]);
  if (current?.status !== "queued") return "lost"; // `sending`: the sweep's now; anything else: no longer ours
  const detail = { code: "threw_before_call", message: String(error) };
  try {
    if (row.attempts >= MAX_SEND_ATTEMPTS) return await withTx(db, (tx) => deadLetterRow(tx, row, "bug", detail));
    await withTx(db, (tx) => scheduleRetry(tx, row, backoffSecs(row.attempts), detail));
    return "failed_before_call";
  } catch (e) {
    if (e instanceof LostRowError) return "lost";
    throw e;
  }
};

// ---------------------------------------------------------------------------
// One row
// ---------------------------------------------------------------------------

/** Send one claimed row end to end. "lost" means the row stopped being ours mid-way; the other side's verdict stands. */
export const sendClaimedRow = async (db: Db, row: OutboxRow, deps: SenderDeps): Promise<SendOutcome> => {
  try {
    const call = await resolveAdapterCall(db, row, deps);
    if ("outcome" in call) return call.outcome;
    const { adapter, account, request } = call;

    if ((await markSendingOrWithdraw(db, row)) === "withdrawn") return "withdrawn";

    const sendResult = await adapter.send(account, request);
    if (!sendResult.ok && sendResult.error.errorClass === "outcome_unknown") return await settleUnknownOutcome(db, row, deps, call, sendResult.error);
    // The call happened: recording its verdict is worth a few tries, since a lost write leaves the row `sending`
    // and the sweep may only be able to dead-letter it. The write is fenced, so a retry cannot overwrite anything.
    // `return await`: a verdict that finds the token moved (the sweep took the row during a long call) must reject inside this try.
    return await withRetries(() => recordVerdict(db, row, deps.log, sendResult.ok ? { receipt: sendResult.value } : { error: sendResult.error, usedAccessToken: account.access_token }));
  } catch (e) {
    if (e instanceof LostRowError) return "lost";
    throw e;
  }
};

/**
 * The moment before the call: renew our lease so it covers the call, and set
 * the row to `sending`. Both fenced by the token. From here on a crash leaves
 * a `sending` row for the sweep, never for another worker to resend.
 *
 * A reprompt goes out only while its wait is open. Every send of a reprompt,
 * first or after a retry, a needs-human pause or the sweep's reconcile, passes
 * here, so a reprompt never goes out after the user answered, the wait timed
 * out or the run moved on: it is withdrawn instead.
 */
const markSendingOrWithdraw = (db: Db, row: OutboxRow): Promise<"sending" | "withdrawn"> =>
  withTx(db, async (tx) => {
    if (isRepromptRow(row)) {
      const deadline = typeof row.payload["wait_deadline"] === "string" ? new Date(row.payload["wait_deadline"]) : null;
      if (!(await isWaitStillOpen(tx, row.run_id, row.step_id, deadline))) {
        await markCancelled(tx, row);
        await decrementPending(tx, row.queue_key, outboxQueueName(row.action_class));
        return "withdrawn";
      }
    }
    const stillOurIds = await renewLeases(tx, "outbox_actions", [row], OUTBOX_LEASE_SECS);
    if (stillOurIds.length === 0) throw new LostRowError();
    const marked = await tryMarkSending(tx, row.id, row.attempts);
    if (!marked) throw new LostRowError();
    return "sending";
  });

// ---------------------------------------------------------------------------
// Resolving the adapter call: who to call and with what, or the verdict that pre-empts it
// ---------------------------------------------------------------------------

/** The adapter call about to be made: the three arguments of `adapter.send` / `adapter.reconcile`. */
type AdapterCall = { adapter: PlatformAdapter; account: PlatformAccount; request: SendRequest };

/**
 * Load the run, the account and the contact, pick the adapter by the
 * account's platform (internal rows belong to the sentinel platform), and
 * build the request. Anything missing is itself a verdict (bug or terminal),
 * recorded here so callers get a finished outcome back.
 */
const resolveAdapterCall = async (db: Db, row: OutboxRow, deps: SenderDeps, options: { applyPolicy?: boolean } = {}): Promise<AdapterCall | { outcome: SendOutcome }> => {
  const recordBug = (code: string, message: string) => recordVerdict(db, row, deps.log, { error: { errorClass: "bug", code, message } }).then((outcome) => ({ outcome }));

  const run = await queryOne<RunRow>(db, `select * from runs where id = $1`, [row.run_id]);
  if (!run) return recordBug("no_run", "run vanished");

  const account = row.social_account_id
    ? await queryOne<PlatformAccount>(db, `select id, platform, access_token, platform_user_id from social_accounts where id = $1`, [row.social_account_id])
    : undefined;
  // runs.contact_id is a not-null foreign key: the run's contact is there.
  const contact = (await queryOne<ContactRow>(db, `select * from contacts where id = $1`, [run.contact_id]))!;

  const platform = account?.platform ?? INTERNAL_PLATFORM;
  const adapter = deps.adapterLookup(platform);
  if (!adapter) return recordBug("no_adapter", `no adapter for platform ${platform}`);

  const requestResult = buildSendRequest(row, contact, new Date(), options);
  if (!requestResult.ok) return recordVerdict(db, row, deps.log, { error: requestResult.error }).then((outcome) => ({ outcome }));

  return { adapter, account: account ?? INTERNAL_ACCOUNT, request: requestResult.value };
};

// ---------------------------------------------------------------------------
// A call whose outcome is unknown: it timed out, or its worker died mid-call
// ---------------------------------------------------------------------------

/**
 * Did the side effect happen? The engine's own evidence first: a DM is proven sent by its echo webhook, whatever
 * the adapter can read back. Then the adapter (`found` / `absent` / `unavailable`).
 */
const readBack = async (db: Db, row: OutboxRow, call: AdapterCall): Promise<ReconcileAnswer> => {
  if (row.action_class === "dm") {
    const echoedMessageId = await echoProvingSent(db, row);
    if (echoedMessageId) return { kind: "found", receipt: { platformObjectId: echoedMessageId, mode: "proven_by_echo" } };
  }
  return call.adapter.reconcile(call.account, call.request);
};

/**
 * The call got no answer (a timeout, a connection lost after the request was written): it may have been
 * delivered, and the platform accepts no idempotency key. Proof that it went out → done. Proof that it did not →
 * an ordinary retry, with the retry budget. Neither → dead, for a human; the echo, if it comes later, settles the
 * row then (matcher, recordEcho). Never a resend on a guess.
 */
const settleUnknownOutcome = async (db: Db, row: OutboxRow, deps: SenderDeps, call: AdapterCall, error: AdapterError): Promise<SendOutcome> => {
  const answer = await readBack(db, row, call);
  if (answer.kind === "found") return withRetries(() => recordVerdict(db, row, deps.log, { receipt: answer.receipt }));
  if (answer.kind === "absent") return withRetries(() => recordVerdict(db, row, deps.log, { error: { ...error, errorClass: "retryable" } }));
  return withRetries(() => recordVerdict(db, row, deps.log, { error }));
};

/**
 * A `sending` row whose lease ran out: its worker never finished the call
 * (crashed, or stalled past the lease), so the side effect may or may not exist. The sweep already took
 * the token. Look for proof once (readBack):
 *   found       → done, as if we had sent it
 *   absent      → back to the queue, sent normally
 *   unavailable → dead, the run waits for a human
 * The webhook adapter always answers `absent`: internal actions are
 * at-least-once with an idempotency key.
 */
export const reconcileRow = async (db: Db, row: OutboxRow, deps: SenderDeps): Promise<SendOutcome | "requeued"> => {
  try {
    // The question is "did it go out?", not "may it go out now?": no outbound policy before asking. A row sent
    // again after `absent` meets the policy then, on the sender's normal path.
    const call = await resolveAdapterCall(db, row, deps, { applyPolicy: false });
    if ("outcome" in call) return call.outcome;
    const reconcileAnswer = await readBack(db, row, call);
    switch (reconcileAnswer.kind) {
      // `return await`, as in sendClaimedRow: a LostRowError must reject inside this try.
      case "found":
        return await recordVerdict(db, row, deps.log, { receipt: reconcileAnswer.receipt });
      case "absent":
        await withTx(db, async (tx) => {
          await requeue(tx, row, null, null);
          // Due now: pull the account's next due time forward, which a recount may have set past this row.
          await registerWork(tx, row.queue_key, outboxQueueName(row.action_class), new Date(), 0);
        });
        return "requeued";
      case "unavailable":
        return await withTx(db, (tx) => deadLetterRow(tx, row, "reconcile_unavailable", { message: "abandoned mid-call; platform read-back unavailable", attempts: row.attempts }));
    }
  } catch (e) {
    if (e instanceof LostRowError) return "lost";
    throw e;
  }
};

/** Run a fenced write again on a transient failure (a deadlock victim, a dropped connection); LostRowError is an answer, not a failure. */
const withRetries = async <T>(write: () => Promise<T>, tries = 3): Promise<T> => {
  for (let attempt = 1; ; attempt++) {
    try {
      return await write();
    } catch (error) {
      if (error instanceof LostRowError || attempt >= tries) throw error;
    }
  }
};
