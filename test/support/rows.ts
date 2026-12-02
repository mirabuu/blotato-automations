// Rows written straight into the tables, for db-level tests of one statement: no matcher, advancer or sender in
// between. Only the columns a test cares about are parameters; the rest take the schema's defaults.
import { createAutomation } from "../../src/api/commands.js";
import type { ActionClass } from "../../src/automation/actions.js";
import { newId } from "../../src/automation/ids.js";
import { query, queryOne, type Db } from "../../src/db/pool.js";
import type { JobRow, OutboxRow, RunRow, RunStepRow } from "../../src/db/rows.js";
import { PRICING_DEFINITION } from "./builders.js";
import { ACCOUNT, queueKeyOf, type TestAccount } from "./db.js";

const ACTION_TYPE_OF: Record<ActionClass, string> = { comment_reply: "comment.reply", dm: "dm.send", internal: "http.webhook" };
const at = (secsFromNow: number) => new Date(Date.now() + secsFromNow * 1000);

/** A run of the pricing funnel for a contact of its own, inserted as it stands at `stepId` with `status`. */
export const insertRun = async (db: Db, opts: { account?: TestAccount; status?: RunRow["status"]; stepId?: string } = {}): Promise<RunRow> => {
  const account = opts.account ?? ACCOUNT;
  const automationId = await createAutomation(db, { client_id: account.clientId, social_account_id: account.id, name: "a", priority: 100, definition: PRICING_DEFINITION });
  const id = newId();
  await query(db, `insert into contacts (id, social_account_id, platform, platform_user_id) values ($1, $2, 'instagram', 'u_' || $1)`, [`ct_${id}`, account.id]);
  return (await queryOne<RunRow>(
    db,
    `insert into runs (id, automation_id, automation_version_id, social_account_id, contact_id, trigger_event_id, trigger_event_key, status, current_step_id)
     select $1, a.id, a.current_version_id, $2, $3, 'ev_' || $1, $2 || ':comment.created:' || $1, $4, $5 from automations a where a.id = $6
     returning *`,
    [id, account.id, `ct_${id}`, opts.status ?? "waiting", opts.stepId ?? "s3", automationId],
  ))!;
};

type OutboxRowSpec = {
  actionClass?: ActionClass;
  account?: TestAccount;
  status?: OutboxRow["status"];
  /** Due this many seconds from now (negative: overdue). */
  dueInSecs?: number;
  /** Lease ends this many seconds from now (negative: expired); no lease when omitted. */
  leaseInSecs?: number;
  attempts?: number;
  payload?: Record<string, unknown>;
  stepId?: string;
};

/** One outbox row of `run`. The counter is not touched: a test that cares sets it. */
export const insertOutboxRow = async (db: Db, run: Pick<RunRow, "id">, spec: OutboxRowSpec = {}): Promise<OutboxRow> => {
  const actionClass = spec.actionClass ?? "comment_reply";
  const account = spec.account ?? ACCOUNT;
  const id = newId();
  return (await queryOne<OutboxRow>(
    db,
    `insert into outbox_actions (id, run_id, step_id, social_account_id, queue_key, action_type, action_class, payload, idempotency_key, status, next_attempt_at, attempts, lease_owner, lease_until)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14) returning *`,
    [id, run.id, spec.stepId ?? "s1", account.id, queueKeyOf(account), ACTION_TYPE_OF[actionClass], actionClass, spec.payload ?? { text: "hi" }, `key:${id}`,
      spec.status ?? "queued", at(spec.dueInSecs ?? 0), spec.attempts ?? 0, spec.leaseInSecs === undefined ? null : "w", spec.leaseInSecs === undefined ? null : at(spec.leaseInSecs)],
  ))!;
};

/** One `match` job of the account (no run behind it). */
export const insertJob = async (db: Db, spec: { account?: TestAccount; dueInSecs?: number; leaseInSecs?: number; attempts?: number; runId?: string } = {}): Promise<JobRow> => {
  const id = newId();
  return (await queryOne<JobRow>(
    db,
    `insert into jobs (id, kind, queue_key, run_id, event_id, run_at, attempts, lease_owner, lease_until) values ($1, $2, $3, $4, $5, $6, $7, $8, $9) returning *`,
    [id, spec.runId ? "advance" : "match", queueKeyOf(spec.account ?? ACCOUNT), spec.runId ?? null, spec.runId ? null : `ev_${id}`, at(spec.dueInSecs ?? 0), spec.attempts ?? 0,
      spec.leaseInSecs === undefined ? null : "w", spec.leaseInSecs === undefined ? null : at(spec.leaseInSecs)],
  ))!;
};

type AccountQueueSpec = { pending?: number; dueInSecs?: number; inFlight?: number; pausedUntil?: Date | null; awaitingReauth?: boolean; servedSecsAgo?: number };

/** One account_queues row, as a test wants it. */
export const setAccountQueue = async (db: Db, queue: string, account: TestAccount, spec: AccountQueueSpec = {}): Promise<void> => {
  await query(
    db,
    `insert into account_queues (queue_key, queue, pending_count, next_due_at, in_flight, paused_until, awaiting_reauth, last_served_at) values ($1, $2, $3, $4, $5, $6, $7, $8)
     on conflict (queue_key, queue) do update set pending_count = excluded.pending_count, next_due_at = excluded.next_due_at, in_flight = excluded.in_flight,
       paused_until = excluded.paused_until, awaiting_reauth = excluded.awaiting_reauth, last_served_at = excluded.last_served_at`,
    [queueKeyOf(account), queue, spec.pending ?? 1, at(spec.dueInSecs ?? 0), spec.inFlight ?? 0, spec.pausedUntil ?? null, spec.awaitingReauth ?? false,
      spec.servedSecsAgo === undefined ? "-infinity" : at(-spec.servedSecsAgo)],
  );
};

export const accountQueueRow = async (db: Db, queue: string, account: TestAccount = ACCOUNT) =>
  queryOne<{ pending_count: number; next_due_at: Date; in_flight: number; paused_until: Date | null; awaiting_reauth: boolean; last_served_at: Date }>(
    db, `select pending_count, next_due_at, in_flight, paused_until, awaiting_reauth, last_served_at from account_queues where queue_key = $1 and queue = $2`, [queueKeyOf(account), queue],
  );

export const outboxRow = async (db: Db, id: string) => (await queryOne<OutboxRow & { lease_owner: string | null; lease_until: Date | null; error_detail: unknown }>(db, `select * from outbox_actions where id = $1`, [id]))!;
export const runStepRows = (db: Db, runId: string) => query<RunStepRow & { error_class: string | null }>(db, `select * from run_steps where run_id = $1 order by step_id, attempt`, [runId]);

/** `secs` from now, to compare a stored time with (`toBeCloseTo` on milliseconds, a second of slack). */
export const secsFromNowMs = (secs: number): number => Date.now() + secs * 1000;
