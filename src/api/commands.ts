import { newId, queueKeyForAccount } from "../automation/ids.js";
import { parseNewAutomationDefinition, type AutomationDefinition } from "../automation/dsl.js";
import { lockContact } from "../db/locks.js";
import { notify } from "../db/notify.js";
import { contactFieldsOfAccount, type LeadRow } from "../db/contacts.js";
import { withTx, query, queryOne, type Db } from "../db/pool.js";
import { IS_BLOCKING_ROW_SQL, IS_NOT_REPROMPT_ROW_SQL, unpauseAccountQueues } from "../db/queues.js";
import type { OutboxRow, RunRow } from "../db/rows.js";
import { scheduleAdvance } from "../db/jobs.js";
import { ACTIVE_STATUSES, withAttemptNumber } from "../advancer/runs.js";

/**
 * Commands: what the API (and an operator) may do to runs, accounts and
 * automations. Each is one transaction and follows the lock order of db/locks.ts; the HTTP layer only maps them to routes.
 */

/** A request that cannot be carried out as asked: the HTTP layer answers 400 with the message. */
export class BadRequestError extends Error {
  readonly statusCode = 400;
  override readonly name = "BadRequestError";
}

// --- Runs ----------------------------------------------------------------

/**
 * Request a cancel: set `cancel_requested` and schedule the run's advance now; the advancer finalises it (step 1).
 * Queued rows are cancelled then, not here.
 */
export const requestRunCancel = async (db: Db, runId: string): Promise<boolean> =>
  withTx(db, async (tx) => {
    const run = await queryOne<RunRow>(tx, `update runs set cancel_requested = true where id = $1 and status = any($2) returning *`, [runId, ACTIVE_STATUSES]);
    if (!run) return false;
    await scheduleAdvance(tx, run, new Date());
    return true;
  });

/**
 * UI retry of a dead action: under the run's scope lock, and only
 * while the run is still `needs_attention` — a cancelled or finished run is
 * not reopened. Cancels the dead row, closes its timeline row, allocates
 * attempt + 1, sets the run back to awaiting_action and schedules its advance. A dead
 * reprompt or non-blocking public reply is not retried: neither stopped the run (the
 * next miss plans a new reprompt; a late public reply is worse than none).
 */
export const retryDeadAction = async (db: Db, outboxRowId: string): Promise<boolean> =>
  withTx(db, async (tx) => {
    const deadRowRef = await queryOne<{ run_id: string }>(tx, `select run_id from outbox_actions where id = $1 and status = 'dead' and ${IS_NOT_REPROMPT_ROW_SQL} and ${IS_BLOCKING_ROW_SQL}`, [outboxRowId]);
    if (!deadRowRef) return false;
    const scope = await queryOne<Pick<RunRow, "contact_id">>(tx, `select contact_id from runs where id = $1`, [deadRowRef.run_id]);
    if (!scope) return false;
    await lockContact(tx, scope.contact_id); // lock order: contact → runs → run_steps → outbox
    const run = await queryOne<RunRow>(tx, `select * from runs where id = $1 and status = 'needs_attention' for update`, [deadRowRef.run_id]);
    if (!run) return false;
    const row = await queryOne<OutboxRow>(tx, `select * from outbox_actions where id = $1 and status = 'dead' for update`, [outboxRowId]);
    if (!row) return false;
    await query(
      tx,
      `update run_steps set status = 'failed', finished_at = coalesce($4, now()), error_class = $5 where run_id = $1 and step_id = $2 and attempt = $3 and status = 'running'`,
      [run.id, row.step_id, row.attempt, row.finished_at, row.error_class],
    );
    await query(tx, `update outbox_actions set status = 'cancelled' where id = $1`, [row.id]); // a dead row already gave back its pending_count unit
    await query(tx, `update runs set status = 'awaiting_action', vars = $2, error = null where id = $1`, [run.id, withAttemptNumber(run.vars, row.step_id, row.attempt + 1)]);
    await scheduleAdvance(tx, run, new Date());
    return true;
  });

/** How many dead actions one `POST /accounts/:id/retry-dead` retries; the answer says whether more are left. */
export const RETRY_DEAD_PAGE_SIZE = 500;

/**
 * Retry every dead step action of an account, optionally only those with one error code: after a platform error
 * the adapter did not know (each row it hit went dead) is mapped, or after an outage, one call puts the account's
 * runs back to work instead of one call per row. Each row is its own transaction, as in `retryDeadAction`.
 */
export const retryDeadActionsOfAccount = async (db: Db, socialAccountId: string, errorClass?: string): Promise<{ retried: number; more: boolean }> => {
  const dead = await query<{ id: string }>(
    db,
    `select o.id from outbox_actions o join runs r on r.id = o.run_id
     where r.social_account_id = $1 and o.status = 'dead' and r.status = 'needs_attention'
       and coalesce((o.payload->>'reprompt')::boolean, false) = false and coalesce((o.payload->>'blocking')::boolean, true)
       and ($2::text is null or o.error_class = $2)
     order by o.created_at limit $3`,
    [socialAccountId, errorClass ?? null, RETRY_DEAD_PAGE_SIZE + 1],
  );
  let retried = 0;
  for (const row of dead.slice(0, RETRY_DEAD_PAGE_SIZE)) if (await retryDeadAction(db, row.id)) retried += 1;
  return { retried, more: dead.length > RETRY_DEAD_PAGE_SIZE };
};

/** The run as the UI shows it: the row, its step timeline, its outbox rows and pending jobs. */
export const runTimeline = async (db: Db, runId: string) => {
  const run = await queryOne<RunRow>(db, `select * from runs where id = $1`, [runId]);
  if (!run) return undefined;
  const runSteps = await query(db, `select * from run_steps where run_id = $1 order by started_at, step_id`, [runId]);
  const actions = await query(db, `select id, step_id, attempt, action_type, action_class, status, attempts, error_class, error_detail, platform_result, created_at, finished_at from outbox_actions where run_id = $1 order by created_at`, [runId]);
  const jobs = await query(db, `select id, kind, run_at, lease_until from jobs where run_id = $1`, [runId]);
  return { run, run_steps: runSteps, actions, jobs };
};

// --- Accounts --------------------------------------------------------------

/** How many collected fields `GET /accounts/:id/leads` answers with: the newest ones. */
export const LEADS_PAGE_SIZE = 100;

/** What an account's contacts told its automations: the newest collected fields with their contacts. */
export const accountLeads = (db: Db, socialAccountId: string): Promise<LeadRow[]> => contactFieldsOfAccount(db, socialAccountId, LEADS_PAGE_SIZE);

/**
 * Re-auth resume: the account has a new token (if given), its paused runs go back to
 * the status they were paused from and are rescheduled (the advancer re-derives), and its re-auth pauses are lifted
 * (a rate-limit pause on a class stays: the platform set it). Lock order: social_accounts → runs → account_queues,
 * the same as the sender's needs-human path. Returns how many runs were resumed.
 */
export const resumeAccount = async (db: Db, socialAccountId: string, accessToken?: string): Promise<number> =>
  withTx(db, async (tx) => {
    await query(tx, `update social_accounts set access_token = coalesce($2, access_token) where id = $1`, [socialAccountId, accessToken ?? null]);
    const runs = await query<RunRow>(
      tx,
      `update runs set status = paused_from, paused_from = null where social_account_id = $1 and status = 'paused_account' and paused_from is not null returning *`,
      [socialAccountId],
    );
    for (const run of runs) await scheduleAdvance(tx, run, new Date());
    await unpauseAccountQueues(tx, queueKeyForAccount(socialAccountId));
    return runs.length;
  });

// --- Automations -----------------------------------------------------------

type NewAutomation = { client_id: string; social_account_id?: string | null | undefined; name: string; priority?: number | undefined; definition?: unknown };

/** Create an automation with its first version, active. Throws ZodError on an invalid definition. */
export const createAutomation = async (db: Db, input: NewAutomation): Promise<string> => {
  const definition = parseNewAutomationDefinition(input.definition);
  return withTx(db, async (tx) => {
    if (input.social_account_id) {
      // Tenant isolation: an automation only ever acts as one of its own client's accounts.
      const account = await queryOne<{ client_id: string }>(tx, `select client_id from social_accounts where id = $1`, [input.social_account_id]);
      if (!account) throw new BadRequestError(`unknown social account ${input.social_account_id}`);
      if (account.client_id !== input.client_id) throw new BadRequestError(`social account ${input.social_account_id} does not belong to client ${input.client_id}`);
    }
    const automationId = newId();
    const versionId = newId();
    await query(tx, `insert into automations (id, client_id, social_account_id, name, status, priority) values ($1, $2, $3, $4, 'active', $5)`, [automationId, input.client_id, input.social_account_id ?? null, input.name, input.priority ?? 100]);
    await query(tx, `insert into automation_versions (id, automation_id, version_no, definition) values ($1, $2, 1, $3)`, [versionId, automationId, definition]);
    await query(tx, `update automations set current_version_id = $2 where id = $1`, [automationId, versionId]);
    await notify(tx, "automations", input.client_id);
    return automationId;
  });
};

/** Publish a new version (versions are immutable; running runs keep theirs). Undefined when the automation does not exist. */
export const publishAutomation = async (db: Db, automationId: string, definition: AutomationDefinition): Promise<{ version_id: string; version_no: number } | undefined> =>
  withTx(db, async (tx) => {
    const automation = await queryOne<{ client_id: string }>(tx, `select client_id from automations where id = $1 for update`, [automationId]);
    if (!automation) return undefined;
    const versionNo = (await queryOne<{ n: number }>(tx, `select coalesce(max(version_no), 0) + 1 as n from automation_versions where automation_id = $1`, [automationId]))!.n;
    const versionId = newId();
    await query(tx, `insert into automation_versions (id, automation_id, version_no, definition) values ($1, $2, $3, $4)`, [versionId, automationId, versionNo, definition]);
    // A disabled automation stays disabled until someone enables it.
    await query(tx, `update automations set current_version_id = $2 where id = $1`, [automationId, versionId]);
    await notify(tx, "automations", automation.client_id);
    return { version_id: versionId, version_no: versionNo };
  });

/** Disable / enable. Waiting runs finish either way: a user who replies still gets the link. */
export const setAutomationStatus = async (db: Db, automationId: string, status: "active" | "disabled"): Promise<boolean> =>
  withTx(db, async (tx) => {
    const automation = await queryOne<{ client_id: string }>(tx, `update automations set status = $2 where id = $1 returning client_id`, [automationId, status]);
    if (automation) await notify(tx, "automations", automation.client_id);
    return automation !== undefined;
  });

