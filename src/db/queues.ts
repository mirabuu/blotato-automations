import type { ActionClass } from "../automation/actions.js";
import { query, queryOne, type Tx } from "./pool.js";
import { notify } from "./notify.js";
import type { JobRow, OutboxRow } from "./rows.js";

/**
 * The four logical queues a worker serves. A queue is not a table: `jobs` rows
 * live in `jobs`, the three outbox queues are `outbox_actions` split by
 * `action_class`. The name is what goes into `account_queues.queue` (one row
 * per account per queue) and is the LISTEN name that `db/notify.ts` maps to a Postgres channel.
 */
type OutboxQueueName = `outbox:${ActionClass}`;
export type QueueName = "jobs" | OutboxQueueName;
export const outboxQueueName = (actionClass: ActionClass): OutboxQueueName => `outbox:${actionClass}`;

/**
 * "There is work on queue Q of key K, due at T": called whenever a job or
 * outbox row is inserted or pulled forward. Bumps the approximate pending
 * counter by `pendingDelta` (0 when only the due time moved), pulls `next_due_at`
 * forward, and NOTIFYs the queue if the work is already due. The recount after
 * an empty phase B is the safety net for the counter.
 */
export const registerWork = async (tx: Tx, queueKey: string, queue: QueueName, dueAt: Date, pendingDelta = 1): Promise<void> => {
  await query(
    tx,
    `insert into account_queues (queue_key, queue, pending_count, next_due_at)
     values ($1, $2, $3, $4)
     on conflict (queue_key, queue) do update set
       pending_count = account_queues.pending_count + excluded.pending_count,
       next_due_at = case when account_queues.pending_count <= 0 then excluded.next_due_at
                          else least(account_queues.next_due_at, excluded.next_due_at) end`,
    [queueKey, queue, pendingDelta, dueAt],
  );
  if (dueAt.getTime() <= Date.now()) await notify(tx, queue, queueKey);
};

/**
 * Phase A: whose turn it is in this queue. Picks the least-recently-served
 * account with due work that is not paused and is under its concurrency cap,
 * locks that one account_queues row (SKIP LOCKED), marks it served and counts
 * one more batch in flight; `releaseAccountTurn` ends the turn. Returns the
 * account's key, or undefined when no account qualifies.
 *
 * Platform rate limits are not checked here: the quota is shared with every
 * other caller of the platform API, so only that API client can know it. The
 * worker reacts to its answer instead (a rate-limit verdict pauses the class).
 */
export const claimAccountTurn = async (tx: Tx, queue: QueueName, maxBatches: number): Promise<string | undefined> =>
  (await queryOne<{ queue_key: string }>(
    tx,
    `update account_queues aq set last_served_at = now(), in_flight = in_flight + 1
     where (aq.queue_key, aq.queue) = (
       select queue_key, queue from account_queues
       where queue = $1 and pending_count > 0 and next_due_at <= now()
         and (paused_until is null or paused_until < now()) and not awaiting_reauth
         and in_flight < $2
       order by last_served_at asc
       limit 1 for update skip locked)
     returning aq.queue_key`,
    [queue, maxBatches],
  ))?.queue_key;

/**
 * Phase B for the jobs queue: lease up to `maxRows` due jobs of this key. The claim
 * takes the fencing token: `attempts` is bumped and returned, and every later
 * write by the worker to the row carries it (renewLeases, deleteJobIfOurs).
 */
export const claimJobs = async (tx: Tx, queueKey: string, maxRows: number, workerId: string, leaseSecs = 30): Promise<JobRow[]> =>
  query<JobRow>(
    tx,
    `with claimed as (
       update jobs set lease_owner = $3, lease_until = now() + make_interval(secs => $4), attempts = attempts + 1
       where id in (
         select id from jobs
         where queue_key = $1 and run_at <= now() and (lease_until is null or lease_until < now())
         order by run_at, id limit $2 for update skip locked)
       returning id, kind, queue_key, run_id, event_id, run_at, attempts)
     select * from claimed order by run_at, id`,
    [queueKey, maxRows, workerId, leaseSecs],
  );

/**
 * Phase B for an outbox queue: lease up to `maxRows` due `queued` rows of this key
 * and class, unleased or lease-expired (a worker died before calling, or
 * released them un-executed): they are simply sent. A `sending` row is never
 * claimed here — its lease expiring means a crash mid-call, and only the
 * stuck-run sweep touches it (claimRowsToReconcile). The status is left
 * alone: `sending` is set by the sender right before the call (tryMarkSending).
 * The claim takes the fencing token: `attempts` is bumped and returned, and
 * every later write by the worker to the row carries it. `lease_owner` names
 * the worker (the slot release counts live owners). The batch comes back in due order (an UPDATE's
 * RETURNING order is not the subquery's), so the sender calls the oldest first.
 */
export const claimOutboxRows = async (
  tx: Tx, queueKey: string, actionClass: ActionClass, maxRows: number, workerId: string, leaseSecs = 60,
): Promise<OutboxRow[]> =>
  query<OutboxRow>(
    tx,
    `with claimed as (
       update outbox_actions set lease_owner = $4, lease_until = now() + make_interval(secs => $5), attempts = attempts + 1
       where id in (
         select id from outbox_actions
         where queue_key = $1 and action_class = $2 and next_attempt_at <= now()
           and status = 'queued' and (lease_until is null or lease_until < now())
         order by next_attempt_at, id limit $3 for update skip locked)
       returning *)
     select * from claimed order by next_attempt_at, id`,
    [queueKey, actionClass, maxRows, workerId, leaseSecs],
  );

/**
 * The sweep's claim, phase B with no phase A: `sending` rows whose lease ran
 * out — the worker crashed or stalled with an adapter call in progress, and the
 * sweep will ask the platform what happened (reconcile). Takes the token (a late worker's writes
 * find zero rows) under a fresh lease (a sweep that dies here is retried by the next one)
 * and leaves the status for reconcile to decide.
 */
export const claimRowsToReconcile = async (tx: Tx, maxRows: number, leaseSecs = 60): Promise<OutboxRow[]> =>
  query<OutboxRow>(
    tx,
    `update outbox_actions set lease_owner = 'sweep', lease_until = now() + make_interval(secs => $2), attempts = attempts + 1
     where id in (
       select id from outbox_actions where status = 'sending' and lease_until < now()
       order by lease_until limit $1 for update skip locked)
     returning *`,
    [maxRows, leaseSecs],
  );

/**
 * The sender marks a row `sending` right before the adapter call, guarded by
 * the token: `sending` means "a call is in progress", nothing more (no lease
 * extension, no attempt count — the claim did both). Zero rows → the token
 * moved (re-claimed, cancelled) or the row is not `queued`: do not call.
 */
export const tryMarkSending = async (tx: Tx, rowId: string, token: number): Promise<boolean> =>
  (await queryOne(tx, `update outbox_actions set status = 'sending' where id = $1 and attempts = $2 and status = 'queued' returning id`, [rowId, token])) !== undefined;

type LeasedTable = "jobs" | "outbox_actions";

/** What a lease renewal needs of a job or outbox row: its id and the token the claim handed out. */
type LeasedRowRef = Pick<JobRow | OutboxRow, "id" | "attempts">;

/**
 * Extend the lease of rows we hold, guarded by their tokens; only a lease still
 * live can be extended. Returns the ids that are still ours: a missing one was
 * lost (its lease expired, or it was re-claimed or cancelled). The sender calls it
 * for one row before the adapter call; the jobs loop for the rest of its batch
 * before each job, so a slow batch never expires its tail.
 */
export const renewLeases = async (tx: Tx, table: LeasedTable, rows: readonly LeasedRowRef[], leaseSecs: number): Promise<string[]> =>
  (await query<{ id: string }>(
    tx,
    `update ${table} t set lease_until = now() + make_interval(secs => $3)
     from unnest($1::text[], $2::int[]) as r(id, attempts)
     where t.id = r.id and t.attempts = r.attempts and t.lease_until > now()
     returning t.id`,
    [rows.map((r) => r.id), rows.map((r) => r.attempts), leaseSecs],
  )).map((r) => r.id);

/** A reprompt row (keyed `run:step:reprompt:{n}`, flagged in its payload) and its complement, in SQL and in TypeScript. */
export const IS_REPROMPT_ROW_SQL = `(payload->>'reprompt')::boolean = true`;
export const IS_NOT_REPROMPT_ROW_SQL = `coalesce((payload->>'reprompt')::boolean, false) = false`;
export const isRepromptRow = (row: Pick<OutboxRow, "payload">): boolean => row.payload["reprompt"] === true;
/** A non-blocking row (a public reply): its run did not wait for it, so its verdict neither moves nor stops the run. */
export const isNonBlockingRow = (row: Pick<OutboxRow, "payload">): boolean => row.payload["blocking"] === false;
export const IS_BLOCKING_ROW_SQL = `coalesce((payload->>'blocking')::boolean, true)`;

/**
 * Release the rows of a batch that were never called: pass the whole batch. Only rows still `queued` are
 * touched (a finished row has no lease; a row left `sending` is the sweep's). Fenced by token.
 */
export const releaseUnsentRows = async (tx: Tx, rows: readonly Pick<OutboxRow, "id" | "attempts">[]): Promise<void> => {
  await query(
    tx,
    `update outbox_actions o set lease_owner = null, lease_until = null
     from unnest($1::text[], $2::int[]) as r(id, attempts)
     where o.id = r.id and o.attempts = r.attempts and o.status = 'queued'`,
    [rows.map((r) => r.id), rows.map((r) => r.attempts)],
  );
};

/** The batch is finished: the account's turn in this queue is over, its in-flight count goes down. */
export const releaseAccountTurn = async (tx: Tx, queueKey: string, queue: QueueName): Promise<void> => {
  await query(tx, `update account_queues set in_flight = greatest(in_flight - 1, 0) where queue_key = $1 and queue = $2`, [queueKey, queue]);
};

/**
 * One unit of work done (or a queued row cancelled, a job deleted): decrement
 * the approximate counter. Counts are approximate by design — a double or
 * missed decrement is drift, not corruption — and the recount after an empty
 * phase B repairs it.
 */
export const decrementPending = async (tx: Tx, queueKey: string, queue: QueueName): Promise<void> => {
  await query(tx, `update account_queues set pending_count = greatest(pending_count - 1, 0) where queue_key = $1 and queue = $2`, [queueKey, queue]);
};

/**
 * Recompute the counter and next_due_at from the rows: after an empty or partial phase B, a backoff, or the
 * sweep's under-count check.
 *
 * pending_count counts every row that will later decrement it — a row leased
 * by another worker included (its terminal commit decrements; counting only
 * unleased rows would let that decrement clamp to 0 and hide due rows from
 * phase A). The lease/due predicate applies to next_due_at only: the earlier
 * of the earliest due-able row and the earliest live lease (the row is due
 * again when it expires; `least` ignores nulls), else a second from now. An
 * abandoned `sending` row counts but is never due: the sweep reconciles it.
 */
export const recountAccountQueue = async (tx: Tx, queueKey: string, queue: QueueName): Promise<void> => {
  if (queue === "jobs") {
    await query(
      tx,
      `update account_queues aq set
         pending_count = s.cnt, next_due_at = coalesce(least(s.due, s.lease_due), now() + interval '1 second')
       from (select count(*)::int as cnt,
                    min(run_at) filter (where lease_until is null or lease_until < now()) as due,
                    min(lease_until) filter (where lease_until >= now()) as lease_due
             from jobs where queue_key = $1) s
       where aq.queue_key = $1 and aq.queue = 'jobs'`,
      [queueKey],
    );
  } else {
    const actionClass = queue.slice("outbox:".length);
    await query(
      tx,
      `update account_queues aq set
         pending_count = s.cnt, next_due_at = coalesce(least(s.due, s.lease_due), now() + interval '1 second')
       from (select count(*)::int as cnt,
                    min(next_attempt_at) filter (where status = 'queued' and (lease_until is null or lease_until < now())) as due,
                    min(lease_until) filter (where lease_until >= now()) as lease_due
             from outbox_actions
             where queue_key = $1 and action_class = $2 and status in ('queued', 'sending')) s
       where aq.queue_key = $1 and aq.queue = $3`,
      [queueKey, actionClass, queue],
    );
  }
};

/**
 * Sweep: an under-count (pending_count = 0 with a claimable row) is invisible
 * to phase A, so the recount after an empty phase B never runs for it. Find
 * every such (key, queue) — outbox: a queued/sending row of that key and
 * class; jobs: any job of the key — and recount it from the truth.
 */
export const recountUndercountedQueues = async (tx: Tx): Promise<number> => {
  const undercounted = await query<{ queue_key: string; queue: QueueName }>(
    tx,
    `select aq.queue_key, aq.queue from account_queues aq
     where aq.pending_count = 0
       and ((aq.queue = 'jobs' and exists (select 1 from jobs j where j.queue_key = aq.queue_key))
            or (aq.queue <> 'jobs' and exists (
                  select 1 from outbox_actions o
                  where o.queue_key = aq.queue_key and o.action_class = substr(aq.queue, length('outbox:') + 1)
                    and o.status in ('queued', 'sending'))))
     limit 500`,
  );
  for (const accountQueue of undercounted) await recountAccountQueue(tx, accountQueue.queue_key, accountQueue.queue);
  return undercounted.length;
};

/**
 * Pause one (key, queue) until the platform's stated reset (a rate limit). A pause only ever grows: a short pause
 * never shortens a longer one.
 */
export const pauseAccountQueue = async (tx: Tx, queueKey: string, queue: QueueName, until: Date): Promise<void> => {
  await query(
    tx,
    `insert into account_queues (queue_key, queue, paused_until) values ($1, $2, $3)
     on conflict (queue_key, queue) do update set paused_until = greatest(account_queues.paused_until, excluded.paused_until)`,
    [queueKey, queue, until],
  );
};

/** Hold one (key, queue) until the account is re-authorised (a token error). Independent of a rate-limit pause. */
export const holdAccountQueueForReauth = async (tx: Tx, queueKey: string, queue: QueueName): Promise<void> => {
  await query(
    tx,
    `insert into account_queues (queue_key, queue, awaiting_reauth) values ($1, $2, true)
     on conflict (queue_key, queue) do update set awaiting_reauth = true`,
    [queueKey, queue],
  );
};

/** Re-auth: release the account's held queues and make them due now. A rate-limit pause runs out on its own. */
export const unpauseAccountQueues = async (tx: Tx, queueKey: string): Promise<void> => {
  await query(tx, `update account_queues set awaiting_reauth = false, next_due_at = least(next_due_at, now()) where queue_key = $1 and awaiting_reauth`, [queueKey]);
};
