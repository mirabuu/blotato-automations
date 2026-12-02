// The engine under test, driven deterministically: no LISTEN, no timers. Events enter through the HTTP route that
// feeds our ingress; matcher, advancer and sender run in explicit batches; reads go straight to the tables.
import { sameAdapterForEveryPlatform, type AdapterLookup, type PlatformAdapter } from "../../src/adapters/types.js";
import { createAutomation as createAutomationCommand } from "../../src/api/commands.js";
import { buildServer } from "../../src/api/server.js";
import type { ActionClass } from "../../src/automation/actions.js";
import { query, queryOne, withTx, type Tx } from "../../src/db/pool.js";
import { claimOutboxRows } from "../../src/db/queues.js";
import type { OutboxRow, RunRow } from "../../src/db/rows.js";
import type { EventBody } from "../../src/ingress/event-body.js";
import type { Logger } from "../../src/log.js";
import { AutomationCache } from "../../src/matcher/automation-cache.js";
import { sendClaimedRow, sendNextBatch } from "../../src/sender/sender.js";
import { runNextJobBatch } from "../../src/worker/jobs.js";
import { releaseDeadWorkerSlots, sweepStuckRuns } from "../../src/worker/sweep.js";
import { commentEvent, dmEvent, echoEvent, PRICING_DEFINITION, type CommentInput, type DmInput, type EchoInput } from "./builders.js";
import { ACCOUNT, queueKeyOf, testDb, type TestAccount } from "./db.js";
import { platform, silentLog } from "./fake-platform.js";
import { accountQueueRow } from "./rows.js";

export type Engine = Awaited<ReturnType<typeof createEngine>>;

export type OutboxView = { id: string; run_id: string; step_id: string; action_type: string; status: string; error_class: string | null; error_detail: Record<string, unknown> | null; attempts: number; payload: Record<string, unknown> };

export const createEngine = async (options: { adapterLookup?: AdapterLookup } = {}) => {
  const db = testDb();
  const app = await buildServer(db);
  const automationCache = new AutomationCache(0); // no cache in tests: every lookup hits the table
  const lookupFor = (adapter?: PlatformAdapter): AdapterLookup => (adapter ? sameAdapterForEveryPlatform(adapter) : options.adapterLookup ?? sameAdapterForEveryPlatform(platform));

  // --- events in ------------------------------------------------------------
  /** Post one event to the route that feeds our ingress. Returns how many events were stored: 1, or 0 for a redelivery. */
  const receive = async (body: EventBody): Promise<number> => {
    const res = await app.inject({ method: "POST", url: "/events", payload: body });
    if (res.statusCode !== 200) throw new Error(`event refused: ${res.statusCode} ${res.body}`);
    return (res.json() as { inserted: boolean }).inserted ? 1 : 0;
  };
  const receiveComment = (comment: CommentInput) => receive(commentEvent(comment));
  const receiveDm = (dm: DmInput) => receive(dmEvent(dm));
  const receiveDmEcho = (echo: EchoInput) => receive(echoEvent(echo));

  /** Create an automation through the command (going through HTTP is the api tests' job). Returns its id. */
  const createAutomation = (definition: unknown, opts: { account?: TestAccount | null; name?: string; priority?: number } = {}) => {
    const account = opts.account === undefined ? ACCOUNT : opts.account;
    return createAutomationCommand(db, {
      client_id: account?.clientId ?? ACCOUNT.clientId, social_account_id: account?.id ?? null,
      name: opts.name ?? "automation", priority: opts.priority ?? 100, definition,
    });
  };

  // --- driving the workers -------------------------------------------------
  const senderDeps = (adapter?: PlatformAdapter, log: Logger = silentLog) => ({ adapterLookup: lookupFor(adapter), log });
  /** One sender batch for one action class, as worker `workerId`. */
  const sendBatch = (actionClass: ActionClass, opts: { adapter?: PlatformAdapter; workerId?: string; log?: Logger } = {}) =>
    sendNextBatch(db, actionClass, senderDeps(opts.adapter, opts.log), opts.workerId ?? "test");
  /** One claimed row sent outside a batch: `row.attempts` is the token the claim handed out. */
  const sendRow = (row: OutboxRow, adapter?: PlatformAdapter) => sendClaimedRow(db, row, senderDeps(adapter));
  /** One jobs batch (matcher + advancer) as worker `workerId`. */
  const runJobBatchAs = (workerId: string, opts: { leaseSecs?: number; renewAfterMs?: number; automationCache?: AutomationCache; log?: Logger } = {}) =>
    runNextJobBatch(db, opts.automationCache ?? automationCache, workerId, opts.log ?? silentLog, opts.leaseSecs, opts.renewAfterMs);
  /** Matcher + advancer until nothing is due; outbox rows stay queued so a test can look at them first. */
  const runJobsUntilIdle = async (maxLoops = 100): Promise<void> => {
    for (let i = 0; i < maxLoops; i++) if ((await runJobBatchAs("test")) === 0) return;
    throw new Error(`runJobsUntilIdle: still busy after ${maxLoops} loops`);
  };
  /** Matcher, advancer and sender until nothing is due. `log` sees the workers' lines. */
  const runUntilIdle = async (opts: { log?: Logger } = {}, maxLoops = 100): Promise<void> => {
    const log = opts.log ?? silentLog;
    for (let i = 0; i < maxLoops; i++) {
      let served = await runJobBatchAs("test", { log });
      for (const actionClass of ["comment_reply", "dm", "internal"] as const) served += (await sendBatch(actionClass, { log })).claimed;
      if (served === 0) return;
    }
    throw new Error(`runUntilIdle: still busy after ${maxLoops} loops`);
  };
  /** The stuck-run sweep, reconciling with the fake platform (or a test's own adapter). */
  const sweep = (adapter?: PlatformAdapter) => sweepStuckRuns(db, silentLog, lookupFor(adapter));
  /** The every-few-seconds task that gives back dead workers' batch slots. */
  const releaseDeadSlots = () => releaseDeadWorkerSlots(db, silentLog);

  /** The usual opening: an automation (the pricing funnel by default), one comment, everything run. Returns the run. */
  const startFunnel = async (definition: unknown = PRICING_DEFINITION, comment: CommentInput = { id: "c1", text: "pricing", from: "u1" }): Promise<RunRow> => {
    await createAutomation(definition);
    await receiveComment(comment);
    await runUntilIdle();
    const runs = await query<RunRow>(db, `select * from runs order by started_at, id`);
    if (runs.length !== 1) throw new Error(`startFunnel: expected one run, found ${runs.length}`);
    return runs[0]!;
  };

  // --- leases, by hand: a claim, a row left `sending` ------------------------
  /** Phase B as worker `workerId`: lease up to `maxRows` due rows of the account's class; each row's `attempts` is its token. */
  const claimOutboxAs = (workerId: string, maxRows = 2, actionClass: ActionClass = "comment_reply", account: TestAccount = ACCOUNT) =>
    withTx(db, (tx) => claimOutboxRows(tx, queueKeyOf(account), actionClass, maxRows, workerId));
  /** Worker `workerId` claimed the row (token 1) and marked it `sending`: still mid-call (live lease) or dead mid-call (expired). */
  const markSendingAs = async (id: string, workerId: string, lease: "live" | "expired" = "expired") => {
    await query(db, `update outbox_actions set status = 'sending', attempts = 1, lease_owner = $2, lease_until = now() + $3::interval where id = $1`, [id, workerId, lease === "live" ? "1 minute" : "-1 second"]);
  };

  // --- reading state ---------------------------------------------------------
  const runs = () => query<RunRow>(db, `select * from runs order by started_at, id`);
  const run = async (id: string) => (await queryOne<RunRow>(db, `select * from runs where id = $1`, [id]))!;
  const jobs = () => query<{ id: string; kind: string; run_id: string | null; run_at: Date; lease_until: Date | null }>(db, `select id, kind, run_id, run_at, lease_until from jobs order by run_at, id`);
  const outbox = (runId?: string) => query<OutboxView>(db, `select id, run_id, step_id, action_type, status, error_class, error_detail, attempts, payload from outbox_actions where $1::text is null or run_id = $1 order by created_at, step_id, action_type`, [runId ?? null]);
  const runSteps = (runId: string) => query<{ step_id: string; attempt: number; status: string; error_class: string | null; output: Record<string, unknown> | null }>(db, `select step_id, attempt, status, error_class, output from run_steps where run_id = $1 order by started_at, step_id`, [runId]);
  const stepRow = async (runId: string, stepId: string) => (await runSteps(runId)).find((s) => s.step_id === stepId)!;
  const accountQueue = async (queue: string, account: TestAccount = ACCOUNT) => (await accountQueueRow(db, queue, account))!;
  const event = (platformEventId: string) => queryOne<{ kind: string; contact_id: string | null; consumed_by_run_id: string | null }>(db, `select kind, contact_id, consumed_by_run_id from inbound_events where platform_event_id = $1`, [platformEventId]);
  const contacts = () => query<{ platform_user_id: string; last_inbound_at: Date | null; opted_out: boolean }>(db, `select platform_user_id, last_inbound_at, opted_out from contacts order by platform_user_id`);
  const sentTexts = (type?: Parameters<typeof platform.sentTexts>[0]) => platform.sentTexts(type);
  /** The platform's id of the run's sent action of this type: what the platform's echo of that message carries as its message id. */
  const platformIdOf = async (runId: string, actionType: string): Promise<string> =>
    (await queryOne<{ id: string }>(db, `select platform_result->>'platform_object_id' as id from outbox_actions where run_id = $1 and action_type = $2 and status = 'done'`, [runId, actionType]))!.id;
  /** The account's collected fields, as `GET /accounts/:id/leads` answers. */
  const leads = async (account: TestAccount = ACCOUNT) =>
    ((await app.inject({ method: "GET", url: `/accounts/${account.id}/leads` })).json() as { leads: Array<{ platform_user_id: string; key: string; value: string; source_run_id: string }> }).leads;

  return {
    db, app, platform, automationCache,
    receive, receiveComment, receiveDm, receiveDmEcho, createAutomation, startFunnel,
    sendBatch, sendRow, runJobBatchAs, runJobsUntilIdle, runUntilIdle, sweep, releaseDeadSlots, claimOutboxAs, markSendingAs,
    runs, run, jobs, outbox, runSteps, stepRow, accountQueue, event, contacts, sentTexts, platformIdOf, leads,
    withTx: <T>(f: (tx: Tx) => Promise<T>) => withTx(db, f),
  };
};
