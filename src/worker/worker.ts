/**
 * One worker process runs the whole funnel, forever. The example automation —
 * a "pricing" comment → public reply → DM asking for an email → wait → DM with
 * the link — passes through three roles, and this file is the only one that
 * knows all three:
 *
 *   comment "pricing"   ──► ingress (api/) stores the event and a `match` job
 *   `match` job         ──► MATCHER  (matcher/):  which automation, or which waiting run, wants this
 *                                                 event? Starts a run, or hands the event to a wait,
 *                                                 then schedules the run's `advance` job.
 *   `advance` job       ──► ADVANCER (advancer/): plans the run's next step: an outbox row
 *                                                 ("send this") or a wait ("wait for a reply or
 *                                                 a deadline"). Never calls a platform.
 *   outbox row          ──► SENDER   (sender/):   calls the platform, records the verdict, schedules
 *                                                 the run's `advance` job.
 *
 * Jobs and outbox rows are the hand-offs between the three. They live in
 * Postgres queues (db/queues.ts), so a crash loses nothing: another worker
 * picks the work up. Each queue is served one account at a time, the account
 * served longest ago first, so a viral post cannot starve other customers.
 *
 * Several workers run this same code, and each works on several batches at once; the queues keep them from colliding.
 * A process may serve a subset of queues (senders on their own dynos, say).
 */
import type { AdapterLookup } from "../adapters/types.js";
import type { ActionClass } from "../automation/actions.js";
import type { Db } from "../db/pool.js";
import type { QueueName } from "../db/queues.js";
import { createLogger, type Logger } from "../log.js";
import { AutomationCache } from "../matcher/automation-cache.js";
import { claimOutboxBatch, sendClaimedBatch } from "../sender/sender.js";
import { JOB_LEASE_SECS, claimJobBatch, runClaimedJobBatch } from "./jobs.js";
import { inFlightBatches } from "./in-flight.js";
import { startLoop, type ServeOneBatch } from "./loop.js";
import { releaseDeadWorkerSlots, sweepStuckRuns } from "./sweep.js";

/** The poll fallback: the most a missed NOTIFY can cost. */
export const DEFAULT_POLL_MS = 1000;
/** The stuck-run sweep runs this often. */
export const DEFAULT_SWEEP_MS = 60_000;
/** Every worker gives back the batch slots of dead workers this often. */
export const DEFAULT_SLOT_RELEASE_MS = 5000;

/**
 * Batches one process has in flight at the same time, per queue. A sender spends its time waiting for the
 * platform, so one at a time would cap a process at one platform call in flight, whatever the load: eight batches
 * per outbox queue instead. A jobs batch waits for Postgres, and two at once is what one account may have in
 * flight anyway. Each batch is claimed like any other (phase A picks whose turn it is, an account holds at most
 * its two slots), so the rotation and the per-account cap are unchanged: more workers in one process, not a
 * bigger batch.
 */
export const JOB_BATCHES_AT_ONCE = 2;
export const OUTBOX_BATCHES_AT_ONCE = 8;

const ALL_QUEUES: readonly QueueName[] = ["jobs", "outbox:comment_reply", "outbox:dm", "outbox:internal"];

type WorkerOptions = {
  db: Db;
  /** A second connection string: LISTEN needs a connection of its own. */
  connectionString: string;
  adapterLookup: AdapterLookup;
  /** Which queues this process serves. Default: all of them. */
  queues?: readonly QueueName[];
  /** Poll interval: the most a missed NOTIFY can cost. Default 1 s. */
  pollMs?: number;
  /** Stuck-run sweep interval. Default 60 s. */
  sweepMs?: number;
  /** Written into lease_owner: shows who holds a row, and lets the slot release count live workers. Default: pid + random. */
  workerId?: string;
  /** Batches at the same time per queue kind. Default: JOB_BATCHES_AT_ONCE and OUTBOX_BATCHES_AT_ONCE. */
  batchesAtOnce?: { jobs?: number; outbox?: number };
  log?: Logger;
};

/** Start a worker. Returns a stop function: stops claiming, lets the batch in flight finish. */
export const startWorker = async (options: WorkerOptions): Promise<() => Promise<void>> => {
  const { db, adapterLookup } = options;
  const queues = options.queues ?? ALL_QUEUES;
  const workerId = options.workerId ?? `w-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  const log = options.log ?? createLogger({ name: "worker" });
  const automationCache = new AutomationCache(); // the matcher's cache of active automations
  const senderDeps = { adapterLookup, log };

  // Each queue keeps several batches in flight (in-flight.ts); `drains` waits for them when the worker stops.
  const drains: Array<() => Promise<void>> = [];
  const inFlight = <Batch>(limit: number, claim: (leaseOwner: string) => Promise<Batch | undefined>, perform: (batch: Batch) => Promise<unknown>): ServeOneBatch => {
    const { serve, drain } = inFlightBatches({ limit, workerId, claim, perform, log });
    drains.push(drain);
    return serve;
  };
  const sendBatches = (actionClass: ActionClass): ServeOneBatch =>
    inFlight(options.batchesAtOnce?.outbox ?? OUTBOX_BATCHES_AT_ONCE, (leaseOwner) => claimOutboxBatch(db, actionClass, leaseOwner, log), (batch) => sendClaimedBatch(db, actionClass, batch, senderDeps));

  // Queue → the role that serves it: matcher and advancer for jobs, the sender for each outbox class.
  const roleByQueue: Record<QueueName, ServeOneBatch> = {
    jobs: inFlight(options.batchesAtOnce?.jobs ?? JOB_BATCHES_AT_ONCE, (leaseOwner) => claimJobBatch(db, leaseOwner, JOB_LEASE_SECS, log), (batch) => runClaimedJobBatch(db, batch, automationCache, log)),
    "outbox:comment_reply": sendBatches("comment_reply"),
    "outbox:dm": sendBatches("dm"),
    "outbox:internal": sendBatches("internal"),
  };

  const stopLoop = await startLoop({
    connectionString: options.connectionString,
    serveByQueue: Object.fromEntries(queues.map((queue) => [queue, roleByQueue[queue]])),
    // `automations` is a bare signal, not a queue: creating, publishing, disabling or enabling an automation invalidates the matcher's cache.
    onSignal: { automations: () => automationCache.invalidate() },
    periodicTasks: [
      // Every worker: a crashed worker's batch slot comes back one lease after the crash, not one sweep later.
      { name: "release dead workers' slots", everyMs: DEFAULT_SLOT_RELEASE_MS, execute: async () => { await releaseDeadWorkerSlots(db, log); } },
      // The safety net for runs whose advance job is missing or whose sender died mid-call. Only where the advancer runs.
      ...(queues.includes("jobs") ? [{ name: "stuck-run sweep", everyMs: options.sweepMs ?? DEFAULT_SWEEP_MS, execute: async () => { await sweepStuckRuns(db, log, adapterLookup); } }] : []),
    ],
    pollMs: options.pollMs ?? DEFAULT_POLL_MS,
    log,
  });
  // Stop claiming, then let every batch still in flight finish: the caller closes the pool next.
  return async () => {
    await stopLoop();
    await Promise.all(drains.map((drain) => drain()));
  };
};
