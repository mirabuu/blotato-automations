/**
 * Does one account's burst slow another account down?
 *
 * Runs the Procfile topology as separate processes (web, one advancer, one sender by default) against the pricing
 * funnel and a fake platform, in two phases: a quiet account alone (the baseline), then the same quiet account
 * while a busy one receives a burst. Reports the webhook ack time as the client sees it, and comment → private
 * reply from the tables: `inbound_events.received_at` (the ingest transaction) to `outbox_actions.finished_at`
 * (the sender's verdict), both on the database's clock.
 *
 *   npx tsx scripts/load.ts                                  # 50 comments/s for 60 s, platform calls take 0 ms
 *   npx tsx scripts/load.ts --advancers 2                    # a second advancer process
 *   npx tsx scripts/load.ts --idle-accounts 25000            # as many accounts whose only work is a timer days away
 *   npx tsx scripts/load.ts --secs 20 --rate 50 --latency-ms 30
 *
 * Uses DATABASE_URL and truncates it, like the demo.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";
import { FakeAdapter } from "../src/adapters/fake.js";
import { sameAdapterForEveryPlatform } from "../src/adapters/types.js";
import { createAutomation } from "../src/api/commands.js";
import { buildServer } from "../src/api/server.js";
import { loadConfig } from "../src/config.js";
import { migrate } from "../src/db/migrate.js";
import { createPool, query, queryOne } from "../src/db/pool.js";
import type { QueueName } from "../src/db/queues.js";
import { createLogger } from "../src/log.js";
import { JOB_BATCHES_AT_ONCE, OUTBOX_BATCHES_AT_ONCE, startWorker } from "../src/worker/worker.js";

const argOf = (name: string, fallback: number): number => {
  const position = process.argv.indexOf(`--${name}`);
  return position === -1 ? fallback : Number(process.argv[position + 1]);
};
const roleArg = process.argv.indexOf("--role");
const role = roleArg === -1 ? "driver" : process.argv[roleArg + 1];
const LOAD_SECS = argOf("secs", 60);
const BUSY_PER_SEC = argOf("rate", 50);
const PLATFORM_LATENCY_MS = argOf("latency-ms", 0);
const PORT = argOf("port", 3999);
const ADVANCERS = argOf("advancers", 1);
const SENDERS = argOf("senders", 1);
const IDLE_ACCOUNTS = argOf("idle-accounts", 0);
const JOB_BATCHES = argOf("job-batches", JOB_BATCHES_AT_ONCE);
const OUTBOX_BATCHES = argOf("outbox-batches", OUTBOX_BATCHES_AT_ONCE);
const BASELINE_COMMENTS = 10;
const QUIET_EVERY_MS = 2_000;
const DRAIN_TIMEOUT_MS = 5 * 60_000;

const config = loadConfig();
const db = createPool(config.databaseUrl);
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// --- the processes of the Procfile, each started as a child of the driver -------------------------------------------
const runProcess = async (start: () => Promise<() => Promise<void>>): Promise<void> => {
  const stop = await start();
  process.on("SIGTERM", () => { void stop().then(() => db.end()).then(() => process.exit(0)); });
};
const workerOf = (queues: readonly QueueName[]) => async () => {
  const adapter = new FakeAdapter();
  adapter.latencyMs = PLATFORM_LATENCY_MS;
  return startWorker({ db, connectionString: config.databaseUrl, adapterLookup: sameAdapterForEveryPlatform(adapter), log: createLogger({ name: role!, level: "error" }), queues, batchesAtOnce: { jobs: JOB_BATCHES, outbox: OUTBOX_BATCHES } });
};

if (role === "web") {
  await runProcess(async () => {
    const app = await buildServer(db);
    await app.listen({ port: PORT, host: "127.0.0.1" });
    return () => app.close();
  });
} else if (role === "advancer") {
  await runProcess(workerOf(["jobs"]));
} else if (role === "sender") {
  await runProcess(workerOf(["outbox:comment_reply", "outbox:dm", "outbox:internal"]));
} else {
  await drive();
}

// --- the driver: seed, start the processes, send the traffic, report ------------------------------------------------
async function drive(): Promise<void> {
  await migrate(db);
  await query(db, `truncate social_accounts, automations, automation_versions, inbound_events, contacts, contact_fields, runs, run_steps, outbox_actions, jobs, account_queues cascade`);
  for (const name of ["quiet", "busy"]) {
    await query(db, `insert into social_accounts (id, client_id, platform, platform_user_id, access_token) values ($1, $2, 'instagram', $3, 'tok')`, [`acct_${name}`, `client_${name}`, `ig_${name}`]);
    await createAutomation(db, {
      client_id: `client_${name}`, social_account_id: `acct_${name}`, name: "pricing funnel",
      definition: {
        trigger: { type: "ig.comment.created", filters: { contains: ["event.text", "pricing"] } },
        steps: [
          { id: "s1", type: "comment.reply", text: "Sent you a DM!" },
          { id: "s2", type: "dm.send", text: "Drop your email and I will send the pricing." },
          { id: "s3", type: "wait.message", extract: { var: "email", pattern: "([\\w.+-]+@[\\w-]+\\.[\\w.]+)" }, timeout_secs: 172800 },
          { id: "s4", type: "dm.send", text: "Pricing for {{ vars.email }}: https://blotato.com/pricing" },
        ],
      },
    });
  }

  // Accounts with a waiting funnel and nothing due: each has a pending timer job two days out, like any open wait.
  await query(
    db,
    `insert into account_queues (queue_key, queue, pending_count, next_due_at, last_served_at)
     select 'acct:idle_' || g, 'jobs', 1, now() + interval '47 hours', now() - interval '1 hour' from generate_series(1, $1::int) g`,
    [IDLE_ACCOUNTS],
  );

  const script = fileURLToPath(import.meta.url);
  const roles = ["web", ...Array<string>(ADVANCERS).fill("advancer"), ...Array<string>(SENDERS).fill("sender")];
  const children: ChildProcess[] = roles.map((childRole) =>
    spawn(process.execPath, [...process.execArgv, script, "--role", childRole, "--latency-ms", String(PLATFORM_LATENCY_MS), "--port", String(PORT), "--job-batches", String(JOB_BATCHES), "--outbox-batches", String(OUTBOX_BATCHES)], { stdio: "inherit" }));
  const eventsUrl = `http://127.0.0.1:${PORT}/events`;
  for (let tries = 0; ; tries++) {
    if (await fetch(`http://127.0.0.1:${PORT}/health`).then((res) => res.ok, () => false)) break;
    if (tries > 100) throw new Error("the web process did not start");
    await sleep(100);
  }
  await sleep(1_000); // the workers' LISTEN connections

  // A database emptied a moment ago plans every query as if its tables were still empty, until autovacuum's next
  // pass (up to a minute): a run then measures sequential scans over tables it is filling. Fresh statistics every
  // few seconds stand in for a database that has been in use.
  const analysing = setInterval(() => { void query(db, "analyze").catch(() => undefined); }, 5_000);

  const ackMs: number[] = [];
  const pending: Promise<void>[] = [];
  let failed = 0;
  const comment = (account: string, id: string): void => {
    const sentAt = performance.now();
    pending.push(
      fetch(eventsUrl, {
        method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ social_account_id: `acct_${account}`, platform: "instagram", kind: "comment.created", occurred_at: new Date().toISOString(), payload: { comment_id: id, text: "pricing?", from_id: `u_${id}`, username: id, media_id: "post_1" } }),
      }).then((res) => { if (res.ok) ackMs.push(performance.now() - sentAt); else failed += 1; }, () => { failed += 1; }),
    );
  };
  /** Comments at fixed times from now, whatever the ack takes: `everyMs` apart for `count` comments. */
  const schedule = async (account: string, prefix: string, count: number, everyMs: number): Promise<void> => {
    const startedAt = performance.now();
    for (let i = 0; i < count; i++) {
      await sleep(Math.max(0, startedAt + i * everyMs - performance.now()));
      comment(account, `${prefix}_${i}`);
    }
  };

  console.log(`baseline: ${BASELINE_COMMENTS} comments on the quiet account, one every ${QUIET_EVERY_MS / 1000} s, nothing else`);
  await schedule("quiet", "base", BASELINE_COMMENTS, QUIET_EVERY_MS);
  await sleep(1_000);
  ackMs.length = 0; // the ack figures are the load phase's

  console.log(`load: ${BUSY_PER_SEC} comments/s on the busy account for ${LOAD_SECS} s; the quiet account keeps its pace`);
  await Promise.all([
    schedule("busy", "busy", BUSY_PER_SEC * LOAD_SECS, 1000 / BUSY_PER_SEC),
    schedule("quiet", "load", Math.floor((LOAD_SECS * 1000) / QUIET_EVERY_MS), QUIET_EVERY_MS),
  ]);
  await Promise.all(pending);

  const drainBy = Date.now() + DRAIN_TIMEOUT_MS;
  let left = { jobs: 0, rows: 0 };
  for (;;) {
    left = {
      jobs: (await queryOne<{ n: number }>(db, `select count(*)::int as n from jobs where run_at <= now()`))!.n,
      rows: (await queryOne<{ n: number }>(db, `select count(*)::int as n from outbox_actions where status in ('queued', 'sending')`))!.n,
    };
    if ((left.jobs === 0 && left.rows === 0) || Date.now() > drainBy) break;
    await sleep(250);
  }
  clearInterval(analysing);
  for (const child of children) child.kill("SIGTERM");

  // --- report ---------------------------------------------------------------------------------------------------
  const percentile = (sorted: number[], p: number): number => sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))] ?? NaN;
  const sortedAck = [...ackMs].sort((a, b) => a - b);
  const privateReplyMs = async (accountId: string, idPrefix: string) => {
    const rows = await query<{ ms: number }>(
      db,
      `select extract(epoch from (o.finished_at - e.received_at)) * 1000 as ms
       from outbox_actions o join runs r on r.id = o.run_id join inbound_events e on e.id = r.trigger_event_id
       where r.social_account_id = $1 and o.action_type = 'dm.private_reply' and o.status = 'done' and starts_with(e.platform_event_id, $2)
       order by ms`,
      [accountId, idPrefix],
    );
    const sorted = rows.map((row) => Number(row.ms));
    return { sent: sorted.length, p50: percentile(sorted, 0.5), p95: percentile(sorted, 0.95), p99: percentile(sorted, 0.99) };
  };
  const line = (label: string, s: { sent: number; p50: number; p95: number; p99: number }) =>
    console.log(`${label.padEnd(34)} ${String(s.sent).padStart(5)} sent   p50 ${s.p50.toFixed(0).padStart(6)} ms   p95 ${s.p95.toFixed(0).padStart(6)} ms   p99 ${s.p99.toFixed(0).padStart(6)} ms`);
  const baseline = await privateReplyMs("acct_quiet", "base_");
  const quietUnderLoad = await privateReplyMs("acct_quiet", "load_");
  const busy = await privateReplyMs("acct_busy", "busy_");

  console.log(`\nplatform call: ${PLATFORM_LATENCY_MS} ms; processes: web, ${ADVANCERS} advancer(s), ${SENDERS} sender(s); idle accounts: ${IDLE_ACCOUNTS}; batches at once: ${JOB_BATCHES} jobs, ${OUTBOX_BATCHES} per outbox queue`);
  console.log(`webhook ack under load: ${sortedAck.length} acked, ${failed} failed, p50 ${percentile(sortedAck, 0.5).toFixed(1)} ms, p99 ${percentile(sortedAck, 0.99).toFixed(1)} ms, ${sortedAck.filter((ms) => ms > 200).length} over 200 ms`);
  console.log("comment → private reply (webhook stored → verdict recorded):");
  line("  quiet account alone", baseline);
  line("  quiet account during the burst", quietUnderLoad);
  line("  busy account", busy);
  console.log(`quiet account p50 under load / alone: ${(quietUnderLoad.p50 / baseline.p50).toFixed(2)}×`);
  if (left.jobs > 0 || left.rows > 0) console.log(`not drained after ${DRAIN_TIMEOUT_MS / 1000} s: ${left.jobs} due jobs, ${left.rows} outbox rows still to send`);
  await db.end();
}
