/**
 * How often does phase A pick an account whose phase B then finds nothing?
 * Runs three real workers (LISTEN/NOTIFY, the real loop) against the pricing
 * funnel under load and counts account turns from the workers' `debug`
 * metric lines: `turn` (phase B leased rows) and `empty_turn` (it found none).
 *
 *   npx tsx scripts/measure-empty-turns.ts spread   # 10 accounts, traffic spread evenly
 *   npx tsx scripts/measure-empty-turns.ts viral    # one account gets 90% of the traffic
 *
 * Uses DATABASE_URL and truncates it, like the demo.
 */
import { FakeAdapter } from "../src/adapters/fake.js";
import { sameAdapterForEveryPlatform } from "../src/adapters/types.js";
import { buildServer } from "../src/api/server.js";
import { loadConfig } from "../src/config.js";
import { createPool, query, queryOne } from "../src/db/pool.js";
import { migrate } from "../src/db/migrate.js";
import type { Logger } from "../src/log.js";
import { startWorker } from "../src/worker/worker.js";

const scenario = process.argv[2] === "viral" ? "viral" : "spread";
const ACCOUNT_COUNT = 10;
const WORKER_COUNT = 3;
const TRAFFIC_MS = 8_000;
const COMMENT_EVERY_MS = 40;
const EMAIL_REPLY_SHARE = 0.6;

// --- counting logger: the workers' debug metric lines are the measurement ---
type Counts = { turns: number; emptyTurns: number };
const turnCountsByQueue = new Map<string, Counts>();
const countingLog = {
  debug: (fields: { metric?: string; queue?: string }) => {
    if (fields.metric !== "turn" && fields.metric !== "empty_turn") return;
    const counts = turnCountsByQueue.get(fields.queue!) ?? { turns: 0, emptyTurns: 0 };
    if (fields.metric === "turn") counts.turns += 1;
    else counts.emptyTurns += 1;
    turnCountsByQueue.set(fields.queue!, counts);
  },
  info: () => undefined,
  warn: () => undefined,
  error: (fields: unknown, message: string) => console.error("worker error:", message, fields),
  child: () => countingLog,
} as unknown as Logger;

// --- setup ---
const config = loadConfig();
const db = createPool(config.databaseUrl);
await migrate(db);
await query(db, `truncate social_accounts, automations, automation_versions, inbound_events, contacts, runs, run_steps, outbox_actions, jobs, account_queues cascade`);
const app = await buildServer(db);
const post = async (url: string, payload: Record<string, unknown>) => {
  const res = await app.inject({ method: "POST", url, payload });
  if (res.statusCode >= 300) throw new Error(`${url}: ${res.statusCode} ${res.body}`);
};

for (let i = 0; i < ACCOUNT_COUNT; i++) {
  await query(db, `insert into social_accounts (id, client_id, platform, platform_user_id, access_token) values ($1, $2, 'instagram', $3, 'tok')`, [`acct_${i}`, `client_${i}`, `ig_owner_${i}`]);
  await post("/automations", {
    client_id: `client_${i}`, social_account_id: `acct_${i}`, name: "pricing funnel",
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

const adapter = new FakeAdapter();
adapter.latencyMs = 30;
const stopWorkers = await Promise.all(
  Array.from({ length: WORKER_COUNT }, (_, i) =>
    startWorker({ db, connectionString: config.databaseUrl, adapterLookup: sameAdapterForEveryPlatform(adapter), log: countingLog, workerId: `w${i}` })),
);

// --- traffic: comments, and an email reply in DM a little later for most comments ---
const pickAccountIndex = () => (scenario === "viral" ? (Math.random() < 0.9 ? 0 : 1 + Math.floor(Math.random() * (ACCOUNT_COUNT - 1))) : Math.floor(Math.random() * ACCOUNT_COUNT));
const pendingReplies: Promise<void>[] = [];
const startedAt = Date.now();
let commentCount = 0;
while (Date.now() - startedAt < TRAFFIC_MS) {
  const accountIndex = pickAccountIndex();
  const user = `u_${commentCount++}`;
  await post("/events", { social_account_id: `acct_${accountIndex}`, platform: "instagram", kind: "comment.created", occurred_at: new Date().toISOString(), payload: { comment_id: `c_${user}`, text: "pricing?", from_id: user, username: user, media_id: "post_1" } });
  if (Math.random() < EMAIL_REPLY_SHARE) {
    pendingReplies.push(new Promise((resolve) => setTimeout(resolve, 1_500)).then(() =>
      post("/events", { social_account_id: `acct_${accountIndex}`, platform: "instagram", kind: "message.received", occurred_at: new Date().toISOString(), payload: { message_id: `m_${user}`, text: `${user}@example.com`, from_id: user } })));
  }
  await new Promise((resolve) => setTimeout(resolve, COMMENT_EVERY_MS));
}
await Promise.all(pendingReplies);

// --- wait until nothing is due, then report ---
const idleBy = Date.now() + 60_000;
for (;;) {
  const dueJobs = (await queryOne<{ n: number }>(db, `select count(*)::int as n from jobs where run_at <= now()`))!.n;
  const liveRows = (await queryOne<{ n: number }>(db, `select count(*)::int as n from outbox_actions where status in ('queued', 'sending')`))!.n;
  if (dueJobs === 0 && liveRows === 0) break;
  if (Date.now() > idleBy) { console.error("did not go idle", { dueJobs, liveRows }); break; }
  await new Promise((resolve) => setTimeout(resolve, 200));
}
const elapsedMs = Date.now() - startedAt;
await new Promise((resolve) => setTimeout(resolve, 1_500)); // let idle polls show up too

const runCountsByStatus = await query<{ status: string; n: number }>(db, `select status, count(*)::int as n from runs group by status order by status`);
console.log(`scenario: ${scenario}, ${ACCOUNT_COUNT} accounts, ${WORKER_COUNT} workers, ${commentCount} comments, idle after ${elapsedMs} ms`);
console.log("runs:", Object.fromEntries(runCountsByStatus.map((r) => [r.status, r.n])), "| platform calls:", adapter.sent.length);
let totalTurns = 0;
let totalEmptyTurns = 0;
for (const [queue, counts] of [...turnCountsByQueue.entries()].sort()) {
  const queueTurns = counts.turns + counts.emptyTurns;
  totalTurns += counts.turns;
  totalEmptyTurns += counts.emptyTurns;
  console.log(`${queue.padEnd(22)} turns with work ${String(counts.turns).padStart(5)}   empty ${String(counts.emptyTurns).padStart(5)}   empty share ${((100 * counts.emptyTurns) / Math.max(queueTurns, 1)).toFixed(1)}%`);
}
console.log(`${"all queues".padEnd(22)} turns with work ${String(totalTurns).padStart(5)}   empty ${String(totalEmptyTurns).padStart(5)}   empty share ${((100 * totalEmptyTurns) / Math.max(totalTurns + totalEmptyTurns, 1)).toFixed(1)}%`);

for (const stop of stopWorkers) await stop();
await app.close();
await db.end();
