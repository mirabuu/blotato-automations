/**
 * Live demo of the pricing funnel against a real worker with LISTEN/NOTIFY:
 * seeds an account and the automation, posts the events through the
 * HTTP ingress (`POST /events`), and prints what the fake platform received. It empties the database in DATABASE_URL first.
 *
 *   npm run migrate && npm run demo
 */
import { FakeAdapter } from "../src/adapters/fake.js";
import { sameAdapterForEveryPlatform } from "../src/adapters/types.js";
import { buildServer } from "../src/api/server.js";
import { loadConfig } from "../src/config.js";
import { createPool, query } from "../src/db/pool.js";
import { migrate } from "../src/db/migrate.js";
import { startWorker } from "../src/worker/worker.js";
import { createLogger } from "../src/log.js";

const config = loadConfig();
const db = createPool(config.databaseUrl);
await migrate(db);
await query(db, `truncate social_accounts, automations, automation_versions, inbound_events, contacts, contact_fields, runs, run_steps, outbox_actions, jobs, account_queues cascade`);
await query(db, `insert into social_accounts (id, client_id, platform, platform_user_id, access_token) values ('acct_demo', 'client_demo', 'instagram', 'ig_owner', 'tok')`);

const adapter = new FakeAdapter();
adapter.latencyMs = 50;
const log = createLogger({ name: "demo-worker", level: process.env["LOG_LEVEL"] ?? "warn" }); // the narrative below is the demo's output; LOG_LEVEL=info shows the worker's lines
const stopWorker = await startWorker({ db, connectionString: config.databaseUrl, adapterLookup: sameAdapterForEveryPlatform(adapter), log, pollMs: 1000 });
const app = await buildServer(db);

const post = async (url: string, payload: Record<string, unknown>) => {
  const res = await app.inject({ method: "POST", url, payload });
  if (res.statusCode >= 300) throw new Error(`${url}: ${res.statusCode} ${res.body}`);
  return res.json();
};
const until = async (isDone: () => Promise<boolean>, timeoutMs = 5000) => {
  const startedAt = Date.now();
  while (!(await isDone())) {
    if (Date.now() - startedAt > timeoutMs) throw new Error("timed out");
    await new Promise((r) => setTimeout(r, 50));
  }
};
const runStatus = async () => (await query<{ status: string }>(db, `select status from runs`))[0]?.status;

console.log("1. publish the automation");
const { id: automationId } = (await post("/automations", {
  client_id: "client_demo", social_account_id: "acct_demo", name: "pricing funnel",
  definition: {
    trigger: { type: "ig.comment.created", filters: { contains: ["event.text", "pricing"] } },
    steps: [
      { id: "s1", type: "comment.reply", text: "Sent you a DM, {{ user.username }}!" },
      { id: "s2", type: "dm.send", text: "Hi! Drop your email and I will send the pricing." },
      { id: "s3", type: "wait.message", extract: { var: "email", pattern: "([\\w.+-]+@[\\w-]+\\.[\\w.]+)" }, timeout_secs: 172800,
        on_no_match: { reprompt: "Could you send just your email?", max: 2, after_max: "end" } },
      { id: "s4", type: "dm.send", text: "Thanks! Pricing for {{ vars.email }}: https://blotato.com/pricing" },
    ],
  },
})) as { id: string };
console.log("   automation", automationId);

console.log("2. event: alice comments 'what is the pricing?'");
const commentPostedAt = Date.now();
const commentAt = new Date(commentPostedAt).toISOString();
await post("/events", { social_account_id: "acct_demo", platform: "instagram", kind: "comment.created", occurred_at: commentAt, payload: { comment_id: "c_1", text: "what is the pricing?", from_id: "u_alice", username: "alice", media_id: "post_1" } });
await until(async () => (await runStatus()) === "waiting");
console.log(`   run is waiting after ${Date.now() - commentPostedAt} ms; platform received:`, JSON.stringify(adapter.sent.map((s) => `${s.request.type}: "${"text" in s.request ? s.request.text : ""}"`)));

console.log("3. redelivery of the same event (dedup)");
console.log("   ingress answered", JSON.stringify(await post("/events", { social_account_id: "acct_demo", platform: "instagram", kind: "comment.created", occurred_at: commentAt, payload: { comment_id: "c_1", text: "what is the pricing?", from_id: "u_alice", username: "alice", media_id: "post_1" } })));

console.log("4. event: alice replies with something else");
await post("/events", { social_account_id: "acct_demo", platform: "instagram", kind: "message.received", occurred_at: new Date().toISOString(), payload: { message_id: "m_1", text: "what do you mean?", from_id: "u_alice" } });
await until(async () => adapter.sent.length === 3);
console.log("   reprompt sent:", JSON.stringify(adapter.sent.at(-1)!.request));

console.log("5. event: alice sends her email");
const emailPostedAt = Date.now();
await post("/events", { social_account_id: "acct_demo", platform: "instagram", kind: "message.received", occurred_at: new Date().toISOString(), payload: { message_id: "m_2", text: "sure: alice@example.com", from_id: "u_alice" } });
await until(async () => (await runStatus()) === "completed");
console.log(`   run completed after ${Date.now() - emailPostedAt} ms; last DM:`, JSON.stringify(adapter.sent.at(-1)!.request));

const [run] = await query<{ id: string }>(db, `select id from runs`);
const timeline = (await app.inject({ method: "GET", url: `/runs/${run!.id}` })).json() as { run_steps: Array<{ step_id: string; status: string }>; actions: Array<{ action_type: string; status: string }>; jobs: unknown[] };
console.log("6. timeline:", timeline.run_steps.map((s) => `${s.step_id}=${s.status}`).join(" "), "| actions:", timeline.actions.map((a) => `${a.action_type}=${a.status}`).join(" "), "| pending jobs:", timeline.jobs.length);

const { leads } = (await app.inject({ method: "GET", url: "/accounts/acct_demo/leads" })).json() as { leads: Array<{ username: string | null; key: string; value: string }> };
console.log("7. lead stored on the contact:", JSON.stringify(leads.map((lead) => ({ user: lead.username, [lead.key]: lead.value }))));

await app.close();
await stopWorker();
await db.end();
