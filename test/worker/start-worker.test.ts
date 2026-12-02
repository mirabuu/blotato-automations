// A real worker: real LISTEN/NOTIFY, the poll set to an hour so only signals can move it. The test waits on what
// the worker does (a platform call, a log line), never on time.
import { afterEach, describe, expect, it } from "vitest";
import type { PlatformAdapter, SendRequest } from "../../src/adapters/types.js";
import { sameAdapterForEveryPlatform } from "../../src/adapters/types.js";
import { queueKeyForAccount } from "../../src/automation/ids.js";
import { query, withTx } from "../../src/db/pool.js";
import { registerWork, type QueueName } from "../../src/db/queues.js";
import { startWorker } from "../../src/worker/worker.js";
import { BLOCKING_REPLY_PRICING } from "../support/builders.js";
import { backdate } from "../support/clock.js";
import { TEST_DATABASE_URL } from "../support/db.js";
import { createEngine } from "../support/engine.js";
import { platform, recordingLog } from "../support/fake-platform.js";
import { insertOutboxRow, insertRun } from "../support/rows.js";

const h = await createEngine();
const HOUR = 3600_000;

/** The fake platform, plus `sent(predicate)`: resolves once a matching request has gone out. */
const watchedPlatform = () => {
  const waiters: Array<{ predicate: (r: SendRequest) => boolean; resolve: () => void }> = [];
  const adapter: PlatformAdapter = {
    send: async (account, request) => {
      const result = await platform.send(account, request);
      for (const w of waiters.filter((w) => w.predicate(request))) { waiters.splice(waiters.indexOf(w), 1); w.resolve(); }
      return result;
    },
    reconcile: (account, request) => platform.reconcile(account, request),
  };
  const sent = (predicate: (r: SendRequest) => boolean) => new Promise<void>((resolve) => waiters.push({ predicate, resolve }));
  return { adapter, sent };
};

let stopWorker: (() => Promise<void>) | undefined;
afterEach(async () => {
  await stopWorker?.();
  stopWorker = undefined;
});

const start = async (opts: { queues?: readonly QueueName[]; adapter?: PlatformAdapter; batchesAtOnce?: { jobs?: number; outbox?: number } } = {}) => {
  const recorded = recordingLog();
  stopWorker = await startWorker({
    db: h.db, connectionString: TEST_DATABASE_URL, adapterLookup: sameAdapterForEveryPlatform(opts.adapter ?? platform),
    pollMs: HOUR, sweepMs: HOUR, workerId: "w-test", log: recorded.log, ...(opts.queues ? { queues: opts.queues } : {}),
    ...(opts.batchesAtOnce ? { batchesAtOnce: opts.batchesAtOnce } : {}),
  });
  return recorded;
};
const privateReplyTo = (recipientId: string) => (r: SendRequest) => r.type === "dm.private_reply" && r.recipientId === recipientId;

describe("a running worker", () => {
  it("serves the funnel with one batch at a time when told so, and with its defaults for several users at once", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    const watched = watchedPlatform();
    await start({ adapter: watched.adapter, batchesAtOnce: { jobs: 1, outbox: 1 } });
    const first = watched.sent(privateReplyTo("u1"));
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await first;
    await stopWorker!();

    await start({ adapter: watched.adapter }); // the defaults: several batches in flight
    const others = ["u2", "u3", "u4"].map((user) => watched.sent(privateReplyTo(user)));
    for (const user of ["u2", "u3", "u4"]) await h.receiveComment({ id: `c_${user}`, text: "pricing", from: user });
    await Promise.all(others);
    await stopWorker!();
    stopWorker = undefined;
    expect(platform.sentTexts("dm.private_reply")).toHaveLength(4);
  });

  it("takes a comment to the platform on signals alone: match, advance, public reply, private reply", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    const watched = watchedPlatform();
    await start({ adapter: watched.adapter });
    const delivered = watched.sent(privateReplyTo("u1"));
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await delivered;
    await stopWorker!();
    stopWorker = undefined;
    expect(platform.sent.map((s) => s.request.type)).toEqual(["comment.reply", "dm.private_reply"]);
  });

  it("drops the matcher's cache on the `automations` signal, so a new automation applies to the next comment", async () => {
    const watched = watchedPlatform();
    const recorded = await start({ adapter: watched.adapter });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    await recorded.when((r) => r.message === "match"); // looked up: no automation yet, and that answer is cached
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    const delivered = watched.sent(privateReplyTo("u2"));
    await h.receiveComment({ id: "c2", text: "pricing", from: "u2" });
    await delivered;
    await stopWorker!();
    stopWorker = undefined;
    expect((await h.runs())).toHaveLength(1);
  });

  it("serves only its queues: a jobs-only worker plans the reply and leaves it queued", async () => {
    await h.createAutomation(BLOCKING_REPLY_PRICING);
    const recorded = await start({ queues: ["jobs"] });
    await h.receiveComment({ id: "c1", text: "pricing", from: "u1" });
    const first = await recorded.when((r) => r.message === "advance"); // the reply is planned and its queue signalled
    // A second funnel's advance comes at least one full round later: a worker that served the outbox would have done so by then.
    await h.receiveComment({ id: "c2", text: "pricing", from: "u2" });
    await recorded.when((r) => r.message === "advance" && r.fields["run"] !== first.fields["run"]);
    await stopWorker!();
    stopWorker = undefined;
    expect(platform.sent).toHaveLength(0);
    expect((await h.outbox()).map((o) => [o.action_type, o.status])).toEqual([["comment.reply", "queued"], ["comment.reply", "queued"]]);
  });

  it("runs no sweep where the advancer does not run: a sender-only worker leaves a stuck run alone", async () => {
    const run = await h.startFunnel();
    await query(h.db, `delete from jobs`);
    await query(h.db, `update account_queues set pending_count = 0 where queue = 'jobs'`);
    await backdate(h.db, "runs", run.id, "started_at", 3 * 60); // a sweep would reschedule it
    const other = await insertRun(h.db, { status: "awaiting_action", stepId: "s1" }); // the replies' run: its advance is the sender's
    const watched = watchedPlatform();
    await start({ queues: ["outbox:comment_reply"], adapter: watched.adapter });
    // Two replies, one after the other: the second goes out at least one round after the first, so a periodic
    // task due on the first round (as the sweep is on a jobs worker) would have run by then.
    for (const text of ["one", "two"]) {
      const sent = watched.sent((r) => r.type === "comment.reply" && r.text === text);
      await insertOutboxRow(h.db, other, { payload: { comment_id: "c1", text } });
      await withTx(h.db, (tx) => registerWork(tx, queueKeyForAccount(other.social_account_id), "outbox:comment_reply", new Date()));
      await sent;
    }
    await stopWorker!();
    stopWorker = undefined;
    expect((await h.jobs()).map((j) => j.run_id)).toEqual([other.id]); // the sender's advance only: the stuck run was not rescheduled
  });

  it("runs the stuck-run sweep on its first round", async () => {
    const run = await h.startFunnel();
    await query(h.db, `delete from jobs`);
    await query(h.db, `update account_queues set pending_count = 0 where queue = 'jobs'`);
    await backdate(h.db, "runs", run.id, "started_at", 3 * 60);
    const recorded = await start();
    await recorded.when((r) => r.message.startsWith("stuck-run sweep rescheduled runs"));
    await recorded.when((r) => r.message === "advance" && r.fields["run"] === run.id); // the advance re-arms the wait's timer
    await stopWorker!();
    stopWorker = undefined;
    expect((await h.jobs()).map((j) => [j.kind, j.run_id])).toEqual([["advance", run.id]]);
  });
});
