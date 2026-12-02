import { buildAdapterLookup } from "../adapters/lookup.js";
import { loadConfig } from "../config.js";
import { createPool } from "../db/pool.js";
import type { QueueName } from "../db/queues.js";
import { startWorker } from "../worker/worker.js";
import { createLogger } from "../log.js";
import { installShutdownHandlers } from "../shutdown.js";

const ALL_QUEUES: readonly QueueName[] = ["jobs", "outbox:comment_reply", "outbox:dm", "outbox:internal"];

/**
 * The queues this process serves, from WORKER_QUEUES (comma-separated; default all). The Procfile runs two pools
 *: `advancer` serves `jobs` (matcher + advancer, and the sweep), `sender` serves the outbox queues, so a
 * slow or throttled platform never holds up matching and planning.
 */
const queuesFromEnv = (): readonly QueueName[] => {
  const listed = (process.env["WORKER_QUEUES"] ?? "").split(",").map((q) => q.trim()).filter(Boolean);
  if (listed.length === 0) return ALL_QUEUES;
  const unknown = listed.filter((q) => !ALL_QUEUES.includes(q as QueueName));
  if (unknown.length > 0) throw new Error(`WORKER_QUEUES: unknown queue(s) ${unknown.join(", ")}; known: ${ALL_QUEUES.join(", ")}`);
  return listed as QueueName[];
};

/** A worker process: one loop serving its queues; scales by process count, the queues keep them fair. */
const main = async (): Promise<void> => {
  const config = loadConfig();
  const queues = queuesFromEnv();
  const log = createLogger({ name: "worker" });
  const db = createPool(config.databaseUrl, log);
  const stopWorker = await startWorker({ db, connectionString: config.databaseUrl, adapterLookup: buildAdapterLookup(), log, queues });
  log.info({ queues }, "worker started");
  installShutdownHandlers(log, async () => {
    await stopWorker(); // stops claiming, finishes in-flight batches
    await db.end();
  });
};

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
