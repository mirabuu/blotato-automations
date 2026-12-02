import { buildAdapterLookup } from "../adapters/lookup.js";
import { buildServer } from "../api/server.js";
import { loadConfig } from "../config.js";
import { migrate } from "../db/migrate.js";
import { createPool } from "../db/pool.js";
import { startWorker } from "../worker/worker.js";
import { createLogger } from "../log.js";
import { installShutdownHandlers } from "../shutdown.js";

/**
 * Dev entry (`npm run dev`): migrate, then ingress + API and a worker serving
 * every queue in one process. Production runs web.ts and worker.ts as two
 * Heroku process types on the same image (Procfile).
 */
const main = async (): Promise<void> => {
  const config = loadConfig();
  const log = createLogger({ name: "dev" });
  const db = createPool(config.databaseUrl, log);
  await migrate(db);
  const stopWorker = await startWorker({ db, connectionString: config.databaseUrl, adapterLookup: buildAdapterLookup(), log: log.child({ proc: "worker" }) });
  const app = await buildServer(db, log.child({ proc: "web" }));
  await app.listen({ port: config.port, host: "0.0.0.0" });
  log.info({ port: config.port }, "listening");
  installShutdownHandlers(log, async () => {
    await app.close();
    await stopWorker(); // stops claiming, finishes in-flight batches
    await db.end();
  });
};

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
