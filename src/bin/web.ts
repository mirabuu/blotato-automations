import { buildServer } from "../api/server.js";
import { loadConfig } from "../config.js";
import { createPool } from "../db/pool.js";
import { createLogger } from "../log.js";
import { installShutdownHandlers } from "../shutdown.js";

/** The `web` process: ingress + API. Migrations run in the release phase (Procfile), not here. */
const main = async (): Promise<void> => {
  const config = loadConfig();
  const log = createLogger({ name: "web" });
  const db = createPool(config.databaseUrl, log);
  const app = await buildServer(db, log.child({ proc: "web" }));
  await app.listen({ port: config.port, host: "0.0.0.0" });
  log.info({ port: config.port }, "listening");
  installShutdownHandlers(log, async () => {
    await app.close();
    await db.end();
  });
};

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
