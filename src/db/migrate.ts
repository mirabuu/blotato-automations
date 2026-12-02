import { readFile, readdir } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { loadConfig } from "../config.js";
import { createPool, withTx, query, queryOne, type Db } from "./pool.js";

const migrationsDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../../migrations");

/**
 * Apply every migrations/*.sql in name order, each once: `schema_migrations`
 * records the files applied, under an advisory lock so two release dynos
 * cannot race. A file runs inside one transaction with its record.
 */
export const migrate = async (db: Db): Promise<void> => {
  await query(db, `create table if not exists schema_migrations (name text primary key, applied_at timestamptz not null default now())`);
  const files = (await readdir(migrationsDir)).filter((fileName) => fileName.endsWith(".sql")).sort();
  for (const fileName of files) {
    await withTx(db, async (tx) => {
      await query(tx, `select pg_advisory_xact_lock(hashtextextended('schema_migrations', 0))`);
      if (await queryOne(tx, `select 1 from schema_migrations where name = $1`, [fileName])) return;
      await tx.query(await readFile(path.join(migrationsDir, fileName), "utf8"));
      await query(tx, `insert into schema_migrations (name) values ($1)`, [fileName]);
    });
  }
};

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  const db = createPool(loadConfig().databaseUrl);
  migrate(db)
    .then(() => {
      console.log("migrated");
      return db.end();
    })
    .catch((e) => {
      console.error(e);
      process.exit(1);
    });
}
