// The test database: one pool per test file, the schema migrated once, every table emptied between tests.
import { createPool, query, type Db } from "../../src/db/pool.js";
import { migrate } from "../../src/db/migrate.js";
import { loadDotEnv } from "../../src/config.js";

loadDotEnv();
export const TEST_DATABASE_URL = process.env["TEST_DATABASE_URL"] ?? "postgres://localhost:5432/blotato_automations_test";

/** The two connected Instagram accounts every test starts with (Blotato's `social_accounts`, seeded). */
export const ACCOUNT = { id: "acct_1", clientId: "client_1", platformUserId: "ig_owner_1" };
export const ACCOUNT_B = { id: "acct_2", clientId: "client_2", platformUserId: "ig_owner_2" };
export type TestAccount = typeof ACCOUNT;

let pool: Db | undefined;
let migrated: Promise<void> | undefined;

export const testDb = (): Db => (pool ??= createPool(TEST_DATABASE_URL));
export const migrateOnce = (): Promise<void> => (migrated ??= migrate(testDb()));
export const closeTestDb = async (): Promise<void> => {
  if (pool) await pool.end();
  pool = undefined;
  migrated = undefined;
};

/** Every table of the schema, read from the catalogue so a new table cannot be forgotten. */
export const truncateAll = async (db: Db): Promise<void> => {
  const tables = await query<{ tablename: string }>(
    db,
    `select c.relname as tablename from pg_class c join pg_namespace n on n.oid = c.relnamespace
     where n.nspname = 'public' and c.relkind = 'r' and c.relname <> 'schema_migrations'`,
  );
  await query(db, `truncate ${tables.map((t) => `"${t.tablename}"`).join(", ")} cascade`);
};

export const seedAccounts = async (db: Db): Promise<void> => {
  for (const account of [ACCOUNT, ACCOUNT_B]) {
    await query(db, `insert into social_accounts (id, client_id, platform, platform_user_id, access_token) values ($1, $2, 'instagram', $3, 'tok')`, [account.id, account.clientId, account.platformUserId]);
  }
};

export const queueKeyOf = (account: TestAccount = ACCOUNT): string => `acct:${account.id}`;

/**
 * Wait until `n` sessions of the test database are blocked on a lock: the one thing a test of a lock-order race
 * cannot learn from a latch, since the blocked code is inside Postgres. Polls the catalogue; bounded.
 */
export const untilSessionsWaitOnLocks = async (db: Db, n: number): Promise<void> => {
  for (let i = 0; i < 400; i++) {
    const [row] = await query<{ n: number }>(db, `select count(*)::int as n from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`);
    if (row!.n >= n) return;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`fewer than ${n} sessions waiting on a lock`);
};
