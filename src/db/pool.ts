import pg from "pg";
import { createLogger, type Logger } from "../log.js";

export type Db = pg.Pool;
/** A connection inside `withTx`: every statement on it is part of that transaction. */
export type Tx = pg.PoolClient;

// timestamptz → Date is the default; make sure int8 counts come back as numbers.
pg.types.setTypeParser(20, (v) => Number(v));

/**
 * The connection pool. Postgres can drop any connection (a failover, a restart, a proxy recycling it), and pg
 * reports that as an `error` event on the client, which crashes the process if nobody listens. The pool listens
 * only while a client is idle (and re-emits on itself), so every client gets a listener of its own for its whole
 * life: a connection lost mid-transaction then fails that transaction's query, `withTx` rolls back and throws, and
 * the pool discards the client when it is released. Either way the next query opens a fresh connection.
 */
export const createPool = (connectionString: string, log: Pick<Logger, "warn"> = createLogger({ name: "db" })): Db => {
  const pool = new pg.Pool({ connectionString, max: 10 });
  pool.on("connect", (client) => {
    client.on("error", (error) => log.warn({ err: String(error) }, "a Postgres connection was lost; the pool opens a new one"));
  });
  pool.on("error", () => undefined); // the idle case, already logged by the client's own listener above
  return pool;
};

/**
 * Run `fn` inside a transaction. Commits on success, rolls back on throw.
 * Everything that touches more than one table in this engine goes through here.
 */
export const withTx = async <T>(db: Db, fn: (tx: Tx) => Promise<T>): Promise<T> => {
  const client = await db.connect();
  try {
    await client.query("begin");
    const out = await fn(client);
    await client.query("commit");
    return out;
  } catch (e) {
    await client.query("rollback").catch(() => undefined);
    throw e;
  } finally {
    client.release();
  }
};

/** Minimal typed query helper so call sites stay readable. */
export const query = async <R extends pg.QueryResultRow = pg.QueryResultRow>(
  dbOrTx: Db | Tx,
  sql: string,
  values: readonly unknown[] = [],
): Promise<R[]> => (await dbOrTx.query<R>(sql, values as unknown[])).rows;

export const queryOne = async <R extends pg.QueryResultRow = pg.QueryResultRow>(
  dbOrTx: Db | Tx,
  sql: string,
  values: readonly unknown[] = [],
): Promise<R | undefined> => (await query<R>(dbOrTx, sql, values))[0];
