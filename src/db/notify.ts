import pg from "pg";
import type { Logger } from "../log.js";
import type { Tx } from "./pool.js";

/**
 * The Postgres channel (the string LISTEN/NOTIFY actually use) for a LISTEN name: a queue name, or the bare
 * signal `automations`. Nothing outside this file sees Postgres channels. NOTIFY only accelerates; the tables are the truth.
 */
const pgChannelFor = (name: string): string => `q_${name.replace(/[^a-z_]/g, "_")}`;

export const notify = async (tx: Tx, name: string, payload = ""): Promise<void> => {
  await tx.query("select pg_notify($1, $2)", [pgChannelFor(name), payload]);
};

type ListenOptions = {
  /** Called after a lost connection is back and listening again: notifications sent meanwhile were missed. */
  onReconnect?: () => void;
  log?: Pick<Logger, "warn" | "info">;
};

/**
 * A dedicated LISTEN connection. Calls `onNotification` for each notification; the caller still polls on an
 * interval, so a missed NOTIFY costs a poll, not a hang. A dropped connection (a failover, a restart) is
 * re-established with backoff and LISTENs again; `onReconnect` then tells the caller to look everywhere once.
 */
export const listen = async (
  connectionString: string,
  names: readonly string[],
  onNotification: (name: string) => void,
  options: ListenOptions = {},
): Promise<() => Promise<void>> => {
  const nameByPgChannel = new Map(names.map((name) => [pgChannelFor(name), name] as const));
  let current: pg.Client | undefined;
  let stopped = false;
  let reconnecting = false;
  let wakeRetry: (() => void) | undefined;

  const connect = async (): Promise<void> => {
    const client = new pg.Client({ connectionString });
    client.on("notification", (notification) => {
      const name = nameByPgChannel.get(notification.channel);
      if (name) onNotification(name);
    });
    client.on("error", (error) => connectionLost(client, error));
    client.on("end", () => connectionLost(client));
    try {
      await client.connect();
      for (const name of names) await client.query(`listen ${pgChannelFor(name)}`);
    } catch (error) {
      await client.end().catch(() => undefined);
      throw error;
    }
    if (stopped) {
      await client.end().catch(() => undefined); // stopped while this connection was being made
      return;
    }
    current = client;
  };

  const connectionLost = (client: pg.Client, error?: unknown): void => {
    if (stopped || client !== current || reconnecting) return;
    current = undefined;
    reconnecting = true;
    options.log?.warn({ err: String(error ?? "connection ended") }, "LISTEN connection lost; polling until it is back");
    void reconnect();
  };

  const reconnect = async (): Promise<void> => {
    for (let delayMs = 250; !stopped; delayMs = Math.min(delayMs * 2, 30_000)) {
      await new Promise<void>((resolve) => { const timer = setTimeout(resolve, delayMs); wakeRetry = () => { clearTimeout(timer); resolve(); }; });
      if (stopped) return;
      try {
        await connect();
        if (stopped) return;
        reconnecting = false;
        options.log?.info({}, "LISTEN connection back");
        options.onReconnect?.();
        return;
      } catch { /* still down: try again later */ }
    }
  };

  await connect();
  return async () => {
    stopped = true;
    wakeRetry?.();
    await current?.end().catch(() => undefined);
  };
};
