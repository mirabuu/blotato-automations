// The LISTEN connection survives being dropped (a failover, a restart): it comes back, listens again and says so.
import net from "node:net";
import { describe, expect, it } from "vitest";
import { listen, notify } from "../../src/db/notify.js";
import { query, withTx } from "../../src/db/pool.js";
import { TEST_DATABASE_URL, testDb } from "../support/db.js";

const db = testDb();

describe("listen", () => {
  it("reconnects after its connection is killed, and notifications arrive again", async () => {
    const received: string[] = [];
    let arrived: (() => void) | undefined;
    let reconnected!: () => void;
    const back = new Promise<void>((resolve) => { reconnected = resolve; });
    const stop = await listen(TEST_DATABASE_URL, ["reconnect_probe"], (name) => { received.push(name); arrived?.(); }, { onReconnect: () => reconnected() });
    try {
      const signalled = () => new Promise<void>((resolve) => { arrived = resolve; });
      let next = signalled();
      await withTx(db, (tx) => notify(tx, "reconnect_probe"));
      await next;

      // Postgres drops the LISTEN connection.
      await query(db, `select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database() and query ilike 'listen q_reconnect_probe%'`);
      await back;

      next = signalled();
      await withTx(db, (tx) => notify(tx, "reconnect_probe"));
      await next;
      expect(received).toEqual(["reconnect_probe", "reconnect_probe"]);
    } finally {
      await stop();
    }
  });

  it("stops cleanly while it is waiting to reconnect, and never calls back", async () => {
    let reconnects = 0;
    const stop = await listen(TEST_DATABASE_URL, ["stop_probe"], () => undefined, { onReconnect: () => { reconnects += 1; } });
    await query(db, `select pg_terminate_backend(pid) from pg_stat_activity where datname = current_database() and query ilike 'listen q_stop_probe%'`);
    await stop(); // during the first backoff
    expect(reconnects).toBe(0);
  });

  it("fails to start when the database cannot be reached", async () => {
    await expect(listen(TEST_DATABASE_URL.replace(/\/[^/]*$/, "/no_such_database"), ["x"], () => undefined)).rejects.toThrow(/does not exist/);
  });

  it("leaves no connection and calls no onReconnect when stopped while a reconnect is being made", async () => {
    // A TCP proxy in front of Postgres: once `hold` is set, a new connection is accepted but not answered, so the
    // reconnect's connect() hangs until the test releases it.
    const target = new URL(TEST_DATABASE_URL);
    const sockets: net.Socket[] = [];
    let hold = false;
    let releaseHeld!: () => void;
    let heldEntered!: () => void;
    const held = new Promise<void>((resolve) => { heldEntered = resolve; });
    const pipe = (client: net.Socket, buffered: Buffer[]) => {
      const upstream = net.connect(Number(target.port || 5432), target.hostname);
      for (const chunk of buffered) upstream.write(chunk);
      client.pipe(upstream);
      upstream.pipe(client);
      upstream.on("error", () => client.destroy());
      client.on("error", () => upstream.destroy());
      upstream.on("close", () => client.destroy());
      client.on("close", () => upstream.destroy());
    };
    const proxy = net.createServer((client) => {
      sockets.push(client);
      if (!hold) return pipe(client, []);
      const buffered: Buffer[] = [];
      const onData = (chunk: Buffer) => buffered.push(chunk);
      client.on("data", onData);
      releaseHeld = () => { client.off("data", onData); pipe(client, buffered); };
      heldEntered();
    });
    await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
    const viaProxy = new URL(TEST_DATABASE_URL);
    viaProxy.hostname = "127.0.0.1";
    viaProxy.port = String((proxy.address() as net.AddressInfo).port);

    let reconnects = 0;
    const stop = await listen(viaProxy.toString(), ["stop_reconnect"], () => undefined, { onReconnect: () => { reconnects += 1; } });
    try {
      hold = true;
      sockets[0]!.destroy(); // the LISTEN connection drops
      await held; // the reconnect is inside connect(), waiting for Postgres
      await stop(); // shutdown now
      const reconnectClosed = new Promise<void>((resolve) => sockets[1]!.once("close", () => resolve()));
      releaseHeld(); // Postgres answers: the late connection must be closed, not kept
      await reconnectClosed;
      const listening = await query(db, `select 1 from pg_stat_activity where datname = current_database() and query ilike 'listen q_stop_reconnect%'`);
      expect({ reconnects, listening: listening.length }).toEqual({ reconnects: 0, listening: 0 });
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => proxy.close(() => resolve()));
    }
  });
});
