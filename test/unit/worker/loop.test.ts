// The scheduling loop without a database: LISTEN is a stand-in the test signals by hand, and each queue's serve
// function records the call and answers how much work it found. No test waits on the clock except the poll test,
// which uses fake timers.
import { afterEach, describe, expect, it, vi } from "vitest";
import { startLoop, type ServeOneBatch } from "../../../src/worker/loop.js";
import { latch, recordingLog, silentLog } from "../../support/fake-platform.js";

const HOUR = 3600_000;

/** A LISTEN stand-in: `signal(name)` is a NOTIFY arriving on `name`. */
const fakeListen = () => {
  let onNotify: ((name: string) => void) | undefined;
  let onReconnect: (() => void) | undefined;
  const listened: string[] = [];
  let closed = false;
  const listen = async (_connectionString: string, names: readonly string[], handler: (name: string) => void, options: { onReconnect?: () => void } = {}) => {
    listened.push(...names);
    onNotify = handler;
    onReconnect = options.onReconnect;
    return async () => { closed = true; };
  };
  return { listen, listened, signal: (name: string) => onNotify!(name), reconnect: () => onReconnect!(), isClosed: () => closed };
};

/**
 * Serve functions that log each call into one ordered list. `answers[queue]` says what each call finds (the last
 * answer repeats). Every call yields a macrotask, so a busy loop leaves room for the test and for timers.
 * `untilCalls(n)` resolves once n calls have been made.
 */
const recordedQueues = (answers: Record<string, number[] | (() => Promise<number>)>) => {
  const calls: string[] = [];
  const waiters: Array<{ n: number; resolve: () => void }> = [];
  const serveByQueue: Record<string, ServeOneBatch> = {};
  for (const [queue, answer] of Object.entries(answers)) {
    let i = 0;
    serveByQueue[queue] = async () => {
      calls.push(queue);
      for (const w of waiters.filter((w) => calls.length >= w.n)) { waiters.splice(waiters.indexOf(w), 1); w.resolve(); }
      await new Promise((resolve) => setImmediate(resolve));
      if (typeof answer === "function") return answer();
      return answer[Math.min(i++, answer.length - 1)]!;
    };
  }
  const untilCalls = (n: number) => (calls.length >= n ? Promise.resolve() : new Promise<void>((resolve) => waiters.push({ n, resolve })));
  return { serveByQueue, calls, untilCalls };
};

/**
 * Wait until the loop is asleep: under fake timers its sleep is the only timer, so a timer appearing is the proof.
 * The test must have called `vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })` before starting the loop.
 */
const untilAsleep = async () => { while (vi.getTimerCount() === 0) await new Promise((resolve) => setImmediate(resolve)); };

let stopLoop: (() => Promise<void>) | undefined;
afterEach(async () => {
  await stopLoop?.();
  stopLoop = undefined;
  vi.useRealTimers();
});

const start = async (options: Partial<Parameters<typeof startLoop>[0]> & { serveByQueue: Record<string, ServeOneBatch> }) => {
  const listen = fakeListen();
  stopLoop = await startLoop({ connectionString: "unused", pollMs: HOUR, log: silentLog, listen: listen.listen, ...options });
  return listen;
};

describe("rounds", () => {
  it("looks at every queue once at startup, then keeps serving only the queues that found work", async () => {
    const q = recordedQueues({ busy: [1], empty: [0] });
    await start({ serveByQueue: q.serveByQueue });
    await q.untilCalls(5);
    expect(q.calls.slice(0, 5)).toEqual(["busy", "empty", "busy", "busy", "busy"]);
  });

  it("serves a signalled queue on the next round, however busy another queue is", async () => {
    const q = recordedQueues({ busy: [1], quiet: [0] });
    const listen = await start({ serveByQueue: q.serveByQueue });
    await q.untilCalls(4);
    listen.signal("quiet");
    const signalledAt = q.calls.length;
    await q.untilCalls(signalledAt + 3);
    expect(q.calls.slice(signalledAt, signalledAt + 3)).toContain("quiet");
  });

  it("gives a queue that never empties one batch per round, not the whole loop", async () => {
    const q = recordedQueues({ viral: [1], other: [1, 1, 1, 0] });
    await start({ serveByQueue: q.serveByQueue });
    await q.untilCalls(8);
    expect(q.calls.slice(0, 8)).toEqual(["viral", "other", "viral", "other", "viral", "other", "viral", "other"]);
  });

  it("looks at every queue every `fullCheckEveryRounds` rounds while busy, for work that came due without a signal", async () => {
    const q = recordedQueues({ busy: [1], timers: [0] });
    await start({ serveByQueue: q.serveByQueue, fullCheckEveryRounds: 3 });
    await q.untilCalls(11);
    // Round 1 (startup): both. Rounds 2–3: busy. Round 4: the full check. And so on.
    expect(q.calls.slice(0, 11)).toEqual(["busy", "timers", "busy", "busy", "busy", "timers", "busy", "busy", "busy", "timers", "busy"]);
  });

  it("counts a batch that throws as nothing found, logs it, and carries on", async () => {
    const recorded = recordingLog();
    let thrown = false;
    const q = recordedQueues({ broken: async () => { if (!thrown) { thrown = true; throw new Error("db down"); } return 0; }, busy: [1] });
    await start({ serveByQueue: q.serveByQueue, log: recorded.log });
    await q.untilCalls(4);
    expect(q.calls.slice(0, 4)).toEqual(["broken", "busy", "busy", "busy"]);
    expect(recorded.records.filter((r) => r.level === "error")).toEqual([{ level: "error", fields: { queue: "broken", err: "Error: db down" }, message: "serving the queue failed" }]);
  });
});

describe("signals", () => {
  it("LISTENs to every queue and every bare signal", async () => {
    const q = recordedQueues({ a: [0], b: [0] });
    const listen = await start({ serveByQueue: q.serveByQueue, onSignal: { automations: () => undefined } });
    expect(listen.listened).toEqual(["a", "b", "automations"]);
  });

  it("runs a bare signal's handler once per NOTIFY and never serves it; an unknown name does nothing", async () => {
    const q = recordedQueues({ a: [0] });
    const handled: string[] = [];
    const listen = await start({ serveByQueue: q.serveByQueue, onSignal: { automations: () => handled.push("automations") } });
    await q.untilCalls(1);
    listen.signal("automations");
    listen.signal("automations");
    listen.signal("nobody");
    expect(handled).toEqual(["automations", "automations"]);
    expect(q.calls).toEqual(["a"]); // still asleep: neither name is a queue
  });

  it("wakes an idle loop on a signal, without waiting for the poll, and looks at every queue", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const q = recordedQueues({ a: [0], b: [0] });
    const listen = await start({ serveByQueue: q.serveByQueue });
    await q.untilCalls(2);
    await untilAsleep(); // the startup round found nothing: asleep for an hour
    listen.signal("a");
    await q.untilCalls(4);
    expect(q.calls).toEqual(["a", "b", "a", "b"]);
  });

  it("does not sleep through a signal that arrived during a round that found nothing", async () => {
    const q = recordedQueues({ a: [0], b: [0] });
    const listen = await start({ serveByQueue: q.serveByQueue });
    await q.untilCalls(2); // `b` is being served: the round is not over
    listen.signal("a");
    await q.untilCalls(4); // would take the hour-long poll if the round's empty result put the loop to sleep
    expect(q.calls).toEqual(["a", "b", "a", "b"]);
  });
});

describe("a LISTEN connection that came back", () => {
  it("looks at every queue and runs every bare signal's handler: whatever was signalled meanwhile was missed", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const q = recordedQueues({ a: [0], b: [0] });
    const handled: string[] = [];
    const listen = await start({ serveByQueue: q.serveByQueue, onSignal: { automations: () => handled.push("automations") } });
    await q.untilCalls(2);
    await untilAsleep();
    listen.reconnect();
    await q.untilCalls(4);
    expect(q.calls).toEqual(["a", "b", "a", "b"]);
    expect(handled).toEqual(["automations"]);
  });
});

describe("the poll", () => {
  it("looks at every queue again once `pollMs` passes with no signal", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const q = recordedQueues({ a: [0], b: [0] });
    await start({ serveByQueue: q.serveByQueue, pollMs: 1000 });
    await q.untilCalls(2);
    await vi.advanceTimersByTimeAsync(999);
    expect(q.calls).toHaveLength(2);
    await vi.advanceTimersByTimeAsync(1);
    await q.untilCalls(4);
    expect(q.calls).toEqual(["a", "b", "a", "b"]);
  });
});

describe("periodic tasks", () => {
  it("runs each on the first round and then only once its own interval has passed", async () => {
    const executed = { hourly: 0, everyRound: 0 };
    const q = recordedQueues({ busy: [1] });
    await start({ serveByQueue: q.serveByQueue, periodicTasks: [
      { name: "hourly", everyMs: HOUR, execute: async () => { executed.hourly += 1; } },
      { name: "every round", everyMs: 0, execute: async () => { executed.everyRound += 1; } },
    ] });
    await q.untilCalls(10);
    expect(executed.hourly).toBe(1);
    expect(executed.everyRound).toBeGreaterThanOrEqual(9);
  });

  it("logs a failing task with its name and keeps serving and running the others", async () => {
    const recorded = recordingLog();
    let other = 0;
    const q = recordedQueues({ busy: [1] });
    await start({ serveByQueue: q.serveByQueue, log: recorded.log, periodicTasks: [
      { name: "sweep", everyMs: 0, execute: async () => { throw new Error("sweep broke"); } },
      { name: "other", everyMs: 0, execute: async () => { other += 1; } },
    ] });
    await q.untilCalls(3);
    expect(recorded.records.some((r) => r.level === "error" && r.message === "periodic task failed" && r.fields["task"] === "sweep")).toBe(true);
    expect(other).toBeGreaterThan(0);
  });
});

describe("stop", () => {
  it("lets the batch in flight finish, serves nothing more, and closes LISTEN", async () => {
    const gate = latch();
    let finished = false;
    const q = recordedQueues({ slow: async () => { await gate.pass(); finished = true; return 1; }, other: [1] });
    const listen = await start({ serveByQueue: q.serveByQueue });
    await gate.entered;
    const stop = stopLoop!;
    stopLoop = undefined;
    let stopped = false;
    const stopping = stop().then(() => { stopped = true; });
    await new Promise((resolve) => setImmediate(resolve));
    expect(stopped).toBe(false); // waits for the batch
    gate.release();
    await stopping;
    expect(finished).toBe(true);
    expect(q.calls).toEqual(["slow"]); // `other` was next in the round, but the loop was stopping
    expect(listen.isClosed()).toBe(true);
  });

  it("ends an idle loop's sleep at once", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const q = recordedQueues({ a: [0] });
    const listen = await start({ serveByQueue: q.serveByQueue });
    await q.untilCalls(1);
    await untilAsleep();
    const stop = stopLoop!;
    stopLoop = undefined;
    await stop(); // would hang for an hour if the sleep were not cut short
    expect(listen.isClosed()).toBe(true);
    expect(q.calls).toEqual(["a"]);
  });

  it("does not go to sleep when stopped during a round that found nothing", async () => {
    const q = recordedQueues({ a: [0] });
    const listen = await start({ serveByQueue: q.serveByQueue });
    await q.untilCalls(1); // `a` is being served
    const stop = stopLoop!;
    stopLoop = undefined;
    await stop(); // would hang for an hour if the sleep were not cut short
    expect(listen.isClosed()).toBe(true);
    expect(q.calls).toEqual(["a"]);
  });
});
