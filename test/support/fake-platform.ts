// The platform the engine talks to in tests, and loggers that let a test read what the workers logged.
import { FakeAdapter } from "../../src/adapters/fake.js";
import type { AdapterError, PlatformAdapter, SendReceipt, SendRequest } from "../../src/adapters/types.js";
import type { Result } from "../../src/automation/result.js";
import type { Tx } from "../../src/db/pool.js";
import { createLogger, type Logger } from "../../src/log.js";

/** One fake platform per test file; the setup file resets it before every test (sent, failures, switches). */
export const platform = new FakeAdapter();

export const silentLog = createLogger({ level: "silent" });

export const retryableError: AdapterError = { errorClass: "retryable", code: "500", message: "boom", retryAfterSecs: 0 };
export const needsHumanError: AdapterError = { errorClass: "needs_human", code: "190", message: "token expired" };
export const bugError: AdapterError = { errorClass: "bug", code: "schema", message: "unexpected payload" };
export const sentOk = (platformObjectId = "pf_x"): Result<SendReceipt, AdapterError> => ({ ok: true, value: { platformObjectId, mode: "standard" } });
export const isType = (type: SendRequest["type"]) => (request: SendRequest) => request.type === type;
export const isDmText = (text: string) => (request: SendRequest) => request.type === "dm.send" && request.text === text;

/** A latch: `entered` resolves when the guarded code reaches it, the code then waits until `release()`. */
export const latch = () => {
  let markEntered!: () => void;
  let release!: () => void;
  const entered = new Promise<void>((resolve) => { markEntered = resolve; });
  const released = new Promise<void>((resolve) => { release = resolve; });
  return { entered, release, pass: async () => { markEntered(); await released; } };
};

/**
 * A platform whose `send` stops mid-call: when `entered` resolves the row is `sending` (the sender marks it right
 * before the call); the call answers `answer` once the test calls `release()`.
 */
export const gatedAdapter = (answer: Result<SendReceipt, AdapterError>) => {
  const gate = latch();
  const adapter: PlatformAdapter = {
    send: async () => { await gate.pass(); return answer; },
    reconcile: async () => ({ kind: "absent" }),
  };
  return { adapter, entered: gate.entered, release: gate.release };
};

type LogRecord = { level: "debug" | "info" | "warn" | "error"; fields: Record<string, unknown>; message: string };

/**
 * A logger that keeps every line, for tests that assert on what a worker logged. `when(predicate)` resolves with
 * the first line (logged already or later) that satisfies it: a test of a running worker waits on that, not on time.
 */
export const recordingLog = () => {
  const records: LogRecord[] = [];
  const waiters: Array<{ predicate: (r: LogRecord) => boolean; resolve: (r: LogRecord) => void }> = [];
  const at = (level: LogRecord["level"]) => (fields: Record<string, unknown>, message = "") => {
    const record = { level, fields, message };
    records.push(record);
    for (const w of waiters.filter((w) => w.predicate(record))) { waiters.splice(waiters.indexOf(w), 1); w.resolve(record); }
  };
  const when = (predicate: (r: LogRecord) => boolean): Promise<LogRecord> => {
    const seen = records.find(predicate);
    return seen ? Promise.resolve(seen) : new Promise((resolve) => waiters.push({ predicate, resolve }));
  };
  // Every method Fastify requires of a logger, so the server can log through it too.
  const log = { trace: at("debug"), debug: at("debug"), info: at("info"), warn: at("warn"), error: at("error"), fatal: at("error"), level: "debug", child: () => log } as unknown as Logger;
  const turns = (queue: string) => records.filter((r) => r.fields["metric"] === "turn" && r.fields["queue"] === queue).length;
  const emptyTurns = (queue: string) => records.filter((r) => r.fields["metric"] === "empty_turn" && r.fields["queue"] === queue).length;
  return { log, records, when, turns, emptyTurns };
};

/**
 * A transaction that stops, once, right before its first statement that starts with `sqlPrefix`, until the latch
 * is released: a worker stalled at that point (a GC pause, a slow network) while others go on.
 */
export const pausingTx = (tx: Tx, sqlPrefix: string, gate: ReturnType<typeof latch>): Tx => {
  let paused = false;
  return new Proxy(tx, {
    get(target, prop) {
      if (prop === "query") {
        return async (sql: unknown, values?: unknown[]) => {
          if (!paused && typeof sql === "string" && sql.trimStart().startsWith(sqlPrefix)) { paused = true; await gate.pass(); }
          return target.query(sql as string, values);
        };
      }
      const value = Reflect.get(target, prop);
      return typeof value === "function" ? value.bind(target) : value;
    },
  }) as Tx;
};
