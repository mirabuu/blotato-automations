import type { Logger } from "./log.js";

const SHUTDOWN_GRACE_MS = 30_000; // Heroku sends SIGTERM and waits 30 s before SIGKILL

/**
 * Graceful stop on SIGINT/SIGTERM, once: a second signal while stopping is
 * ignored, and a stop that overruns the deadline exits non-zero rather than
 * hanging on a stuck batch or connection.
 */
export const installShutdownHandlers = (log: Logger, stop: () => Promise<void>): void => {
  let stopping = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (stopping) return;
    stopping = true;
    log.info({ signal }, "shutting down");
    const graceTimer = setTimeout(() => {
      log.error({ graceMs: SHUTDOWN_GRACE_MS }, "shutdown grace period passed; exiting");
      process.exit(1);
    }, SHUTDOWN_GRACE_MS);
    graceTimer.unref();
    try {
      await stop();
      process.exit(0);
    } catch (e) {
      log.error({ err: String(e) }, "shutdown failed");
      process.exit(1);
    }
  };
  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
};
