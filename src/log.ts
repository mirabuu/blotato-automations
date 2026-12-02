import pino, { type Logger as PinoLogger } from "pino";

/**
 * The one logger (pino, which Fastify already brings): structured, one object
 * plus a message. Counters are `warn` lines with a `metric` field, so the log
 * drain is the metrics export of this cut; high-volume diagnostic counters
 * (every account turn) are `debug` lines, off unless LOG_LEVEL=debug.
 */
export type Logger = Pick<PinoLogger, "debug" | "info" | "warn" | "error" | "child">;

export const createLogger = (options: { name?: string; level?: string } = {}): Logger =>
  pino({ ...(options.name ? { name: options.name } : {}), level: options.level ?? process.env["LOG_LEVEL"] ?? "info" });
