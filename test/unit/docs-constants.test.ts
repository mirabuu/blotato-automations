// The docs' tables of fixed values name the constant behind each value; this compares them, units included.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { WEBHOOK_CALL_TIMEOUT_MS } from "../../src/adapters/webhook.js";
import { MAX_STEPS_PER_JOB } from "../../src/advancer/advancer.js";
import { MAX_CONDITIONS, MAX_COOLDOWN_SECS, MAX_DEFINITION_DEPTH, MAX_RECORD_KEYS, MAX_REGEX_CHARS, MAX_REPROMPTS, MAX_STEPS, MAX_TEMPLATE_CHARS, MAX_WAIT_SECS } from "../../src/automation/dsl.js";
import { DM_WINDOW_MS, PRIVATE_REPLY_WINDOW_MS } from "../../src/sender/outbound.js";
import { MAX_BATCHES_PER_ACCOUNT as SENDER_MAX_BATCHES, OUTBOX_BATCH_SIZE, OUTBOX_LEASE_SECS } from "../../src/sender/sender.js";
import { MAX_SEND_ATTEMPTS, RETRY_BUDGET_SECS } from "../../src/sender/verdict.js";
import { JOB_BATCH_SIZE, JOB_LEASE_SECS, MAX_BATCHES_PER_ACCOUNT as JOBS_MAX_BATCHES, MAX_JOB_ATTEMPTS } from "../../src/worker/jobs.js";
import { DEFAULT_POLL_MS, DEFAULT_SLOT_RELEASE_MS, DEFAULT_SWEEP_MS, JOB_BATCHES_AT_ONCE, OUTBOX_BATCHES_AT_ONCE } from "../../src/worker/worker.js";

const constants: Record<string, number> = {
  MAX_TEMPLATE_CHARS, MAX_REGEX_CHARS, MAX_WAIT_SECS, MAX_COOLDOWN_SECS, MAX_STEPS_PER_JOB, DM_WINDOW_MS, PRIVATE_REPLY_WINDOW_MS,
  JOB_LEASE_SECS, OUTBOX_LEASE_SECS, JOB_BATCH_SIZE, OUTBOX_BATCH_SIZE, MAX_BATCHES_PER_ACCOUNT: JOBS_MAX_BATCHES,
  DEFAULT_POLL_MS, DEFAULT_SWEEP_MS, RETRY_BUDGET_SECS, MAX_SEND_ATTEMPTS, MAX_JOB_ATTEMPTS,
  WEBHOOK_CALL_TIMEOUT_MS, MAX_STEPS, MAX_CONDITIONS, MAX_RECORD_KEYS, MAX_REPROMPTS, MAX_DEFINITION_DEPTH, DEFAULT_SLOT_RELEASE_MS,
  JOB_BATCHES_AT_ONCE, OUTBOX_BATCHES_AT_ONCE,
};

/** Rows `| what | value | \`CONSTANT\` |` of every table in a doc whose last column names a constant. */
const documentedValues = (doc: string): Array<{ name: string; value: number; unit: string }> =>
  [...readFileSync(fileURLToPath(new URL(`../../${doc}`, import.meta.url)), "utf8").matchAll(/^\|[^|\n]*\| (\d+) ?(s|ms)?\b[^|\n]*\| `([A-Z_]+)` \|$/gm)]
    .map((m) => ({ value: Number(m[1]), unit: m[2] ?? "", name: m[3]! }));

describe.each(["docs/dsl.md", "docs/configuration.md"])("%s", (doc) => {
  const rows = documentedValues(doc);

  it("has a table of values", () => {
    expect(rows.length).toBeGreaterThanOrEqual(5);
  });

  it.each(rows.map((row) => [row.name, row] as const))("%s matches the code", (name, row) => {
    expect(constants).toHaveProperty(name);
    expect(row.value).toBe(constants[name]);
    expect(row.unit).toBe(name.endsWith("_SECS") ? "s" : name.endsWith("_MS") ? "ms" : "");
  });
});

it("the sender and the jobs batch share one per-account cap", () => {
  expect(SENDER_MAX_BATCHES).toBe(JOBS_MAX_BATCHES);
});
