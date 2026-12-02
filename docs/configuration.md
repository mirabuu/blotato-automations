# Configuration reference

Every process reads `.env` if it exists (copy `.env.example`); a variable already set in the environment wins. A test
checks that every variable the code reads is listed here and in `.env.example`.

| Variable | Default | Read by | Meaning |
|---|---|---|---|
| `DATABASE_URL` | `postgres://localhost:5432/blotato_automations` | web, workers, `migrate`, scripts | The engine's database. `npm run demo`, `scripts/load.ts` and `scripts/measure-empty-turns.ts` empty it first |
| `TEST_DATABASE_URL` | `postgres://localhost:5432/blotato_automations_test` | the tests | Emptied before every test: never point it at data you care about |
| `PORT` | `3000` | web, `npm run dev` | HTTP port |
| `WORKER_QUEUES` | all four | `start:worker` | The queues this worker serves, comma-separated: `jobs`, `outbox:comment_reply`, `outbox:dm`, `outbox:internal`. The Procfile runs an `advancer` (`jobs`) and a `sender` (the three outbox queues). An unknown name stops the process |
| `LOG_LEVEL` | `info` (`warn` for the demo; `.env.example` leaves it unset) | every process | pino level. `debug` adds one line per account turn (`metric: turn \| empty_turn`) |

## Fixed in code

Not configurable; a test compares this table with the constants it names.

| What | Value | Constant |
|---|---|---|
| Lease of a claimed job | 30 s | `JOB_LEASE_SECS` |
| Lease of a claimed outbox row | 60 s | `OUTBOX_LEASE_SECS` |
| Jobs per batch | 10 | `JOB_BATCH_SIZE` |
| Outbox rows per batch | 2 | `OUTBOX_BATCH_SIZE` |
| Batches in flight per account and queue | 2 | `MAX_BATCHES_PER_ACCOUNT` |
| Job batches one process has in flight | 2 | `JOB_BATCHES_AT_ONCE` |
| Outbox batches one process has in flight, per action class | 8 | `OUTBOX_BATCHES_AT_ONCE` |
| Poll when no NOTIFY arrives | 1000 ms | `DEFAULT_POLL_MS` |
| Stuck-run sweep | 60000 ms | `DEFAULT_SWEEP_MS` |
| Freeing batch slots of a crashed worker | 5000 ms | `DEFAULT_SLOT_RELEASE_MS` |
| Retry budget of a failing row | 1800 s | `RETRY_BUDGET_SECS` |
| Claims before a row gives up | 25 | `MAX_SEND_ATTEMPTS` |
| Claims before a throwing job is dead-lettered | 5 | `MAX_JOB_ATTEMPTS` |
| Customer webhook call timeout | 5000 ms | `WEBHOOK_CALL_TIMEOUT_MS` |
