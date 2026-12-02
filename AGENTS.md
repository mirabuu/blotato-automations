# AGENTS.md

Automation engine: a Postgres state machine in TypeScript (Fastify, pg, zod). README.md is setup,
design.md is why, docs/worker.md is how the worker runs, docs/api.md and docs/dsl.md are the reference. This file is
the rules for changing the code.

## Commands

- Install: `npm install` (Node 22 or 24, see `.nvmrc`; `re2` is a native module with prebuilt binaries for these).
- Database: `createdb blotato_automations && createdb blotato_automations_test`, then `npm run migrate`; or
  `docker compose up -d` with the two 5433 URLs in `.env` (README). Settings come from `.env` (copy `.env.example`);
  load it into a shell for `psql` with `set -a; . ./.env; set +a`.
- Typecheck, the only static gate (there is no linter): `npm run typecheck`.
- All tests: `npm test`. Unit only, no database: `npm run test:unit`.
- One file: `npx vitest run test/engine/funnel.test.ts`; one test: add `-t "<part of its name>"`.
- Coverage with its floors: `npm run test:coverage`.
- Dev server and a worker in one process: `npm run dev` (port 3000, fake platform).
- Build: `npm run build`; run with `npm run start:web`, an advancer (`WORKER_QUEUES=jobs npm run start:worker`) and a sender
  (`WORKER_QUEUES=outbox:comment_reply,outbox:dm,outbox:internal npm run start:worker`), as in the Procfile.

Before finishing a change: `npm run typecheck && npm test`, both green.

## Where things go

- **A new step type**
  1. Schema in `stepSchema`, `src/automation/dsl.ts`. Step references go in `referencedStepIds`; templates go in the
     list `parseNewAutomationDefinition` checks.
  2. A `case` in `plan()`, `src/automation/plan.ts`. The switch has no default, so `tsc` fails until it is there.
     `plan()` stays pure: it returns an action, a wait or a next step and never does I/O.
  3. Unit tests in `test/unit/automation/{dsl,plan}.test.ts`; an engine test if the step acts or waits; a row in
     docs/dsl.md.
- **A new outbound action**: `ActionType` and `actionClassOf` (`src/automation/actions.ts`), a `SendRequest` variant
  (`src/adapters/types.ts`, a compile-time check forces it), a case in `buildSendRequest` (`src/sender/outbound.ts`,
  where the window, opt-out and staleness policy live), and `send` handling in each adapter.
- **A new action class** (a new outbox queue): also `ALL_QUEUES` in `src/bin/worker.ts` and `src/worker/worker.ts`,
  `roleByQueue` in `src/worker/worker.ts`, the Procfile `sender` line and `.env.example`.
- **A new platform**: an adapter implementing `PlatformAdapter` (`src/adapters/types.ts`) that classifies errors by
  the platform's codes, never by HTTP status alone, and a call that got no answer as `outcome_unknown` unless the
  connection was never made (customer webhooks in `src/adapters/webhook.ts` are the deliberate exception: at-least-once
  with an idempotency key, so they retry a timeout); register it in
  `buildAdapterLookup` (`src/adapters/lookup.ts`); events reach the engine through `POST /events`
  (`src/ingress/event-body.ts`); trigger types in `triggerTypeSchema` and `triggerTypeFor` (`src/automation/dsl.ts`), which
  today maps by event kind alone.
- **A new HTTP route**: the route in `src/api/server.ts` only parses and maps; the write is a command in
  `src/api/commands.ts`, one `withTx` transaction. Add it to the table in docs/api.md (a test compares the two).
- **A new SQL statement**: a named function in `src/db/` when more than one role needs it; one that only a single
  role module makes may stay inline there, next to the decision it serves. Fencing applies either way.
- **A schema change**: a new `migrations/NNNN_name.sql`, idempotent (`if not exists`). Update the data model in design.md when a
  table or key column changes.
- **A new environment variable**: read it in `src/config.ts` (or the process that needs it) and add it to
  `.env.example` and docs/configuration.md.

## Invariants

- **Fencing.** Every write by a row's holder (the worker that claimed it) carries `where id = $1 and attempts = $2`.
  Use the helpers in `src/db/outbox.ts` (`fencedUpdate` throws `LostRowError`) and the fenced delete in
  `src/worker/jobs.ts`. Taking a row away from its holder bumps `attempts` (a claim, a cancel, a run's finalise) or
  deletes it under the run lock (`deleteRunJobs`), so the holder's next write matches nothing.
- **Lock order.** The contact row (`lockContact`) → `runs` → `run_steps` → outbox, jobs, `account_queues`. One
  contact per transaction. Re-auth resume and the needs-human pause take the
  `social_accounts` row first. Claims never wait: `FOR UPDATE SKIP LOCKED`.
- **Scheduling.** `scheduleAdvance(tx, run, dueBy)` (`src/db/jobs.ts`) is the only way to create or move an `advance`
  job. A waiting run has exactly one unleased advance job, at its next deadline.
- **Counters.** Every insert of a job or outbox row, or pulling one earlier, calls `registerWork`
  (`src/db/queues.ts`) in the same transaction. The test setup checks the counters after every test.
- **No platform call inside a transaction.** The sender marks the row `sending` (fenced) and commits, calls the
  adapter, then records the verdict in a new transaction.
- **A job carries no intent.** The advancer re-derives everything from `run_steps` and the outbox; never put
  decision data in `jobs`.
- **Failures in the domain are values** (`Result`, `src/automation/result.ts`); throws are for bugs and
  infrastructure.
- Run `vars` keys starting with `__` belong to the engine (`src/advancer/runs.ts`). Customer regexes go through RE2
  (`compileCustomerRegex`), never `new RegExp`.

## Conventions

- ESM with NodeNext: relative imports end in `.js`. Named exports only. Strict `tsc` flags
  (`exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`).
- Files kebab-case; SQL lowercase; database columns and API bodies snake_case; TypeScript identifiers camelCase.
- Names say what the thing is and what it acts on (`scheduleAdvance(run, dueBy)`, `claimAccountTurn`), with no
  metaphors and no abbreviations beyond `tx`, `db`, `id` and units (`secs`, `ms`).
- Comments explain why. They do not cite design.md sections.

## Tests

- Levels: `test/unit` (no database, parallel), `test/db` (one SQL statement), `test/engine` (the engine through the
  events route), `test/api` (routes), `test/worker` (real LISTEN/NOTIFY). The db project runs one file at a time
  (`vitest.workspace.ts`).
- No sleeps and no wall-clock waits. Move time with `advanceClock`, `backdate` and `expireLease`
  (`test/support/clock.ts`); stall a worker with `latch`, `gatedAdapter` or `pausingTx`
  (`test/support/fake-platform.ts`); wait for a log line with `recordingLog().when(...)`; inject a database error with
  `failOutboxUpdates` (`test/support/faults.ts`).
- Each test starts from empty tables, two seeded accounts and a reset fake platform (`test/support/setup-db.ts`). A
  test that leaves the counters wrong on purpose calls `allowCounterDrift()`.
- A known gap left open on purpose is pinned as today's behaviour, with "(gap)" in the test name.
- The diagrams in OVERVIEW.md and design.md are PNGs rendered from the source next to them: mermaid
  (`docs/diagrams/*.mmd`, mermaid 10.9.1), or a hand-laid-out SVG for the run lifecycle (`run-states.svg`). Change the
  source, then render it again.
- Docs that show code are tested: the design.md example (`test/support/design-example.ts`), the routes in
  docs/api.md and the examples in docs/dsl.md.
- Coverage floors in `vitest.config.ts` are a ratchet: raise them, never lower them to pass.

## Never

- Never point `TEST_DATABASE_URL` at a database you care about: every test truncates every table. `npm run demo`,
  `scripts/load.ts` and `scripts/measure-empty-turns.ts` empty the database in `DATABASE_URL`.
- Never edit an applied migration: `migrate` records file names and will not run it again. Add a new file.
- Never resend a call whose outcome is unknown: a row found in `sending` after a crash, or a call that answered
  `outcome_unknown` (a timeout). Only `readBack` decides (`src/sender/sender.ts`: a DM's echo or the adapter's
  `reconcile` found it → done, absent → retry, cannot tell → dead).
- Never copy a constant's value into the docs when you can name the constant. The tables that do copy values
  (docs/dsl.md "Limits", docs/configuration.md "Fixed in code") name each constant, and
  `test/unit/docs-constants.test.ts` compares them.
