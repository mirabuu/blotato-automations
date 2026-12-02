# Overview: description, architecture, database schema

The one-page version of this submission. [design.md](design.md) is the full answer (decisions, trade-offs, failure
modes, measured load); the [README](README.md) runs it.

## Short description

A backend for automations that start from a platform event: "someone comments *pricing* → reply publicly → DM asking
for their email → wait for the answer → DM the link", for every Blotato customer at once.

- **A run is a state machine in Postgres, driven by a job table.** No broker and no Temporal: workers claim rows with
  `FOR UPDATE SKIP LOCKED` and are woken by `LISTEN/NOTIFY`. A run's state, the message it will send and its next job
  commit in one transaction, so deduplication, "one run per person" and "one private reply per comment" are unique
  indexes, not code.
- **Automations are data**: a typed JSON definition (trigger, conditions, steps), validated at publish and versioned; a
  run keeps the version it started with.
- **Planning and sending are separate processes.** The *advancer* decides the next step and writes it to the *outbox*;
  the *sender* is the only thing that calls the platform. A throttled platform never stops matching or planning.
- **The contact (account × platform user) is the unit of serialisation**: everything about one person happens under
  that row's lock. A waiting run costs a row and a timer job, never a worker.
- **No message lost or sent twice.** Every side effect has a unique key (`run:step:attempt`) and every write by a
  worker carries a fencing token. A call whose outcome is unknown is never repeated on a guess: a DM is proven sent by
  its own echo webhook, and without proof the row goes to a human.
- **Fair by account.** Each claim first picks the account served longest ago, then a small batch of its rows, so one
  viral post gets one turn per rotation like every other account.

Built: TypeScript (Fastify, `pg`, zod), 10 tables, 3 process types, tests at five levels (pure units to real workers
on real `LISTEN/NOTIFY`), about 99% line coverage of the engine. The platforms are an in-memory fake: events come in
through `POST /events`, as Blotato's receiver would post them. `npm run demo` runs the example funnel end to end.

## Architecture

![Architecture: the web process, Postgres, advancer and sender processes](docs/diagrams/architecture.png)

Every claim takes the account served longest ago first (`account_queues`), then a small batch of its rows. Workers
are woken by `NOTIFY` and poll as a fallback; every worker also runs the stuck-run sweep and frees the batch slots of
dead workers.

How a comment becomes a DM:

1. **Ingress** stores the event (`ON CONFLICT DO NOTHING`: a redelivery is a no-op), adds a `match` job
   and answers 200. It takes no contact lock, so the ack stays fast under any queue depth.
2. The **matcher** locks the commenter's contact row, offers the event to the contact's waiting runs, and if none
   takes it, starts a run of the matching automation.
3. The **advancer** plans steps until the run blocks: the public reply and the private-reply DM become outbox rows,
   the 48-hour wait becomes a `waiting` step row plus an `advance` job due at the deadline. That job *is* the timer.
4. The **sender** picks the account served longest ago, leases a small batch of its rows, checks the policy, calls
   the platform, and records the verdict and the run's next `advance` job in one transaction.
5. The user's email arrives as a DM: the matcher hands it to the waiting run, the advancer stores it on the contact
   (`contact_fields`, listed at `GET /accounts/:id/leads`) and queues the DM with the link.

Process types (Procfile): `web` (ingress + API), `advancer` (`WORKER_QUEUES=jobs`), `sender` (the three outbox
queues), `release` (migrations). Any of them scales by adding processes; they coordinate only through the tables.

### Run lifecycle

![Run lifecycle: the states of a run and what moves it between them](docs/diagrams/run-states.png)

Any active state (`running`, `awaiting_action`, `waiting`, `paused_account`, `needs_attention`) can be cancelled.

## Database schema

Ten tables of the engine plus `social_accounts`, a stand-in for Blotato's existing connected-accounts table. Ids are
ULIDs stored as text. Source: [migrations/0001_schema.sql](migrations/0001_schema.sql). Solid lines are foreign keys; lines labelled "(by id)" are
references the engine keeps without a foreign key (a row that may be archived or deleted first).

![Database schema: the engine's tables, their columns and references](docs/diagrams/schema.png)

### What the constraints guarantee

Every guarantee below is a constraint or an index, so it holds whatever the code does.

| Guarantee | Constraint |
|---|---|
| A redelivered webhook is stored once | `inbound_events` unique `(platform, social_account_id, kind, platform_event_id)` |
| One run per trigger event | `runs` unique `(automation_id, trigger_event_key)` |
| One active run per person and automation | `runs` partial unique `(contact_id, automation_id)` where status is active |
| A side effect is planned once per attempt | `outbox_actions` unique `idempotency_key` (`run:step:attempt`) |
| One private reply per comment, across automations | `outbox_actions` partial unique `(social_account_id, action_type, target_key)` for `dm.private_reply` |
| A waiting run has exactly one timer | `jobs` partial unique `(kind, run_id)` where unleased |
| One person per account and platform user | `contacts` unique `(social_account_id, platform, platform_user_id)` |
| One stored answer per contact and key | `contact_fields` primary key `(contact_id, key)` |
| A worker that lost its row writes nothing | every write by a lease holder carries `where id = $1 and attempts = $2` |
| A claim reads only accounts with work due now | `account_queues` partial index `(queue, next_due_at)` where `pending_count > 0` |
