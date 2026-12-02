# Blotato automations engine

My answer to the Blotato take-home: design the backend for automations that begin when someone comments on a post —
"comment *pricing* → public reply → DM asking for an email → wait for the answer → DM with the link".

- **Start with [OVERVIEW.md](OVERVIEW.md)** (five minutes: description, architecture diagram, database schema), then
- **the answer, [design.md](design.md)**: the decisions and the alternatives I rejected, then architecture, data
  model, execution model, reliability and concurrency. About 25 minutes to read.
- `npm run demo` runs the example funnel end to end, and the tests cover the concurrency and crash cases the design
  describes.
  [Not built here](#not-built-here) lists what it leaves out.
- **[How I used AI](#how-i-used-ai)**, as the assignment asks.

## Documentation

| You want to | Read |
|---|---|
| See how a worker serves the queues, and what happens when one crashes | [docs/worker.md](docs/worker.md) |
| Call the API | [docs/api.md](docs/api.md) |
| Write an automation definition | [docs/dsl.md](docs/dsl.md) |
| Configure a process | [docs/configuration.md](docs/configuration.md) |

## Quick start

Prerequisites: Node 22 or 24 (`.nvmrc`) and either a local Postgres 14+ or Docker.

1. A database, one of:
   - local Postgres (your OS user, no password):
     ```
     createdb blotato_automations && createdb blotato_automations_test
     ```
   - Docker (Postgres on port 5433 with both databases): `docker compose up -d`.
2. Settings: `cp .env.example .env`. For Docker, set in it:
   ```
   DATABASE_URL=postgres://blotato:blotato@localhost:5433/blotato_automations
   TEST_DATABASE_URL=postgres://blotato:blotato@localhost:5433/blotato_automations_test
   ```
3. `npm install`
4. `npm run migrate`
5. `npm run demo` — the whole funnel against a live worker and a fake platform. It empties the dev database first,
   then prints each step:
   ```
   2. event: alice comments 'what is the pricing?'
      run is waiting after 218 ms; platform received: ["comment.reply: …","dm.private_reply: …"]
   …
   6. timeline: s1=done s2=done s3=done s4=done | actions: comment.reply=done dm.private_reply=done …
   7. lead stored on the contact: [{"user":"alice","email":"alice@example.com"}]
   ```

`npm run dev` serves the API ([docs/api.md](docs/api.md)) and a worker in one process on :3000.

## Run the tests

```
npm test                  # every level; all but the unit level use TEST_DATABASE_URL, which is emptied per test
npm run test:unit         # the unit level alone, no database
npm run test:coverage     # with the coverage floors of vitest.config.ts
npm run typecheck
```

## Layout

```
src/automation/  what an automation is: the DSL, plan() (pure: step → action, wait or next step), templates, ids
src/ingress/     an event posted to /events becomes an event row and a match job
src/matcher/     which waiting run or which automation wants an event
src/advancer/    where a run stands, and its next steps
src/sender/      performs outbox rows: the call, the outbound policy, one verdict function per error class
src/worker/      which queue feeds which role, the scheduling loop, one jobs batch, the stuck-run sweep
src/db/          the statements roles share: fenced outbox writes, claims and counters, jobs, locks, contacts, wait rows
src/adapters/    the platform interface; customer webhooks; the in-memory fake that stands in for every social platform
src/api/         routes (server.ts) and the commands they call (commands.ts)
src/bin/         the processes: web, worker, all-in-one dev
migrations/      the schema
test/            unit (no database), db (one statement), engine (through the events route), api, worker (real
                 LISTEN/NOTIFY). No test sleeps: time is moved in the data.
scripts/         demo.ts; load.ts and measure-empty-turns.ts (the measured figures in design.md and docs/worker.md)
```

## Not built here

- **The platforms themselves**: no webhook receiver and no platform API client. Blotato already has both: its receiver
  posts each verified, normalised event to `POST /events`, and its send services take the place of the in-memory fake.
- **Authentication**: the routes are unauthenticated; in Blotato they sit behind the authenticated API, which supplies
  `client_id`.
- **Retention**: no job archives finished runs, deletes old `inbound_events` or deletes a contact's data.
- **Read-back from the platform**: a DM of unknown outcome is settled by its own echo; one whose echo never comes,
  and a public reply of unknown outcome, go to a human.
- A platform-wide circuit breaker, a per-automation kill switch, metrics export, funnel metrics per automation.
- Triggers beyond comments and DMs: story mentions, other platforms, cron and internal events.

## How I used AI

AI, working in a loop with a critic, drafted the first architecture options. I picked the best of them and changed
it; for example, making the advancer a separate role was my change. The database schema was put together the same
way, with the extra tables removed and the missing ones added.

The code was at first written entirely by AI, and I had to change a lot of it. That first version was unreadable: the
file names, the structure of the code itself and the variable names. I fixed it through prompts with examples of how
to structure the code and how to name variables, and I gave it the exact file layout. I read all of the code and
checked the test coverage. I also checked that it stays correct under races, and how fast it is.

The documentation was first written by AI; I then cut it in places and rewrote the parts that read like pure
neuroslop :)
