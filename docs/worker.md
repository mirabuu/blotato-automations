# How the worker runs

The explanation of how the engine executes: queues, claims, crashes. design.md says why; AGENTS.md says where to
change things.

Terms used below:

| Term | Meaning |
|---|---|
| **queue** | Work of one kind: `jobs` (match and advance), or an outbox class (`outbox:comment_reply`, `outbox:dm`, `outbox:internal`) |
| **account turn** | One account's go at one queue: phase A picks the account, phase B leases a batch of its rows |
| **fencing token** | A row's `attempts`, bumped by every claim and every cancel; every later write carries it, so a worker that lost the row writes nothing |
| **scope** | What one transaction serialises on: the contact's row |
| **reply boundary** | The time after which a DM counts as an answer to the run's last question |
| **re-derivation** | Working out where a waiting run stands from its step rows, cases (a0)–(d) below |

A worker is one Node process (`src/bin/worker.ts`) that serves a set of queues out of
Postgres. There is no broker: a queue is a table with a `lease_until` column, a
worker "takes" rows by leasing them, and Postgres `LISTEN/NOTIFY` tells idle
workers that something new was inserted. Several workers run the same binary; they
coordinate only through the tables.

The code is split by role: `matcher/`, `advancer/` and `sender/` each answer one
question about a run; `worker/worker.ts` says which queue feeds which role, and
`worker/loop.ts` is the generic mechanics of serving queues (when to look).

## The queues

| Queue (`QueueName`) | Rows | Inserted by | Served by |
|---|---|---|---|
| `jobs` (kind `match`) | "look at inbound event E" | ingress, for every stored event | the matcher (`matcher/matcher.ts`) |
| `jobs` (kind `advance`) | "look at run R" (`run_at` = now, or the wait's deadline) | `scheduleAdvance(run, dueBy)` from matcher, sender, advancer (yield, wait deadline), commands, sweep | the advancer (`advancer/advancer.ts`) |
| `outbox:comment_reply`, `outbox:dm`, `outbox:internal` | "perform this side effect" | the advancer, one row per planned action | the sender (`sender/sender.ts`) |

Every queue row carries an account key (`queue_key`, `acct:{id}`). The table
`account_queues` has one row per `(queue_key, queue)` with a pending counter, the
next due time, how many batches are in flight, when it was last served, a rate-limit
pause (`paused_until`) and a re-auth hold (`awaiting_reauth`).

## One iteration of the loop (`worker/loop.ts`)

```
while not stopped:
    if 100 rounds passed since every queue was last marked:
        mark every queue                      # busy for a while: look at the quiet queues too
    for each queue to check:                  # marked by a NOTIFY, or every queue after a poll
        serve one batch of it                 # one account's batch (phase A picks whose turn)
        if it found work: keep it marked      # it may have more; it gets another batch next round
    run each periodic task whose interval passed       # slot release every 5 s; the stuck-run sweep every minute
    if nothing was served and not stopping:
        sleep until a NOTIFY arrives or pollMs (1 s) elapses
                                              # no sleep if a NOTIFY already marked a queue during the round
        mark every queue                      # the poll fallback: a missed NOTIFY costs ≤ 1 s
```

A bare signal (such as `automations`, which drops the automation cache) runs its handler as soon as the NOTIFY
arrives, outside the loop. NOTIFY only accelerates. The tables are the truth, and the poll guarantees progress
even if every notification is missed. A dropped LISTEN connection (a failover, a restart) is logged and
re-established with backoff; once it is back the loop looks at every queue and drops the automation cache, since
whatever was signalled meanwhile was missed.

One visit per queue per round is what keeps the queues from starving each other. A
queue that never empties (a viral account flooding `jobs`) gets one visit per round
like every other queue with work, so the sender keeps sending while the matcher is
behind.

A visit does not wait for its work to finish. A process keeps several batches of a queue in flight
(`JOB_BATCHES_AT_ONCE`, `OUTBOX_BATCHES_AT_ONCE` per outbox queue), because a sender spends its time waiting for the
platform and one call at a time would cap a process at one call in flight. A visit claims batches one after
another until every place is taken or nothing more is due (two claims at the same instant would skip each
other's locked account row), lets them run side by side, and returns; when nothing new could be claimed it waits
for one batch to end, so the loop comes back to refill. Each batch is claimed like any other, so the rotation
and the two-batches-per-account cap below hold inside one process exactly as across processes.

A queue that found nothing drops off the list until something marks it again. A
NOTIFY does that for work inserted already due, but some work comes due with time and
sends no signal: a wait's deadline, a retry after backoff, the end of a rate-limit
pause. The poll catches those only when the loop goes idle, so while another queue
keeps it busy, every 100th round marks every queue (`fullCheckEveryRounds`). The cost
is one empty phase A per quiet queue per 100 rounds. The delay is counted in rounds,
not seconds: a round lasts from milliseconds (cheap jobs) to seconds (slow platform
calls), so lower the number if timers must fire promptly under sustained load.

## Serving a queue = claiming one batch for one account

Claiming is two phases in one short transaction (`db/queues.ts`), the same for jobs
and outbox rows:

1. **Phase A, `claimAccountTurn`.** Pick the `account_queues` row for this queue that
   has pending work, is due, is not paused, has a free batch slot
   (`in_flight < 2`) — ordered by
   `last_served_at`, so the account served longest ago goes first. Lock it with
   `FOR UPDATE SKIP LOCKED`, mark it served, bump `in_flight`: it is now this
   account's turn (`claimAccountTurn` returns its key). This is what keeps a
   viral account from starving everyone else: each pick is one account, and the
   next pick goes to a different one.
2. **Phase B, `claimJobs` / `claimOutboxRows`.** Lease up to `maxRows` due rows of that
   account (`SKIP LOCKED` again, so two workers on the same account take different
   rows): set `lease_until`, and bump `attempts`. That bump is the **fencing
   token**: every later write to the row by this worker carries
   `where id = $1 and attempts = $2`. If another claim (or a cancel) has bumped it
   since, the write matches zero rows and the worker reports the row as *lost*.
   Phase B returning nothing means the counters drifted: recount and release the slot.

Batches are small (`JOB_BATCH_SIZE`, `OUTBOX_BATCH_SIZE`) so that a busy account's turn ends within tens of
milliseconds and the rotation reaches the next account quickly. A batch sends its rows one after another, so with two batches per account at most two calls are in flight per class (four rows leased): at
300 ms a call that is about 5.5 sends a second for one account and class, whatever the number of workers.

When the batch is done the turn ends (`releaseAccountTurn`). Rows the worker never reached (the
account got paused mid-batch, an exception) are handed back immediately.

### Empty turns

Phase A trusts approximate counters, so it can pick an account whose phase B then
finds nothing: an *empty turn*. It costs one short transaction and recounts the
account from its rows, so it does not repeat. The routine source is an account that
finished its due work but still holds a wait's 48-hour timer, so its counter stays
above zero.

The counters are therefore corrected where the worker already knows they went stale:
a **partial batch** took every due row the account had, and a **retried row** moved a
due time into the future. In both cases the account is recounted in the same
transaction, at claim and at release. With these recounts the share of empty turns
fell from about 21% to 3% (`scripts/measure-empty-turns.ts`: three real workers, ten
accounts, load spread evenly), and from 20% to 0.7% with 90% of the traffic on one
account. Every account turn writes a `debug` line (`metric: turn | empty_turn`).

## Running a job (`worker/jobs.ts`)

A job is a pointer, not an instruction. `match` runs the matcher on the event:
offer it to an open wait, or start runs for matching automations, or ignore it. `advance`
runs the advancer on the run: re-derive where it stands from `run_steps` and the
outbox, then plan steps until it blocks on an action or a wait. Both take the
contact's row lock first, so everything for one contact is serialised.

Each job runs in its own transaction and is deleted at the end, fenced by its token.
If the job throws, the transaction rolls back and the lease simply expires; the job
is re-claimed and runs again. That is safe because nothing is derived from the job
itself — the advancer looks at the tables and finds the work already done. A job
claimed five times that throws on the last claim is a bug: it is dead-lettered, its run goes to `needs_attention`
and the job is deleted.

Before a job the worker renews the leases of the rest of its batch once a third of the lease has passed since
the claim or the last renewal, so a slow batch never loses its tail to another worker and a fast one pays for
no renewals.

## How an event finds its run (`matcher/matcher.ts`)

Our own comments are dropped first. A `message.echo` (a message the account sent) locks the contact and asks
whether the engine sent it: yes when a DM row of the contact recorded that platform id
or is still `sending` (its id is not recorded yet). If not, it may be the proof a dead row was waiting for: a DM
row of the contact that is dead because nobody could tell whether it went out, with the same text, becomes
`done` and its run goes on. Otherwise a person answered from the inbox, and every active run of the contact is
cancelled (`cancelled_by: human_takeover`).

For every other event, under the contact's row lock (created on first sight), the matcher re-reads the event (a
worker that stalled past its lease must not consume it twice) and finalises any run whose cancel was requested.
Nothing below happens for a contact whose `opted_out` flag is set (the product sets it). Then:

1. **Open waits first.** The contact's `waiting` runs, newest first; for each, its `waiting` step rows in
   declaration order, with the condition taken from the run's pinned version. An event older than the run's
   reply boundary (below) is skipped. The first match consumes the row (`UPDATE … WHERE status = 'waiting'`:
   zero rows means someone else got there), marks the event consumed, cancels the step's other rows if it
   is a `wait.any` (first wins), withdraws a still-queued reprompt and schedules the advance.
2. **Else a reprompt.** If a DM matched nothing and the newest waiting run has `on_no_match`, the event is
   left unconsumed and that run's advance is scheduled; the advancer decides (case (c) below).
3. **Else triggers.** The account's active automations plus the client's account-less ones (cached per
   process, dropped on the `automations` signal), filters evaluated against the event; a definition that
   fails to load or evaluate is skipped, not allowed to stop the others. Cooldown first, then
   `policy.conflict` (`ignore_if_active`, or `restart`: finalise the old run in this transaction),
   `exclusive`, and `match_mode`. The `runs` unique indexes are the backstop for every race.

One message, one consumer: an event is consumed at most once (`consumed_by_run_id is null` guards every
write), and is evaluated as a trigger only if no wait took or claimed it.

## Advancing a run (`advancer/advancer.ts`, `advancer/waits.ts`)

The job carries no intent ("advance R" says nothing about why), so the advancer works out where the run
stands from its rows, under the scope lock then the run lock:

- **Guards.** Terminal → nothing to do. `cancel_requested` → finalise (waiting step rows and every queued outbox
  row cancelled, jobs deleted; a run that ends on its own keeps its queued public reply). `needs_attention` and `paused_account` → nothing until a UI retry or
  a re-auth.
- **A waiting run is re-derived** from its step rows, in this order, with the database's clock:
  - **(a0)** unconsumed events of the contact newer than the reply boundary are offered to the waiting rows,
    oldest first (a reply that arrived before the rows existed, or while the run was paused);
  - **(a)** a `done` row ends the wait (`wait.all`: only when every row is done) and the run moves to the
    step's next step, or to the `wait.any` branch of the condition that was met first; in the same transaction
    what the row's `extract` captured is stored on the contact (`contact_fields`), unless `save_to_contact` is false;
  - **(b)** a timer row past `started_at + delay` is success, handled as (a) unless the wait was already won;
    the step's own timeout expires every waiting row and takes `on_timeout`;
  - **(c)** an unconsumed DM newer than the boundary that matched nothing: absorbed by a reprompt still
    queued or mid-call, else a new reprompt while fewer than `max` were queued, else `after_max`
    (`end`, or `keep_waiting`, which leaves the message unconsumed);
  - **(d)** nothing is due: re-arm the deadline job.
- **Planning.** `plan()` the current step, up to 20 steps per job (then yield with a fresh job):
  - *Next* (`branch`, `set_vars`, a skipped step): record it and move on.
  - *Action*: look up the step's own outbox row for this attempt first (`queued`/`sending` → wait for it,
    `done` → move on, `failed` → `on_error`, `dead` → `needs_attention`), else insert one. A private reply
    inserts `ON CONFLICT … DO NOTHING` against the one-per-comment index: zero rows is `already_replied`, an
    `on_error` decision at plan time. A blocking action leaves the run `awaiting_action`; a non-blocking one (a
    public reply) is recorded `done` once queued and the loop goes on.
  - *Wait*: one `run_steps` row per condition (`{step}.{NN}.{kind}`, ordered by declaration), the run
    `waiting`, then re-derivation at once, so an event already stored is taken now, not at the deadline.
- **The invariant.** A `waiting` run always has exactly one unleased `advance` job, at its next deadline
  (the earliest of the step timeout and each waiting timer). Every path that schedules an advance goes
  through `scheduleAdvance(run, dueBy)`, an upsert that only ever pulls the job earlier, so an advance due
  now pulls the timer forward and the advancer re-arms it afterwards.

**The reply boundary**: a message counts as an answer when it is newer than the run's latest delivered DM
step minus 60 s (reprompts excluded: a reprompt sent late must not push the boundary past an answer already
given), and never older than the comment that started the run.

## Sending a row (`sender/sender.ts`, `sender/verdict.ts`)

1. **Resolve the call**: load the run, the account and the contact; pick the adapter by
   the account's platform (internal rows use the sentinel platform `blotato`, whose
   adapter is the HTTP webhook); build the request. Policy lives here
   (`sender/outbound.ts`): a DM outside the 24-hour window, a private reply more
   than 7 days after its comment, an opted-out user, a stale comment reply are
   terminal verdicts without a call.
2. **Mark the call**: renew the lease and set `status = 'sending'`, both fenced.
   `sending` means exactly "a platform call is in progress".
3. **Call** the adapter. It maps the platform's own error codes, never the HTTP status
   alone, to one of four classes.
4. **Record the verdict** in one transaction (`sender/verdict.ts`, one function per
   class):

| Class | Example | What happens |
|---|---|---|
| sent | 200 | row `done`, counter down, `scheduleAdvance(run, now())` so the advancer continues |
| retryable | 5xx, rate limit | back to `queued` with backoff (the adapter's hint, else exponential from 5 s); once the retry budget is spent (`RETRY_BUDGET_SECS` since `retrying_since`, or `MAX_SEND_ATTEMPTS` claims) → `failed`. An account-level limit pauses that class until the platform's stated reset and stops the batch; it spends claims, not the budget |
| terminal | window closed, user blocked | row `failed`, `scheduleAdvance(run, now())`; the step's `on_error` decides |
| needs human | token expired | account's runs → `paused_account`, row back to `queued`, the account's `outbox:comment_reply` and `outbox:dm` held (`awaiting_reauth`) until re-auth; `jobs` and `outbox:internal` keep running |
| bug | unexpected payload | row `dead`, run `needs_attention`, no advance scheduled; a UI retry allocates the next attempt |
| outcome unknown | our timeout, a connection reset after the request was written | never sent again on a guess. Proof first (`readBack`): the echo of this DM to this contact → `done`; else the adapter's `reconcile`: found → `done`, absent → the retryable path, cannot tell → `dead` (`outcome_unknown`), run `needs_attention`. An echo that arrives later still settles the dead row and resumes its run (the matcher, below) |

A non-blocking row (a public reply) and a reprompt are side effects, not steps: their verdict is recorded on
the row and never moves or stops the run. Every planned row is keyed `run:{run}:step:{step}:attempt:{n}`
(reprompts `run:…:reprompt:{n}`), unique, so a re-planned step finds its own row and never inserts a second.
Internal rows (`http.webhook`) have no read-back: they are at-least-once and carry the key as
`X-Blotato-Idempotency-Key`, for the receiver to deduplicate.

## What happens when things go wrong

| Situation | Outcome |
|---|---|
| Worker dies **before** the call (row still `queued`) | lease expires, another worker claims and sends it. Nothing lost, nothing duplicated. |
| Worker dies **after** the call, before the verdict (row `sending`) | no worker re-claims a `sending` row. The sweep takes its token and looks for proof once, as for a timeout: a DM's echo or the adapter's `reconcile` found it → `done`; absent → back to `queued`; cannot tell → `dead`, run `needs_attention`. Never resent blindly. |
| The call times out, or the connection drops mid-call | the same, at once and by the sender itself: proof → `done`, proof of absence → an ordinary retry, neither → `dead`. A connection that was never made is an ordinary retry. |
| Worker is alive but slow | its lease renewals keep the rows; nothing else touches them. |
| Worker stalls longer than the lease without renewing | another claim bumps the token; every write of the stalled worker matches zero rows and is reported as *lost*; the new owner's verdict stands. |
| Run cancelled while a row is leased | cancel bumps the token too, so the sender's verdict is lost and the row stays `cancelled`. |
| Counters drift | an empty phase B recounts the account; the sweep recounts accounts stuck at zero. |
| Postgres drops a connection (failover, restart) | logged as a warning, never a crash; a transaction on it rolls back and its rows are claimed again when their leases end; the pool and LISTEN reconnect. |

Duplicates therefore need two failures at once: a crash mid-call *and* a platform
that cannot answer whether the message went out — and even then the row goes to a
human, not back to the platform.

## The stuck-run sweep (`worker/sweep.ts`, once a minute)

- runs in `awaiting_action` with no live outbox row and no job, and runs in `waiting`
  with no pending job → `scheduleAdvance(run, now())` (restores the invariant "a waiting run has exactly
  one pending advance job");
- `sending` rows whose lease ran out → reconcile as above;
- `account_queues` rows at zero that still have claimable rows → recount.

It should never find anything; every hit is logged as an error. The sweep runs where `jobs` is served (the
Procfile `advancer`), so its read-back runs there too: harmless while the platform's `reconcile` answers
without a call, but a real read-back would move this step to the sender.

Separately, every worker frees **batch slots pinned by a crashed worker** every 5 s: `in_flight` is lowered to
the number of workers with a live lease on the key's rows, and the release is logged as a warning. A crashed
worker's account is therefore served at full speed again seconds after its leases run out, even while busy.

## Scaling and knobs

- More throughput: more `advancer` and `sender` processes (Procfile; `WORKER_QUEUES` picks a process's queues).
  Fairness between accounts is a property of phase A, not of the number of workers. One account's queue is
  served in at most two batches at a time, so more workers add throughput across accounts, not within one.
- Sizing a sender: a process holds up to `OUTBOX_BATCHES_AT_ONCE` platform calls per action class, so one sender
  covers about that many ÷ (seconds per call) sends a second per class; one advancer process carried a 50
  comments/s burst on one account in the load runs of design.md.

## Where to read next

`worker/worker.ts` (the queue → role map) → `worker/loop.ts` (the mechanics)
→ `db/queues.ts` (claims, leases, tokens, counters) → `worker/jobs.ts`
→ `matcher/matcher.ts` / `advancer/advancer.ts` → `sender/sender.ts`
→ `sender/verdict.ts` → `worker/sweep.ts`.
