# Blotato Automations: Backend Design

## 1. Summary & key decisions

A customer sets up "when someone comments *pricing* on my post, reply publicly, DM them asking for their email, wait for the answer, then DM the link". This document designs the backend that runs such automations for every Blotato customer: reliably (no lost or doubled messages), fairly (one viral post does not slow down everyone else) and within Instagram's rules. A reference implementation ([README](README.md)) runs the example end to end.

- **A run is a state machine in Postgres, driven by a job table** claimed with `FOR UPDATE SKIP LOCKED`, not Temporal, Step Functions or a message broker. The run's state, the message to send and the next job commit in one transaction, so idempotency, deduplication and "one run per user" are ordinary constraints.
- **Automations are data**: a typed JSON definition (trigger, conditions, steps), validated at publish and versioned. A running run keeps its version.
- **Planning and sending are separate.** *Advancers* decide the next step and write it to the *outbox* (a table of messages to send); *senders* make the platform calls. A throttled platform never holds up matching or planning.
- **The contact (account × platform user) is the unit of serialisation**: matching and planning for one person run under that row's lock.
- **Every side effect has a unique key** (`run:step:attempt`), and "one private reply per comment" is a unique index. A call whose outcome is unknown (a timeout, a worker dead mid-call) is never repeated on a guess: a DM is settled by its own echo webhook, the proof that it went out, and without proof the row goes to a human.
- **Fairness by account.** Every claim first picks the account served longest ago, then a small batch of its rows, so a viral account gets one turn per rotation like everyone else.

**Terms used below.** A *contact* is one platform user on one customer account. A *run* is one execution of an automation for one trigger event; its *step rows* are its timeline. An *outbox row* is one planned call to the platform. A *job* is "match this event" or "advance this run", due at a time; a waiting run's job is its timer. *Advancers* plan, *senders* call the platform. A worker *leases* a row for a while and takes its *fencing token* (the row's `attempts` counter): a write whose token no longer matches comes from a worker that lost the row, and changes nothing. On Instagram, a *private reply* is the one DM an account may send in answer to a comment, and a standard DM needs the *24-hour window* that the user's own last message opens.

## 2. Decisions and the alternatives I rejected

The assignment leaves two things open: where a person's place in a funnel is kept, and how general an automation can be. Four assumptions decided the answers: Blotato is a small team that already runs Postgres; a run waits for days, and one viral post starts thousands of them at once; the platform is slow, rate-limited and takes no idempotency key; and a mistake (a DM sent twice, or to someone who opted out) is seen by our customer's audience, not by us.

### Where a person's place is kept: a stored run, not a reconciler and not choreography

Every workable design for this task needs the same three things: a record of the intent to send, written before the platform is called; one point that puts a person's events in order; and a timer that survives a restart. The designs differ in whether a person's place in the funnel is stored, and in whether those three things sit in one place.

| Option | Where the person's place is | Verdict |
|---|---|---|
| **A stored run, moved by one engine** | A `runs` row: a status and a current step | Chosen. |
| A reconciler over facts | Nowhere: worked out from the events received and the messages sent | Closest; rejected because every deploy decides the past again. |
| Choreography of services | In the service that holds the waits | Rejected: the same engine, with network hops between its parts. |

**The stored run.** Each person in a funnel has a run. One engine moves it: under the lock on the person's contact row it writes the step's outcome, the message to send (an outbox row) and the next timer (a job) in one transaction. Senders are separate workers that only call the platform. What is stored is where the person is and which run took each inbound message. The rest is worked out again from the rows on every advance: a job carries no intent, an open wait is rebuilt from its step rows, and a step finds the outbox row it already wrote.

**A reconciler** stores no position. In its strongest form it keeps the inbound events, an enrolment row (contact, automation, trigger event, pinned version) and an intent row for each call, with the same "sending" and "outcome unknown" states as the outbox. A pure function of one person's history says which messages are due; it runs under the same contact lock, and each enrolment has one wake-up time. It needs no run status, no current step and no step rows, and it keeps the outbox, the lock and the fair claim. The chosen design is already half of this. The difference is what a change can reach. A pinned version protects a person from an edited definition but not from new engine code: after a deploy the function is applied to their whole history, and a changed rule can decide that a message sent last week was never due, or that one never sent is due now. A stored position limits a change to the steps not yet taken. It also makes "who is waiting" and "which runs need a person" an indexed column, not a computation over every history.

**Choreography** has no engine: services react to events and emit events. In its strongest form the bus is keyed by contact, so one person's events and timeouts arrive in order; a process manager holds the waits; a gateway owns the calls to the platform. That process manager holds the position, the waits and the reprompt counts: it is this engine as one service among several. What the split adds is a network hop between deciding and recording the intent to send, so each hop needs its own outbox. And the bus does not give what the engine needs most. A log partitioned by contact hands out each partition in arrival order, while picking the account served longest ago and pausing one account until its rate limit resets both need a table that can be queried by account. A 48-hour timer has to live in the process manager's own store. Choreography fits several teams that each own a platform; this is one small team with one database.

**Why the stored run.** In one Postgres database the decision, the intent to send and the timer are one commit, and fairness by account is a query over a table. Choreography rebuilds each of these across a bus. The reconciler keeps them and loses the limit on what a deploy can change.

**What it costs.**

- **Stored state can disagree with itself.** A run, its step rows, its outbox rows, its job and the account's counters must agree, and a waiting run with no job would wait forever. The design pays with invariants and a sweep that looks for such runs every minute. A reconciler has less to keep in agreement: one wake-up time per enrolment.
- **New engine code reads rows written by the old one.** A run pins its definition, but nothing records which version of the engine wrote a step row, and during a deploy old and new workers handle the same runs. A change to how a step is planned has to stay compatible with rows already written. Today that is a rule for whoever makes the change, with no check behind it.
- **An edit does not reach people who are already waiting.** A run keeps the version it started with (§4).
- **"Never twice" means "never on a guess".** A 5xx answer is retried, customer webhooks are at-least-once, and with no read-back from the platform a send that finds no proof waits for a person (§6).
- **The scheduler is code to own, on one Postgres.** §8 says where it reaches a limit first.
- **It is more than the example needs**: ten tables and two worker roles for four steps.

### How general: the example and its neighbours, not a workflow language

| Option | Verdict |
|---|---|
| Fixed templates with customer parameters (keyword, texts, link) | Too little: every new shape is new code. Kept as the editor's presets. |
| **Typed JSON: a trigger, conditions, and steps from a fixed registry** | Chosen. |
| A workflow language: loops, expressions, customer code | Too much, for now. |

The example needs four step types: a public reply, a DM, a wait for a message and an end. I stopped one step past that. The scenarios next to the example (a keyword DM that sends a lead magnet, a follow-up when nobody answers, a lead pushed to a CRM; the table in §4) differ from it in shape, not only in text. So the registry also has a branch, a delay, a wait for the first or for all of several conditions, a webhook and variables. Each is one case of a pure `plan()` function.

I did not go further. There are no loops, no expression language and no customer code. A step may only point to a later step, and the one repeat, the reprompt of a wait, has a maximum. The reason is in the engine more than in the language: a step runs at most once in a run, and the engine relies on that. A step visited a second time would find its own finished row and be skipped, so a loop would need a count of visits in every key. Forward-only steps also mean the most messages an automation can send one person can be read off its definition. And the text comes from strangers and runs on shared workers: customer regexes go through RE2, and a definition's size is bounded.

What this costs: "ask again" beyond the reprompt, or "back to the menu", has to be written out as repeated steps. Conditions are six operators (`all`, `any`, `not`, `eq`, `contains`, `matches`). An email is matched by a regex the customer writes, not by a built-in "email" type.

## 3. Architecture

![Architecture: the web process, Postgres, advancer and sender processes](docs/diagrams/architecture.png)

Beside the hot path, every worker runs the stuck-run sweep (a run in `awaiting_action` or `waiting` with no live job or outbox row is alerted on and re-enqueued), and the API serves definitions, run timelines and manual retry and cancel.

Ingress does no contact lookup and takes no contact lock: the only row it shares with the workers is the account's queue counter. The matcher is a job run by the advancer workers. Advancers and senders are separate process types, so a slow or throttled platform never stalls matching and planning for other contacts. Adapters wrap Blotato's existing send services and classify errors by the platform's own codes, never by HTTP status alone, and a call that got no answer as "outcome unknown".

### End-to-end sequence (example automation)

![End-to-end sequence of the example automation](docs/diagrams/sequence.png)

## 4. Automation model

A definition is **trigger + conditions + a DAG of typed steps**, validated strictly at publish (a misspelled key is refused, never dropped). It is not a program: every reference points to a later step, so the only loop is the bounded reprompt of `wait.message`. Templates are `{{ path | filter }}` over a whitelist of pure filters; conditions are a JSON predicate tree (`all/any/not`, `eq/contains/matches`).

The example funnel, exactly as `POST /automations` takes it (a test parses this block, so it cannot drift from the code):

```json
{
  "client_id": "client_123",
  "social_account_id": "acc_123",
  "name": "Pricing DM funnel",
  "definition": {
    "trigger": { "type": "ig.comment.created", "filters": { "contains": ["event.text", "pricing"] } },
    "policy": { "conflict": "ignore_if_active", "cooldown_secs": 86400, "exclusive": true, "match_mode": "first" },
    "steps": [
      { "id": "s1", "type": "comment.reply", "text": "Sent you a DM!", "max_age_secs": 900 },
      { "id": "s2", "type": "dm.send", "text": "Hey {{ user.username }} — what's your email address?" },
      { "id": "s3", "type": "wait.message",
        "extract": { "var": "email", "pattern": "([\\w.+-]+@[\\w-]+\\.[\\w.]+)" },
        "on_no_match": { "reprompt": "Could you send just your email?", "max": 2, "after_max": "end" },
        "timeout_secs": 172800, "on_timeout": "end" },
      { "id": "s4", "type": "dm.send", "text": "Thanks, {{ vars.email }}! Here's the link: https://blotato.com/pricing" }
    ]
  }
}
```

What the example relies on:

- **The public reply does not hold up the funnel.** `comment.reply` is queued and the run moves on at once, so a rate-limited reply class never delays the private reply. A reply still queued after `max_age_secs` is dropped as `stale`: a public reply hours late is worse than none.
- **`dm.send` picks its mode.** In a comment context the first DM is the comment's one private reply; later DMs are standard DMs, and one without an open window is refused before any call.
- **`extract` stores the answer twice**: in the run's `vars`, and on the contact unless `save_to_contact` is false.
- **`policy` decides across automations**: matching automations are tried by priority, `match_mode: first` stops at the first one that starts a run, and `exclusive` skips a contact who had an active run of another automation before this event (two exclusive automations that both match one event with `match_mode: all` both start).

The full reference is [docs/dsl.md](docs/dsl.md).

### Registries, safety, versioning

- **Triggers**: `ig.comment.created`, `ig.message.received`.
- **Steps**: `comment.reply`, `dm.send`, `wait.message`, `wait.delay`, `wait.any` / `wait.all` (several conditions — message, comment, timer — first-wins or join), `branch`, `set_vars`, `http.webhook`, `end`. A step's `plan()` *describes* its side effect as an outbox row and never calls a platform, so it is idempotent by construction and testable without a network.
- **Customer-supplied values**: regexes are compiled with RE2 (linear time) and capped in length; a definition's size is bounded; `http.webhook` URLs must be https to a public address, checked at publish and again at send.
- **Versioning**: publishing creates an immutable version; a run keeps the version it started with. Migrating a waiting run is unsupported: "did this user already get step 2?" has no general answer after the steps change.

### Other scenarios on the same model

How general the model is, shown by what each neighbouring scenario would cost:

| Scenario | Trigger → steps | New work |
|---|---|---|
| Keyword DM "guide" → lead magnet + CRM | `ig.message.received` → `dm.send`, `wait.message` (email), `http.webhook` | None |
| Story mention → thank-you DM | `ig.story.mention` → `dm.send` (the mention opens the window) | The trigger |
| TikTok comment → public reply | `tiktok.comment.created` → `comment.reply` | A TikTok adapter (no private reply there) |
| Follow-up if no reply in 24 h | `wait.message` (timeout 24 h) → `comment.reply` on the original comment, or `end` | None, but no window is open, so a DM would be refused |
| Welcome DM to a new follower | — | Not deliverable on Instagram: no follower event and no open window |

## 5. Data model

Blotato already has clients, connected accounts with tokens, posts, an inbox, the platforms' webhook receiver and their API clients; the engine references them by id and redefines none of them. It adds **ten tables**. Every uniqueness guarantee is a constraint or an index, not code.

| Table | A row is | The guarantee it carries |
|---|---|---|
| `automations` | A customer's automation on one account: status, priority, current version | — |
| `automation_versions` | One published definition, immutable | Unique (automation, version number); a run pins one |
| `inbound_events` | One stored webhook event | **Unique (platform, account, kind, event id)**: the dedup |
| `contacts` | One platform user on one account: the time of their last message (it opens the 24-hour window), `opted_out` | Unique (account, platform, user id). Its row lock serialises everything about one person |
| `contact_fields` | One answer a contact gave (the email) | Primary key (contact, key): a newer answer replaces the value |
| `runs` | One execution of a version for one trigger event: status, current step, `vars` | **Unique (automation, trigger event: account, kind and platform id)**: one run per event. **Unique (contact, automation) while active**: one active run per person and automation |
| `run_steps` | The timeline: one row per step attempt, one per condition of a wait | The rows in `waiting` *are* the open waits; there is no separate table |
| `outbox_actions` | One planned side effect: payload, status, lease, `attempts` (the fencing token) | **Unique idempotency key** (`run:step:attempt`). **Unique (account, comment) for private replies**. `dead` rows are the dead letters |
| `jobs` | "Match event E" or "advance run R", due at `run_at` | One unleased advance per run. **The timer is this job**: a waiting run's job is due at its deadline, so there is no timer sweeper |
| `account_queues` | One account's state in one queue: pending count, next due time, batches in flight, last served, pauses | Indexed by (queue, next due time) where work is pending: a claim reads only the accounts with work due now |

Column lists are in `migrations/`, and [OVERVIEW.md](OVERVIEW.md) has the entity diagram.

**Dedup.** The dedup key is the platform's own id of the comment or message, per account and kind; the event's time is not part of it, so a redelivery is dropped whatever time it carries. Old events are deleted by age (retention, not built); partitioning the table by month is the step to take when that delete gets expensive.

**Contact identity.** A contact is (account, platform, platform user id), upserted by the matcher. The same id arrives on comments, DMs and in the private-reply response, so a commenter and their later DM land on one row with no merge logic. The sender compares the private-reply recipient with the contact and counts mismatches.

**Leads.** The email is what the customer built the funnel for, so it is stored on the contact, not only on the run, in the transaction that completes the wait: a lead exists exactly when the run has moved past the wait (`GET /accounts/:id/leads`).

**One message, one consumer.** Under the contact lock, an inbound message is offered first to the contact's waiting runs (newest first), then to a reprompt, and only then to triggers ([docs/worker.md](docs/worker.md#how-an-event-finds-its-run-matchermatcherts)).

## 6. Execution model

### Run state machine

![Run lifecycle: the states of a run and what moves it between them](docs/diagrams/run-states.png)

A reprompt is queued from `waiting` and leaves the run waiting. Any active state can be cancelled; `running`, `waiting` and `awaiting_action` pause on a token error and resume to the state they were paused from; a dead step action or a step bug sends it to `needs_attention`, and a retry back to `awaiting_action`.

**Lock order: the contact row → `runs` → `run_steps` → outbox, jobs and counters.** No transaction locks two contacts. The two account-wide transactions (re-auth resume, the needs-human pause) take the account row first. Claims lock no contact and never wait (`SKIP LOCKED`).

### Claiming work: fair by account

Every worker claims the same way, in one short transaction. **Phase A** picks the least-recently-served account with due work in this queue that is not paused and has a free batch slot. **Phase B** leases a small batch of that account's rows and takes their *fencing token*: the row's `attempts`, which every later write must match.

```sql
UPDATE account_queues q SET last_served_at = now(), in_flight = in_flight + 1
WHERE (q.queue_key, q.queue) = (
  SELECT queue_key, queue FROM account_queues
  WHERE queue = $queue AND pending_count > 0 AND next_due_at <= now()
    AND (paused_until IS NULL OR paused_until < now()) AND NOT awaiting_reauth
    AND in_flight < $max_batches
  ORDER BY last_served_at LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING q.queue_key;
```

A viral account with 50k queued rows is served once per rotation like every other account, and at most two of its batches run at once. A process keeps several batches in flight (two of jobs, eight per outbox queue), because a sender spends its time waiting for the platform. The counters are approximate and self-correcting, and NOTIFY wakes idle workers with a 1 s poll as the fallback. [docs/worker.md](docs/worker.md) walks through the loop, the counters and every crash case.

### Advance loop (one job = "advance run R")

1. Lock the contact, then the run. A terminal run is left alone; a run whose cancel was requested is finalised; `needs_attention` and `paused_account` runs wait for a human or a re-auth.
2. **A waiting run is re-derived from its step rows**, never from the job: the job carries no intent, so a late or duplicate job is harmless.
3. **`plan()` steps** until the run blocks: an action becomes an outbox row (the step finds its own row on a re-plan and never inserts a second), a wait becomes `waiting` step rows, anything else moves on. A private reply that another run already holds fails `already_replied` at plan time.
4. **A waiting run always has one unleased advance job, at its next deadline** (a unique index; a job being run is leased and outside it). Every path that schedules an advance uses one upsert that only ever moves the job earlier.

### Sender loop

1. Claim a batch. Right before the call the row is marked `sending`, fenced by its token: `sending` means exactly "a call is in progress".
2. **Policy before the call**: a standard DM needs an open 24-hour window, a private reply goes out within 7 days of its comment, an opted-out user gets nothing, a public reply older than its max age is dropped. Each is a terminal verdict without a call.
3. Call the adapter, then record the verdict, the counters and the run's next advance **in one transaction**.
4. **Rate limits** pause the account's action class until the platform's stated reset and stop the batch. A viral account's DMs wait for the reset instead of failing.

### Idempotency for every side effect

Every write to a claimed row carries its fencing token (bumped by every claim and by a cancel), so a worker that lost its row writes nothing. The platform accepts no idempotency key, so the dangerous case is a call that may have been delivered and got no answer. There are two ways into it, and one way out:

- **A worker dies mid-call**: the row stays `sending`, which no worker ever claims; the minute sweep takes it.
- **The call times out, or the connection drops after the request was written**: the adapter reports "outcome unknown" (a connection that was never made is an ordinary retry).

Either way the engine looks for proof before anything else. **A DM is proven sent by its own echo**: the platform echoes every message the account sends, so an echo of the row's text to the row's contact settles the row as done, whenever it arrives. Then the adapter is asked (found → done, absent → an ordinary retry, cannot tell → dead, for a human). Never a resend on a guess.

What this leaves: the reference implementation cannot read back from the platform yet, so a DM whose echo never comes and a public reply of unknown outcome go to a human. A 5xx answer is treated as "not done" and retried; that is the platform's contract as I understand it, not something I verified. Internal actions (`http.webhook`) are at-least-once and carry the key as a header.

### Cancellation and edits mid-run

A cancel marks the run and schedules its advance now, so a waiting run is finalised at once; queued rows are cancelled, a call in progress completes. `policy.conflict: restart` finalises the old run in the matcher's transaction before starting the new one. Disabling an automation stops new runs and lets waiting ones finish: a user who replies still gets the link.

Two things take a contact away from the bot:

- **Human takeover.** A reply from Blotato's inbox arrives as an echo the engine did not send, and it cancels every active run of the contact, under the contact lock, so a bot never talks over a person. An echo is the engine's own when a DM row of the contact recorded its message id, when one is still mid-call, or when it proves a row of unknown outcome. So a person who replies during a bot's call does not take over; the next echo does.
- **Opt-out.** `contacts.opted_out` is a flag the product sets. For an opted-out contact the sender refuses every DM and the matcher starts and continues nothing, so there is no public "Sent you a DM!" for a DM that will not be sent.

## 7. Concurrency

| Situation | Mechanism |
|---|---|
| Two comments from one user arrive together | Both matchers lock the contact row; the second sees the first's run; the active-run unique index is the backstop |
| A webhook is redelivered or replayed | `ON CONFLICT DO NOTHING` on the dedup key; behind it, one run per trigger event |
| The DM arrives before the run reaches its wait | It is stored; the wait takes it when it opens |
| The DM arrives at the timeout instant | Matcher and advancer both decide under the contact lock on the same step row; whoever is first wins, the other sees it |
| Two conditions of one `wait.any` are met | The first consumption closes the wait; a later event cannot answer it |
| The user replies twice | The first reply is consumed; the second is free for another wait or trigger |
| Two automations match one comment | `match_mode: first` by priority; with `all`, the second private reply fails `already_replied` on the unique index |
| Our own reply or DM echo arrives as a webhook | Our comments are dropped; an echo of our own DM changes nothing, or proves a send of unknown outcome |
| A person replies from the inbox while a DM is queued | The takeover's cancel takes the row's token; a sender that already leased it writes nothing |
| A worker crashes mid-step | Its leases expire into the claim; the step finds its own outbox row; a `sending` row is settled by proof first |
| A worker stalls past its lease | Another worker takes the row and the token; every late write of the stalled worker matches nothing |

## 8. Scalability & performance

### Latency budget (comment → public reply, from webhook receipt)

The engine's own share is the ack (target under 50 ms p50, 200 ms p99) and three hops of 10–100 ms each: matcher, advancer, sender, each woken by NOTIFY (1 s worst case on the poll fallback). The platform call adds 0.3–2 s, which gives ~0.5–2.5 s p50 and under 5 s p95. The platform's own delivery delay (~1–5 s) comes before receipt and is not ours to shorten.

### Measured

`scripts/load.ts` runs the Procfile's processes separately (web, one advancer, one sender): a burst on one account for 60 s while a second account gets one comment every 2 s. One laptop (M1 Pro, Postgres 14, the load generator on the same machine) and a fake platform, so this is an indication of the engine's own limits, not a benchmark. Times are comment stored → private reply recorded.

| Run | Quiet account, p50 alone → during the burst | Busy account, p50 / p95 | Webhook ack, p50 / p99 |
|---|---|---|---|
| 50 comments/s, platform call 0 ms | 53 → 40 ms | 58 ms / 410 ms | 2.9 ms / 93 ms |
| The same, with 25,000 accounts that hold only a timer | 94 → 75 ms | 100 ms / 1.7 s | 3.1 ms / 134 ms |
| 5 comments/s, platform call 300 ms | 349 → 586 ms | 689 ms / 1.0 s | 5.9 ms / 42 ms |
| 50 comments/s, platform call 300 ms | 370 → 549 ms | 44 s / 77 s | 3.1 ms / 178 ms |

What the runs show (the numbers move between repeats, so read them as orders of magnitude):

- **The latency and fairness targets hold in the Procfile topology** for a viral burst of 50 comments/s, as long as the platform keeps up: the busy account answers within a second at p95, and the quiet one is not slowed by it.
- **One account's ceiling is the engine's, by design, when the platform is slow.** Two batches per account and class is about 5.5 private replies a second at 300 ms a call (the last row: the busy account falls behind, the quiet one does not). Instagram's own hourly caps are far below that, so the cap decides a viral post; but it is a constant in the code, not a law.
- **Two changes these measurements forced.** A process used to make one platform call at a time: at 300 ms a call and 5 comments/s the busy account was 28 s behind at p50, and is now at 0.7 s. And the account pick used to read every account with a pending timer before reaching one that was due: 25,000 index entries per claim, now 20.
- **The ack target (200 ms p99) mostly holds, and I cannot yet say always.** p99 was under 200 ms in the runs above, but one of three repeats of the first row had a stall of a few seconds (193 of 3,030 acks over 200 ms, p99 1.2 s). No statement of the engine ran longer than 150 ms in a run sampled for it. The cause is not found; it is the first thing to investigate.

### Backpressure and what scales first

A public reply older than its max age is shed and counted, so the product can show "replied to 212 of 4,120 comments". Private replies are kept until their window closes, 7 days after the comment, and matching is never shed.

- **A known limit**: every transaction that makes work due issues a `NOTIFY`, and Postgres serialises the commits of notifying transactions (fix: notify only when a queue goes from idle to due).
- **First to hurt**: the viral account's `account_queues` rows (~600 updates/s at 3k comments/min). The counters are approximate by design; lower fillfactor, then Redis.
- **10×** (≈250k accounts, 5k events/s): hash-partition `jobs` and `outbox_actions` by account, counters in Redis, read replicas for timelines; no model change. **100×**: a partitioned log for ingestion, Postgres sharded by client, Temporal running the same per-run advance step (`advanceRun`); definitions, registries and adapters survive unchanged.

## 9. Reliability & operations

### Failure modes not already covered above

| Cause | Handling | User-visible effect |
|---|---|---|
| Ingress down or Postgres failover (30–60 s) | The platform retries its webhooks; a lost connection is logged, never a crash; the pool and LISTEN reconnect, and leases expire into the claim | Delay; loss only beyond the platform's retry window |
| Platform outage | Backoff, then `failed` after 30 min; a platform-wide circuit breaker is planned | Timeline shows "retrying" |
| Rate-limited account | Class paused until the stated reset | Public replies shed after their max age; DMs delayed |
| Token expired | Account paused, resumed on re-auth; telling the customer to reconnect is the product's, whose send service sees the same token error | "Reconnect Instagram" |
| A definition DMs the wrong people | Disable (stops new runs) and cancel runs; a kill switch that also cancels queued rows is planned | — |

### Operating it

- **Observability.** The per-run timeline (step rows and outbox rows with attempts, error class and the platform's object id) is also the support tool. Alerts: ack latency, comment-to-first-action latency, queue age per account (the fairness SLO), failures by class, paused accounts, dead rows and `needs_attention` runs, stuck-run sweep hits.
- **Dead actions.** A dead action puts its run in `needs_attention`; the outbox row with its error is the record, and a retry allocates the next attempt. Such a run still counts as active, so with the default policy its contact starts no new run until it is retried or cancelled: one call retries every dead action of an account (`POST /accounts/:id/retry-dead`), which is what an unmapped platform error on a viral post needs.
- **Deploys.** Workers are stateless: a deploy stops claiming, finishes in-flight batches and exits; expired leases cover hard kills.
- **Security and personal data.** The engine's API sits behind Blotato's authenticated API: `client_id` comes from the session and scopes every query (the reference implementation's routes are unauthenticated); Blotato's receiver checks the platform's webhook signatures before an event reaches the engine. Retention per table: raw events 90 days, finished runs archived after 30, deletion by contact for the platform's data-deletion callback; the retention jobs are not built.
- **Tests, as built.** A fake platform with fault injection (rate limits, 5xx, token errors, a crash before and after the call, a stalled worker), time moved in the data rather than slept, five levels from pure units to real workers on real LISTEN/NOTIFY (`test/`).
