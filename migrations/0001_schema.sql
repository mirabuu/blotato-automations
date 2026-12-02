-- Automation engine schema: ten tables of our own plus a stand-in for Blotato's existing
-- social_accounts table so the prototype runs standalone. Ids are ULIDs stored as text.

-- ---------------------------------------------------------------------------
-- Stand-in for an existing Blotato table (not part of the engine's schema).
-- ---------------------------------------------------------------------------
create table if not exists social_accounts (
  id            text primary key,
  client_id     text not null,
  platform      text not null,
  platform_user_id text not null,          -- the account's own id on the platform
  access_token  text,
  created_at    timestamptz not null default now()
);

-- ---------------------------------------------------------------------------
-- 1. automations — one row per customer automation.
-- ---------------------------------------------------------------------------
create table if not exists automations (
  id                 text primary key,
  client_id          text not null,
  social_account_id  text references social_accounts(id),  -- null = every account of client_id
  name               text not null,
  status             text not null,                        -- active | disabled
  current_version_id text,
  priority           int  not null default 100,
  created_at         timestamptz not null default now()
);
-- The matcher's automation lookup: social_account_id = $acct OR (client_id = $client AND social_account_id IS NULL)
create index if not exists automations_active_by_account
  on automations (social_account_id) where status = 'active';
create index if not exists automations_active_client_wide
  on automations (client_id) where status = 'active' and social_account_id is null;

-- ---------------------------------------------------------------------------
-- 2. automation_versions — immutable snapshots; a run pins one.
-- ---------------------------------------------------------------------------
create table if not exists automation_versions (
  id            text primary key,
  automation_id text not null references automations(id),
  version_no    int  not null,
  definition    jsonb not null,
  created_at    timestamptz not null default now(),
  unique (automation_id, version_no)
);

-- ---------------------------------------------------------------------------
-- 3. inbound_events — raw log of everything that comes in. A redelivery hits the
--    unique key and is dropped, whatever time the platform puts on it.
-- ---------------------------------------------------------------------------
create table if not exists inbound_events (
  id                 text primary key,
  platform           text not null,            -- 'instagram', …
  social_account_id  text not null,            -- part of the dedup key: not null, since a unique key never matches nulls
  platform_event_id  text not null,
  kind               text not null,            -- comment.created | message.received | message.echo
  contact_id         text,                     -- filled by the matcher
  platform_ts        timestamptz not null,     -- the platform's time of the event: the reply boundary compares it
  payload            jsonb not null,
  received_at        timestamptz not null default now(),
  consumed_by_run_id text,
  unique (platform, social_account_id, kind, platform_event_id)
);
create index if not exists inbound_events_contact
  on inbound_events (contact_id, platform_ts);

-- ---------------------------------------------------------------------------
-- 4. contacts — one platform user × one of our accounts. The row lock
--    for everything that happens with this contact.
-- ---------------------------------------------------------------------------
create table if not exists contacts (
  id                text primary key,
  social_account_id text not null references social_accounts(id),
  platform          text not null,
  platform_user_id  text not null,
  username          text,
  last_inbound_at   timestamptz,               -- platform ts of the last user *message* (opens the 24h window)
  opted_out         boolean not null default false,
  created_at        timestamptz not null default now(),
  unique (social_account_id, platform, platform_user_id)
);

-- ---------------------------------------------------------------------------
-- 5. contact_fields — what a contact told us. The email a funnel collects is
--    stored on the contact, so it outlives the run that asked for it (runs are
--    archived, a lead is not). One value per key: a newer answer replaces it,
--    and the run's timeline keeps the old one. Deleted with the contact (the platform's
--    data-deletion callback). source_run_id is not a foreign key: the run may
--    be archived before the lead goes.
-- ---------------------------------------------------------------------------
create table if not exists contact_fields (
  contact_id        text not null references contacts(id) on delete cascade,
  social_account_id text not null references social_accounts(id),
  key               text not null,
  value             text not null,
  source_run_id     text not null,
  updated_at        timestamptz not null default now(),
  primary key (contact_id, key)
);
-- the Leads list of an account, newest first
create index if not exists contact_fields_by_account on contact_fields (social_account_id, updated_at desc);

-- ---------------------------------------------------------------------------
-- 6. runs — one instance of an automation for one trigger event.
-- ---------------------------------------------------------------------------
create table if not exists runs (
  id                    text primary key,
  automation_id         text not null references automations(id),
  automation_version_id text not null references automation_versions(id),
  social_account_id     text not null,
  contact_id            text not null references contacts(id),  -- the lock scope: everything about one person
  trigger_event_id      text not null,
  trigger_event_key     text not null,         -- {social_account_id}:{kind}:{platform_event_id}
  status                text not null,         -- running | awaiting_action | waiting | paused_account | needs_attention | completed | failed | cancelled
  paused_from           text,
  current_step_id       text not null,
  vars                  jsonb not null default '{}'::jsonb,
  cancel_requested      boolean not null default false,
  started_at            timestamptz not null default now(),
  finished_at           timestamptz,
  error                 jsonb
);
-- one run per trigger event: the backstop behind the dedup key
create unique index if not exists runs_one_per_trigger on runs (automation_id, trigger_event_key);
-- one active run per (contact, automation); "active" = these five statuses
create unique index if not exists runs_one_active_per_contact on runs (contact_id, automation_id)
  where status in ('running', 'awaiting_action', 'waiting', 'paused_account', 'needs_attention');
-- the re-auth pause and resume: every active run of one account
create index if not exists runs_active_by_account on runs (social_account_id)
  where status in ('running', 'awaiting_action', 'waiting', 'paused_account');
-- everything about one contact's runs: open waits, cancels, takeover, whose message an echo was
create index if not exists runs_by_contact on runs (contact_id, started_at desc);

-- ---------------------------------------------------------------------------
-- 7. run_steps — step execution records. Rows in status 'waiting' ARE the open
--    waits (one row per condition for wait.any / wait.all).
-- ---------------------------------------------------------------------------
create table if not exists run_steps (
  id           text primary key,
  run_id       text not null references runs(id),
  step_id      text not null,                   -- s3, or s3.00.message / s3.01.comment (s3.{NN}.{kind}) for multi-condition waits
  attempt      int  not null default 1,
  status       text not null,                   -- running | waiting | done | expired | cancelled | failed
  input        jsonb,
  output       jsonb,
  error_class  text,
  started_at   timestamptz not null default now(),
  finished_at  timestamptz
);
create index if not exists run_steps_timeline on run_steps (run_id, started_at);
create index if not exists run_steps_waiting on run_steps (run_id) where status = 'waiting';

-- ---------------------------------------------------------------------------
-- 8. outbox_actions — planned side effects. The advancer writes, the sender
--    executes; nothing calls a platform except the sender.
-- ---------------------------------------------------------------------------
create table if not exists outbox_actions (
  id                text primary key,
  run_id            text not null references runs(id),
  step_id           text not null,
  attempt           int  not null default 1,
  social_account_id text,                      -- null for action_class = internal
  queue_key         text not null,
  action_type       text not null,             -- comment.reply | dm.send | dm.private_reply | http.webhook | …
  target_key        text,                      -- comment id for a private reply, null otherwise
  action_class      text not null,             -- comment_reply | dm | internal
  payload           jsonb not null,
  idempotency_key   text not null unique,      -- run:{run}:step:{step}:attempt:{n}
  status            text not null default 'queued',  -- queued | sending | done | failed | dead | cancelled
  next_attempt_at   timestamptz not null default now(),
  attempts          int  not null default 0,
  lease_owner       text,
  lease_until       timestamptz,
  platform_result   jsonb,
  error_class       text,
  error_detail      jsonb,
  finished_at       timestamptz,               -- set with the terminal status (a verdict or a cancel)
  created_at        timestamptz not null default now(),
  -- When the row's current run of retryable failures began: the retry budget is time since then, not a count of
  -- claims. Cleared when the row is requeued for a fresh start (re-auth, read-back found it absent).
  retrying_since    timestamptz
);
create index if not exists outbox_claim
  on outbox_actions (queue_key, action_class, next_attempt_at) where status in ('queued', 'sending');
-- "one private reply per comment" as an index, not a table
create unique index if not exists outbox_one_private_reply_per_comment
  on outbox_actions (social_account_id, action_type, target_key)
  where action_type = 'dm.private_reply' and status <> 'cancelled';
create index if not exists outbox_by_run_step on outbox_actions (run_id, step_id);

-- ---------------------------------------------------------------------------
-- 9. jobs — "match this event" / "advance this run". run_at is now for an
--    advance due now and the wait's deadline otherwise: the timer is a job.
-- ---------------------------------------------------------------------------
create table if not exists jobs (
  id          text primary key,
  kind        text not null,                   -- match | advance
  queue_key   text not null,
  run_id      text,
  event_id    text,
  run_at      timestamptz not null default now(),
  attempts    int not null default 0,
  lease_owner text,
  lease_until timestamptz
);
create index if not exists jobs_claim on jobs (queue_key, run_at);
-- deleteRunJobs (finaliseRun: every end of a run), the stuck-run sweep's "no job for this run" and the timeline
create index if not exists jobs_by_run on jobs (run_id);
-- one pending advance per run: scheduling an advance now pulls a pending timer forward
create unique index if not exists jobs_one_pending_per_run on jobs (kind, run_id) where lease_until is null;

-- ---------------------------------------------------------------------------
-- 10. account_queues — one row per (queue_key, queue): fairness and backpressure.
--     Platform rate limits are not here: the quota is shared with every caller
--     of the platform API, so the API client owns it and the worker only reacts
--     (a rate-limit answer sets paused_until on the class).
-- ---------------------------------------------------------------------------
create table if not exists account_queues (
  queue_key           text not null,           -- acct:{id}
  queue               text not null,           -- jobs | outbox:comment_reply | outbox:dm | outbox:internal
  pending_count       int  not null default 0, -- approximate
  next_due_at         timestamptz not null default now(),
  in_flight           int  not null default 0,
  last_served_at      timestamptz not null default '-infinity',
  paused_until        timestamptz,             -- rate limit: until the platform's stated reset, lifted by time
  -- A token error: held until re-auth. Kept apart from paused_until, so a re-auth does not lift a rate limit and a
  -- token error does not erase the reset time.
  awaiting_reauth     boolean not null default false,
  primary key (queue_key, queue)
);
-- Phase A (claimAccountTurn) picks the least-recently-served account with work due now. Indexed by due time, the
-- scan reads only the accounts with work due now and sorts those few by last_served_at. Ordered by last_served_at
-- instead, it would start at the accounts served longest ago, which are the ones whose only work is a wait's timer
-- days away (every waiting funnel is one), and read past all of them on every claim.
create index if not exists account_queues_due on account_queues (queue, next_due_at) where pending_count > 0;
