# HTTP API reference

The engine's routes (`src/api/server.ts`; every write is a command in `src/api/commands.ts`, one transaction).
Bodies and answers are JSON, snake_case. In Blotato these routes sit behind the authenticated API, which supplies
`client_id`; here they are unauthenticated. A test compares this table with the routes the server
registers, so a route cannot be added or removed without updating it.

| Method | Path | Body | Success | Errors |
|---|---|---|---|---|
| GET | /health | — | 200 `{ "ok": true }` | — |
| POST | /events | one platform event, already verified and normalised by Blotato's receiver: `{ social_account_id, platform, kind, occurred_at, payload }` (see [Events](#events)) | 200 `{ "inserted": true }`; `false` for a redelivery (the same account, kind and id) | 400 validation or malformed JSON |
| POST | /automations | `{ client_id, social_account_id?, name, priority?, definition }` | 201 `{ "id": "…" }`, active, version 1 | 400 (see Errors): an invalid body or definition, a priority outside int4, an account that is unknown or belongs to another client |
| POST | /automations/:id/publish | `{ definition }` | 200 `{ "version_id": "…", "version_no": n }`; a disabled automation stays disabled | 400 validation; 404 unknown automation |
| POST | /automations/:id/enable | — | 200 `{ "ok": true }` | 404 |
| POST | /automations/:id/disable | — | 200 `{ "ok": true }`; new triggers stop, waiting runs finish | 404 |
| GET | /runs/:id | — | 200 `{ run, run_steps, actions, jobs }`: the run, its step timeline, its outbox rows (with `platform_result` and `error_detail`) and pending jobs | 404 |
| POST | /runs/:id/cancel | — | 200 `{ "ok": true }`; the run is finalised by its next advance, scheduled now | 404 unknown or already ended |
| POST | /outbox/:id/retry | — | 200 `{ "ok": true }`: the dead row is cancelled, the next attempt planned, the run back to `awaiting_action` | 404 not a dead step action (a dead reprompt or non-blocking public reply never stopped its run and is not retried), or its run is no longer `needs_attention` |
| GET | /accounts/:id/leads | — | 200 `{ "leads": [ { contact_id, platform_user_id, username, key, value, source_run_id, updated_at } ] }`: what the account's contacts answered (`contact_fields`; `key` is the wait's `extract.var`), newest first, at most `LEADS_PAGE_SIZE`. An unknown account answers an empty list | — |
| POST | /accounts/:id/retry-dead | `{ error_class? }` (optional; empty body allowed) | 200 `{ "retried": n, "more": bool }`: every dead step action of the account whose run is `needs_attention` is retried as `POST /outbox/:id/retry` does, optionally only those with that `error_class` (`outcome_unknown`, `bug`, …); at most `RETRY_DEAD_PAGE_SIZE` per call, `more` says whether to call again | 400 validation |
| POST | /accounts/:id/resume | `{ access_token? }` (optional; empty body allowed) | 200 `{ "resumed": n }`: the account reconnected, its paused runs resumed, its re-auth hold lifted (a rate-limit pause runs out on its own). An unknown account answers `{ "resumed": 0 }` | 400 validation |

## Errors

| Cause | Status | Body |
|---|---|---|
| A zod validation failure (body or definition) | 400 | `{ "error": "validation", "issues": [ … ] }` |
| A request the command refuses (an unknown account, another client's account) | 400 | `{ "error": "BadRequestError: …" }` |
| Malformed JSON, or another client error Fastify classified | its 4xx | `{ "error": "…" }` |
| Postgres refusing the input: class 22 (a value out of range) / class 23 (a constraint) | 400 / 409 | `{ "error": "invalid value" }` / `{ "error": "conflict" }`; the detail goes to the log only |
| Anything else | 500 | `{ "error": "internal error" }`; the detail (hosts, tables, stack) goes to the log only |

No route lists runs: in Blotato the UI reads them by contact or automation.

## Events

`POST /events` is the engine's one way in for platform events. Blotato's existing receiver verifies the platform's
webhook, normalises it and posts each event here; the engine stores it with a match job and answers at once.
Validation is strict: an unknown key, kind or field is refused with a 400.

| `kind` | `payload` |
|---|---|
| `comment.created` | `{ comment_id, text, from_id, username?, media_id?, parent_id? }` |
| `message.received` | `{ message_id, text, from_id }` |
| `message.echo` | `{ message_id, text, from_id }`: a message the account itself sent; `from_id` is the user it went to |

`occurred_at` is the platform's time of the event (ISO 8601 with a zone): whether a message answers the run's last
question is decided by it. A redelivery is recognised by the account, `kind` and the comment or message id alone. The
payload is what a trigger filter reads as `event` (docs/dsl.md).
