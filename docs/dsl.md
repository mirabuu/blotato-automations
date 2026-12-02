# Automation definition reference

The `definition` of `POST /automations` and `POST /automations/:id/publish` (source of truth: `src/automation/dsl.ts`).
Validation is strict: an unknown or misspelled key anywhere is refused with a 400, never dropped. Every JSON block on
this page is a complete definition that a unit test publishes.

```json
{
  "trigger": { "type": "ig.comment.created", "filters": { "contains": ["event.text", "pricing"] } },
  "policy": { "cooldown_secs": 3600 },
  "steps": [
    { "id": "s1", "type": "comment.reply", "text": "Sent you a DM!" },
    { "id": "s2", "type": "dm.send", "text": "Hi {{ user.username }}! What's your email?" },
    { "id": "s3", "type": "wait.message", "extract": { "var": "email", "pattern": "(\\S+@\\S+)" } },
    { "id": "s4", "type": "dm.send", "text": "Thanks! Here's the link: https://example.com/pricing" }
  ]
}
```

## Trigger

| Field | Meaning |
|---|---|
| `type` | `ig.comment.created` or `ig.message.received` |
| `filters` | A predicate over `event`, the incoming event's payload: a comment has `text`, `comment_id`, `from_id`, `username`, `media_id`, `parent_id`; a DM has `text`, `message_id`, `from_id` |
| `post_ids` | Only comments on these media ids |

## Policy (all optional)

| Field | Default | Meaning |
|---|---|---|
| `conflict` | `ignore_if_active` | A trigger while this automation already has an active run for the contact: ignore it, or `restart` (cancel the old run, start a new one) |
| `cooldown_secs` | 0 | Ignore a trigger within this many seconds of the last run for the contact (≤ 1 year). Checked before `conflict` |
| `exclusive` | true | Ignore a trigger while *another* automation has an active run for the contact |
| `match_mode` | `first` | `first`: the first automation by priority (lowest `priority` number) that actually starts a run — one skipped for its cooldown, `conflict` or `exclusive` lets the next one try; `all`: every match runs |

## Steps

Every step has an `id` (1–64 letters, digits, `_` or `-`; not a name `Object.prototype` already has, such as `constructor`) and an optional `next`; without `next` the following step in the list runs, and after
the last one the run completes. Every reference (`next`, `goto`, `then`, `else`, `branches`) must point to a **later**
step: the only loop is the bounded reprompt.

| Type | Fields (default) | What it does |
|---|---|---|
| `comment.reply` | `text`; `max_age_secs` (900, ≤ 30 days); `blocking` (false); `on_error` (`continue`) | A public reply to the trigger comment. Non-blocking by default: queued, and the run moves on; dropped as `stale` if still unsent after `max_age_secs`. With `blocking: true` the run waits for the result and `on_error` decides. Skipped outside a comment context |
| `dm.send` | `text`; `on_error` (`end`) | The first DM of a comment context is that comment's one private reply, which must go out within 7 days of the comment (minus a 5-minute margin); later DMs are standard DMs, which need the user to have written within 24 h (minus a 5-minute margin) |
| `wait.message` | `extract { var, pattern, save_to_contact (true) }`; `matches` (predicate over `event` and `vars`); `timeout_secs` (172800 = 48 h, ≤ 30 days); `on_timeout` (`end`); `on_no_match { reprompt, max (2), after_max (end \| keep_waiting) }` | Waits for the contact's next DM that passes `matches` and `extract` (the first regex group, else the whole match, goes into `vars[var]`, and onto the contact under the key `var` unless `save_to_contact` is false: see Leads below). A DM that does not pass gets the reprompt, once per burst, at most `max` times |
| `wait.delay` | `secs` (≤ 30 days) | Waits, then continues |
| `wait.any` | `conditions` (one or more of `{ kind: "message", matches?, extract? }`, `{ kind: "comment", matches? }`, `{ kind: "timer", secs }`); `timeout_secs` (48 h); `on_timeout` (`end`); `branches` (`{ <kind>: <step id> }`) | The first condition met wins and closes the wait; `branches` picks the next step by its kind |
| `wait.all` | `conditions`; `timeout_secs` (48 h); `on_timeout` (`end`) | Continues when every condition is met |
| `branch` | `if` (predicate); `then`; `else` | Jumps by a predicate over `trigger`, `vars` and `user` |
| `set_vars` | `vars` (`{ name: template }`) | Sets run variables (names may not start with `__`) |
| `http.webhook` | `url` (https, public address); `body` (`{ key: template }`, `{}`); `on_error` (`continue`) | POSTs JSON with the header `X-Blotato-Idempotency-Key`; at-least-once; 5 s timeout; no redirects |
| `end` | — | Completes the run |

`on_error` is `continue`, `end` or `{ "goto": "<step id>" }`; `on_timeout` is `end` or `{ "goto": "<step id>" }`.

```json
{
  "trigger": { "type": "ig.message.received", "filters": { "matches": ["event.text", "^(guide|ebook)$"] } },
  "steps": [
    { "id": "ask", "type": "dm.send", "text": "Reply with your email or comment on my last post." },
    { "id": "wait", "type": "wait.any", "timeout_secs": 86400,
      "conditions": [
        { "kind": "message", "extract": { "var": "email", "pattern": "(\\S+@\\S+)" } },
        { "kind": "comment" }
      ],
      "branches": { "message": "thanks_dm", "comment": "thanks_comment" } },
    { "id": "thanks_dm", "type": "dm.send", "text": "Sent to {{ vars.email | lower }}.", "next": "crm" },
    { "id": "thanks_comment", "type": "dm.send", "text": "Saw your comment, thanks!", "next": "crm" },
    { "id": "crm", "type": "http.webhook", "url": "https://hooks.example.com/lead", "body": { "email": "{{ vars.email | default:\"none\" }}" } }
  ]
}
```

## Leads

What `extract` captures is stored on the contact when the run moves past the wait (`contact_fields`): one
value per contact and `var`, replaced by a newer answer, kept after the run is gone. `GET /accounts/:id/leads` lists
them. `"save_to_contact": false` keeps an answer in the run's `vars` only.

## Takeover and opt-out

Two things take a contact away from every automation, whatever the definitions say:

- A message to the contact that the engine did not send: a person answered from the inbox, and the contact's active
  runs are cancelled.
- `contacts.opted_out`, set by the product: no run starts or continues for the contact, and no DM is sent.

## Predicates

A JSON tree: `{ "all": [ … ] }`, `{ "any": [ … ] }`, `{ "not": … }`, and three leaves over a dotted path:
`{ "eq": [path, value] }`, `{ "contains": [path, text] }` (case-insensitive), `{ "matches": [path, regex] }` (RE2,
case-insensitive, ≤ 256 characters, refused at publish if RE2 cannot compile it).

What a path can start with depends on where the predicate is:

| Where | Sees |
|---|---|
| `trigger.filters` | `event` (the incoming event) |
| a wait condition's `matches` | `event` (the reply being checked), `vars` |
| `branch.if` | `trigger` (the event that started the run), `vars`, `user` |

## Templates

`{{ path | filter | filter:"argument" }}` over `trigger`, `vars` and `user` (`user.username`, `user.id`); a missing
value renders as empty. Filters: `lower`, `upper`, `trim`, `urlencode`, `default:"text"` (used when the value is
missing or empty). Templates are at most 2000 characters; an unknown filter is refused at publish. `event` in a
template is refused at publish.

## Limits

A test compares this table with the constants it names.

| What | Limit | Constant |
|---|---|---|
| Template | 2000 characters | `MAX_TEMPLATE_CHARS` |
| Regex (`matches`, `extract.pattern`) | 256 characters, RE2 | `MAX_REGEX_CHARS` |
| `timeout_secs`, `wait.delay.secs`, timer `secs`, `max_age_secs` | 2592000 s (30 days) | `MAX_WAIT_SECS` |
| `cooldown_secs` | 31536000 s (1 year) | `MAX_COOLDOWN_SECS` |
| Steps run per advance, then the run continues in a fresh job | 20 | `MAX_STEPS_PER_JOB` |
| Steps in a definition | 100 | `MAX_STEPS` |
| Conditions of a `wait.any` / `wait.all` | 10 | `MAX_CONDITIONS` |
| Keys of `set_vars.vars`, `http.webhook.body`, `branches` | 50 | `MAX_RECORD_KEYS` |
| `on_no_match.max` | 10 | `MAX_REPROMPTS` |
| Nesting of the definition's JSON (predicates included) | 32 levels | `MAX_DEFINITION_DEPTH` |
| Standard DM after the user's last message | 86100000 ms (24 h minus 5 min) | `DM_WINDOW_MS` |
| Private reply after its comment | 604500000 ms (7 days minus 5 min) | `PRIVATE_REPLY_WINDOW_MS` |
