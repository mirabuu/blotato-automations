import type { ActionClass } from "../automation/actions.js";

/** Row shapes of the engine's tables as the engine reads them (`select *`). Types only; the SQL lives next to its invariant. */

/** Blotato's `social_accounts` (stand-in table in the migration). */
export type SocialAccountRow = { id: string; client_id: string; platform: string; platform_user_id: string; access_token: string | null; created_at: Date };

export type RunStatus = "running" | "awaiting_action" | "waiting" | "paused_account" | "needs_attention" | "completed" | "failed" | "cancelled";

export type RunRow = {
  id: string;
  automation_id: string;
  automation_version_id: string;
  social_account_id: string;
  contact_id: string;
  trigger_event_id: string;
  trigger_event_key: string;
  status: RunStatus;
  paused_from: RunStatus | null;
  current_step_id: string;
  vars: Record<string, unknown>;
  cancel_requested: boolean;
  started_at: Date;
  finished_at: Date | null;
  error: Record<string, unknown> | null;
};

export type RunStepRow = {
  id: string;
  run_id: string;
  step_id: string;
  attempt: number;
  status: "running" | "waiting" | "done" | "expired" | "cancelled" | "failed";
  input: Record<string, unknown> | null;
  output: Record<string, unknown> | null;
  started_at: Date;
  finished_at: Date | null;
};

export type InboundEventRow = {
  id: string;
  platform: string;
  social_account_id: string;
  platform_event_id: string;
  kind: string;
  contact_id: string | null;
  platform_ts: Date;
  payload: Record<string, unknown>;
  consumed_by_run_id: string | null;
};

export type ContactRow = {
  id: string;
  social_account_id: string;
  platform: string;
  platform_user_id: string;
  username: string | null;
  last_inbound_at: Date | null;
  opted_out: boolean;
};

/** One collected answer of a contact: `key` is the wait's `extract.var`. */
export type ContactFieldRow = { contact_id: string; social_account_id: string; key: string; value: string; source_run_id: string; updated_at: Date };

export type AutomationRow = {
  id: string;
  client_id: string;
  social_account_id: string | null;
  name: string;
  status: string;
  current_version_id: string | null;
  priority: number;
};

export type OutboxRow = {
  id: string;
  run_id: string;
  step_id: string;
  /** The (step, attempt) this row belongs to, from the run's `__attempt` counter (a UI retry allocates the next). Not the token: that is `attempts`. */
  attempt: number;
  social_account_id: string | null;
  queue_key: string;
  action_type: string;
  target_key: string | null;
  action_class: ActionClass;
  payload: Record<string, unknown>;
  idempotency_key: string;
  status: "queued" | "sending" | "done" | "failed" | "dead" | "cancelled";
  next_attempt_at: Date;
  /** Bumped by every claim (worker or sweep) and by a cancel: the fencing token every later write carries. */
  attempts: number;
  platform_result: Record<string, unknown> | null;
  /** The most specific error label: an adapter code (`window_closed`), an engine code (`retry_exhausted`, `reconcile_unavailable`), or a class used as one (`needs_human`, `bug`, `retryable`). */
  error_class: string | null;
  finished_at: Date | null;
  created_at: Date;
};

export type JobRow = {
  id: string;
  kind: "match" | "advance";
  queue_key: string;
  run_id: string | null;
  event_id: string | null;
  run_at: Date;
  /** Bumped by every claim: the fencing token the lease renewal and the delete carry. */
  attempts: number;
};
