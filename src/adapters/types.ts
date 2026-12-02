import type { ActionType } from "../automation/actions.js";
import type { Result } from "../automation/result.js";
import type { SocialAccountRow } from "../db/rows.js";

/** What an adapter needs to know about the account it acts as: the credential columns of `social_accounts`. */
export type PlatformAccount = Readonly<Pick<SocialAccountRow, "id" | "platform" | "access_token" | "platform_user_id">>;

export type SendRequest =
  | { type: "comment.reply"; commentId: string; text: string }
  | { type: "dm.private_reply"; commentId: string; recipientId: string; text: string }
  | { type: "dm.send"; recipientId: string; text: string }
  | { type: "http.webhook"; url: string; body: Record<string, unknown>; idempotencyKey: string };
// One request shape per action type, no more and no fewer (compile-time check against automation/actions).
type _RequestCoversActions = [SendRequest["type"]] extends [ActionType] ? ([ActionType] extends [SendRequest["type"]] ? true : never) : never;
const _requestCoversActions: _RequestCoversActions = true;
void _requestCoversActions;

/**
 * Error classes: decided by the adapter from platform (code, subcode), never from HTTP status alone.
 * `outcome_unknown` is not an answer from the platform but the lack of one: the request may have been delivered (a
 * timeout, a connection lost after the request was written). Such a call is never repeated on a guess: the sender
 * looks for proof that it went out, and without proof the row goes to a human.
 */
type ErrorClass = "retryable" | "terminal" | "needs_human" | "bug" | "outcome_unknown";

export type AdapterError = Readonly<{
  errorClass: ErrorClass;
  code: string;                 // the platform's own code, e.g. "rate_limited", "token_invalid", "window_closed"
  message: string;
  retryAfterSecs?: number;      // retryable: backoff hint
  pause?: { secs: number }; // retryable rate limit at account level: pause this action class until the platform's stated reset
}>;

/**
 * The platform's receipt. `platformObjectId` is the id the platform gave the reply or message it created (empty
 * for a webhook, which creates none); `mode` is how it went out: "private_reply" | "standard" (a DM) | "webhook" |
 * the request type; `httpStatus` is the webhook endpoint's answer.
 */
export type SendReceipt = Readonly<{ platformObjectId: string; mode: string; recipientId?: string; httpStatus?: number }>;

/**
 * Read-back of a call whose outcome is unknown: a row abandoned as `sending` by a crashed worker (the
 * sweep asks), or a call that timed out (the sender asks). The side effect is on the platform (`found`), it is not
 * (`absent`: the row is sent again), or we cannot tell (`unavailable`: dead-lettered, never resent blindly).
 */
export type ReconcileAnswer =
  | { kind: "found"; receipt: SendReceipt }
  | { kind: "absent" }
  | { kind: "unavailable" };

export interface PlatformAdapter {
  send(account: PlatformAccount, request: SendRequest): Promise<Result<SendReceipt, AdapterError>>;
  /** Did this side effect already happen? Asked only about a call whose outcome is unknown, never before a first send. */
  reconcile(account: PlatformAccount, request: SendRequest): Promise<ReconcileAnswer>;
}

/**
 * The sender resolves the adapter by the account's platform (`social_accounts.platform`); internal rows have no
 * account and resolve as the sentinel platform `blotato` (adapters/webhook.ts). Undefined is a bug: the row is
 * dead-lettered as `no_adapter`.
 */
export type AdapterLookup = (platform: string) => PlatformAdapter | undefined;

/** One adapter for every platform: the fake in tests and the demo. */
export const sameAdapterForEveryPlatform = (adapter: PlatformAdapter): AdapterLookup => () => adapter;

/** A normalised inbound event, the unit ingress stores. Produced by `POST /events` (Blotato's receiver). */
export type InboundEvent = Readonly<{
  platform: string;                 // 'instagram', …
  socialAccountId: string;
  platformEventId: string;
  kind: string;                     // comment.created | message.received | message.echo
  platformTs: Date;
  payload: Record<string, unknown>;
}>;
