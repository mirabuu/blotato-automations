import { ulid } from "ulid";

export const newId = (): string => ulid();

/** The claim key of an account's work in every queue: jobs and outbox rows carry it, `account_queues` is keyed by it. */
export const queueKeyForAccount = (socialAccountId: string): string => `acct:${socialAccountId}`;

/** The inverse of `queueKeyForAccount`, for a row that carries only the key (an outbox row of an internal action). */
export const accountIdOfQueueKey = (queueKey: string): string => queueKey.slice("acct:".length);

/** A trigger event's identity for "one run per event": the same parts as the dedup key of `inbound_events`. */
export const triggerEventKey = (socialAccountId: string, kind: string, platformEventId: string): string =>
  `${socialAccountId}:${kind}:${platformEventId}`;

export const attemptIdempotencyKey = (runId: string, stepId: string, attempt: number): string =>
  `run:${runId}:step:${stepId}:attempt:${attempt}`;

export const repromptIdempotencyKey = (runId: string, stepId: string, n: number): string =>
  `run:${runId}:step:${stepId}:reprompt:${n}`;
