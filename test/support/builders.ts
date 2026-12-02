// Inputs, built in one place: automation definitions and inbound events. Tests say what differs from the
// pricing funnel, not the whole funnel again.
import type { EventBody } from "../../src/ingress/event-body.js";
import { ACCOUNT, type TestAccount } from "./db.js";

export const REPROMPT_TEXT = "Could you send just your email?";
export const LINK_TEXT = (email: string) => `Thanks! Pricing for ${email}: https://blotato.com/pricing`;

/** The take-home scenario: comment "pricing" → public reply → DM asking for an email → wait → DM with the link. */
export const PRICING_DEFINITION = {
  trigger: { type: "ig.comment.created", filters: { contains: ["event.text", "pricing"] } },
  steps: [
    { id: "s1", type: "comment.reply", text: "Sent you a DM, {{ user.username }}!" },
    { id: "s2", type: "dm.send", text: "Hi! Drop your email and I will send the pricing." },
    { id: "s3", type: "wait.message", extract: { var: "email", pattern: "([\\w.+-]+@[\\w-]+\\.[\\w.]+)" }, timeout_secs: 48 * 3600,
      on_no_match: { reprompt: REPROMPT_TEXT, max: 2, after_max: "end" } },
    { id: "s4", type: "dm.send", text: "Thanks! Pricing for {{ vars.email }}: https://blotato.com/pricing" },
  ],
} as const;

/**
 * The pricing funnel whose public reply blocks: the run waits for the reply's verdict before the DM. For tests of
 * what a verdict does to its run (on_error, dead → needs_attention, UI retry, tokens), with the reply as the action.
 */
export const BLOCKING_REPLY_PRICING = {
  ...PRICING_DEFINITION,
  steps: [{ ...PRICING_DEFINITION.steps[0], blocking: true }, ...PRICING_DEFINITION.steps.slice(1)],
};

type Step = Record<string, unknown> & { id: string };

/** The pricing funnel with its wait step (s3) changed, a policy block, or steps appended after s4. */
export const pricingFunnel = (options: { wait?: Record<string, unknown>; policy?: Record<string, unknown>; extraSteps?: Step[] } = {}) => ({
  ...PRICING_DEFINITION,
  ...(options.policy ? { policy: options.policy } : {}),
  steps: [
    PRICING_DEFINITION.steps[0], PRICING_DEFINITION.steps[1],
    { ...PRICING_DEFINITION.steps[2], ...(options.wait ?? {}) },
    PRICING_DEFINITION.steps[3],
    ...(options.extraSteps ?? []),
  ],
});

/** Any definition triggered by a comment (optionally only one containing `keyword`). */
export const onComment = (steps: Step[], keyword?: string, extra: Record<string, unknown> = {}) => ({
  trigger: { type: "ig.comment.created", ...(keyword ? { filters: { contains: ["event.text", keyword] } } : {}) },
  steps,
  ...extra,
});

/** Any definition triggered by a DM (optionally only one containing `keyword`). */
export const onDm = (steps: Step[], keyword?: string, extra: Record<string, unknown> = {}) => ({
  trigger: { type: "ig.message.received", ...(keyword ? { filters: { contains: ["event.text", keyword] } } : {}) },
  steps,
  ...extra,
});

// --- Events as Blotato's receiver posts them to POST /events ---

export type CommentInput = { id: string; text: string; from: string; username?: string; media?: string; account?: TestAccount; at?: Date };
export type DmInput = { mid: string; text: string; from: string; account?: TestAccount; at?: Date };
export type EchoInput = { mid: string; text: string; to: string; account?: TestAccount; at?: Date };

const eventOf = (account: TestAccount | undefined, at: Date | undefined) => ({
  social_account_id: (account ?? ACCOUNT).id,
  platform: "instagram",
  occurred_at: (at ?? new Date()).toISOString(),
});

export const commentEvent = (c: CommentInput): EventBody => ({
  ...eventOf(c.account, c.at),
  kind: "comment.created",
  payload: { comment_id: c.id, text: c.text, from_id: c.from, username: c.username ?? "user", media_id: c.media ?? "media_1" },
});

export const dmEvent = (d: DmInput): EventBody => ({
  ...eventOf(d.account, d.at),
  kind: "message.received",
  payload: { message_id: d.mid, text: d.text, from_id: d.from },
});

/** The platform's echo of a message the account itself sent to `to`. */
export const echoEvent = (e: EchoInput): EventBody => ({
  ...eventOf(e.account, e.at),
  kind: "message.echo",
  payload: { message_id: e.mid, text: e.text, from_id: e.to },
});

/** `secs` seconds from now (negative: in the past). */
export const secondsFromNow = (secs: number): Date => new Date(Date.now() + secs * 1000);
