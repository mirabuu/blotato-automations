// Outbound policy: an outbox row becomes the request the adapter sends, or the terminal reason it must not go.
import { describe, expect, it } from "vitest";
import type { ContactRow, OutboxRow } from "../../../src/db/rows.js";
import { buildSendRequest } from "../../../src/sender/outbound.js";

const NOW = new Date("2026-01-02T12:00:00Z");
const ago = (ms: number) => new Date(NOW.getTime() - ms);
const HOUR = 3600_000;
const DM_WINDOW_MS = 24 * HOUR - 5 * 60_000;
const PRIVATE_REPLY_WINDOW_MS = 7 * 24 * HOUR - 5 * 60_000;

const rowOf = (action_type: string, payload: Record<string, unknown>, createdAgoMs = 0): OutboxRow => ({
  id: "o1", run_id: "r1", step_id: "s1", attempt: 1, social_account_id: "acct_1", queue_key: "acct:acct_1", action_type, target_key: null,
  action_class: "dm", payload, idempotency_key: "run:r1:step:s1:attempt:1", status: "sending", next_attempt_at: NOW, attempts: 1,
  platform_result: null, error_class: null, finished_at: null, created_at: ago(createdAgoMs),
});
const contactOf = (overrides: Partial<ContactRow> = {}): ContactRow => ({
  id: "k1", social_account_id: "acct_1", platform: "instagram", platform_user_id: "u1", username: "ann",
  last_inbound_at: ago(HOUR), opted_out: false, ...overrides,
});
const errorCode = (result: ReturnType<typeof buildSendRequest>) => (result.ok ? undefined : [result.error.errorClass, result.error.code]);

describe("comment.reply", () => {
  it("replies to the comment", () => {
    expect(buildSendRequest(rowOf("comment.reply", { comment_id: "c1", text: "hi" }), null, NOW)).toEqual({ ok: true, value: { type: "comment.reply", commentId: "c1", text: "hi" } });
  });

  it("drops a reply older than its max age (default six hours), counted from the row", () => {
    expect(errorCode(buildSendRequest(rowOf("comment.reply", { comment_id: "c1", text: "hi" }, 6 * HOUR + 1), null, NOW))).toEqual(["terminal", "stale"]);
    expect(buildSendRequest(rowOf("comment.reply", { comment_id: "c1", text: "hi" }, 6 * HOUR), null, NOW).ok).toBe(true);
    expect(errorCode(buildSendRequest(rowOf("comment.reply", { comment_id: "c1", text: "hi", max_age_secs: 60 }, 61_000), null, NOW))).toEqual(["terminal", "stale"]);
  });

  it("sends an empty text when the payload has none", () => {
    expect(buildSendRequest(rowOf("comment.reply", { comment_id: "c1" }), null, NOW)).toMatchObject({ value: { text: "" } });
  });
});

describe("dm.private_reply", () => {
  it("replies privately to the commenter", () => {
    expect(buildSendRequest(rowOf("dm.private_reply", { comment_id: "c1", text: "hi" }), contactOf(), NOW))
      .toEqual({ ok: true, value: { type: "dm.private_reply", commentId: "c1", recipientId: "u1", text: "hi" } });
  });

  it("goes out without an open window: the comment opens it", () => {
    expect(buildSendRequest(rowOf("dm.private_reply", { comment_id: "c1", text: "hi" }), contactOf({ last_inbound_at: null }), NOW).ok).toBe(true);
  });

  it.each([
    ["no contact", null, ["bug", "no_contact"]],
    ["an opted-out contact", contactOf({ opted_out: true }), ["terminal", "opted_out"]],
  ])("refuses %s", (_name, contact, code) => {
    expect(errorCode(buildSendRequest(rowOf("dm.private_reply", { comment_id: "c1", text: "hi" }), contact, NOW))).toEqual(code);
  });

  it("goes out up to 7 days (minus five minutes) after the comment, and not later", () => {
    const replyTo = (commentAgoMs: number) => rowOf("dm.private_reply", { comment_id: "c1", text: "hi", comment_created_at: ago(commentAgoMs).toISOString() });
    expect(buildSendRequest(replyTo(PRIVATE_REPLY_WINDOW_MS), contactOf(), NOW).ok).toBe(true);
    expect(errorCode(buildSendRequest(replyTo(PRIVATE_REPLY_WINDOW_MS + 1), contactOf(), NOW))).toEqual(["terminal", "window_closed"]);
  });

  it("leaves a row without the comment's time to the platform, and asks no window of the sweep's read-back", () => {
    expect(buildSendRequest(rowOf("dm.private_reply", { comment_id: "c1", text: "hi" }), contactOf(), NOW).ok).toBe(true);
    const late = rowOf("dm.private_reply", { comment_id: "c1", text: "hi", comment_created_at: ago(30 * 24 * HOUR).toISOString() });
    expect(buildSendRequest(late, contactOf(), NOW, { applyPolicy: false }).ok).toBe(true);
  });
});

describe("dm.send", () => {
  it("sends inside the 24 h window (minus a five-minute margin)", () => {
    expect(buildSendRequest(rowOf("dm.send", { text: "hi" }), contactOf({ last_inbound_at: ago(DM_WINDOW_MS) }), NOW))
      .toEqual({ ok: true, value: { type: "dm.send", recipientId: "u1", text: "hi" } });
  });

  it.each([
    ["no contact", null, ["bug", "no_contact"]],
    ["an opted-out contact", contactOf({ opted_out: true }), ["terminal", "opted_out"]],
    ["a contact who never wrote", contactOf({ last_inbound_at: null }), ["terminal", "window_closed"]],
    ["a window closing within five minutes", contactOf({ last_inbound_at: ago(DM_WINDOW_MS + 1) }), ["terminal", "window_closed"]],
  ])("refuses %s", (_name, contact, code) => {
    expect(errorCode(buildSendRequest(rowOf("dm.send", { text: "hi" }), contact, NOW))).toEqual(code);
  });
});

describe("http.webhook and the rest", () => {
  it("posts the body with the row's idempotency key, whatever the age", () => {
    expect(buildSendRequest(rowOf("http.webhook", { url: "https://example.com/h", body: { a: 1 } }, 30 * HOUR), null, NOW))
      .toEqual({ ok: true, value: { type: "http.webhook", url: "https://example.com/h", body: { a: 1 }, idempotencyKey: "run:r1:step:s1:attempt:1" } });
  });

  it("posts an empty body when the payload has none", () => {
    expect(buildSendRequest(rowOf("http.webhook", { url: "https://example.com/h" }), null, NOW)).toMatchObject({ value: { body: {} } });
  });

  it("refuses an action type it does not know as a bug", () => {
    expect(errorCode(buildSendRequest(rowOf("ig.story.reply", {}), contactOf(), NOW))).toEqual(["bug", "unknown_action"]);
  });
});
