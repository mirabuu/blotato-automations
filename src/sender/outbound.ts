import type { AdapterError, SendRequest } from "../adapters/types.js";
import { ok, err, type Result } from "../automation/result.js";
import type { ContactRow, OutboxRow } from "../db/rows.js";

/** A standard DM is sent only this soon after the user's last message: 24 h minus a five-minute safety margin. */
export const DM_WINDOW_MS = 24 * 3600_000 - 5 * 60_000;
/** Instagram takes a comment's private reply only within 7 days of the comment; the same five-minute margin. */
export const PRIVATE_REPLY_WINDOW_MS = 7 * 24 * 3600_000 - 5 * 60_000;

/**
 * Outbound policy, pure: turn an outbox row into the
 * request the adapter sends, or the terminal reason it must not be sent —
 * stale public reply, opted-out user, closed 24 h window, private reply past
 * its 7 days. The sender never
 * decides these itself and the adapter never sees a row.
 *
 * `applyPolicy: false` builds the request only: the sweep asks the platform whether an abandoned call went
 * out, and that question has an answer whatever the row's age, the window or an opt-out since.
 */
export const buildSendRequest = (row: OutboxRow, contact: ContactRow | null, now: Date, options: { applyPolicy?: boolean } = {}): Result<SendRequest, AdapterError> => {
  const applyPolicy = options.applyPolicy ?? true;
  const payload = row.payload;
  const text = String(payload["text"] ?? "");
  switch (row.action_type) {
    case "comment.reply": {
      // Backpressure: a public reply hours late is worse than none; age is the row's, not the run's.
      const maxAgeMs = Number(payload["max_age_secs"] ?? 6 * 3600) * 1000;
      if (applyPolicy && now.getTime() - row.created_at.getTime() > maxAgeMs) return err({ errorClass: "terminal", code: "stale", message: "comment reply older than max_age" });
      return ok({ type: "comment.reply", commentId: String(payload["comment_id"]), text });
    }
    case "dm.private_reply":
      if (!contact) return err({ errorClass: "bug", code: "no_contact", message: "private reply without contact" });
      if (applyPolicy && contact.opted_out) return err({ errorClass: "terminal", code: "opted_out", message: "user opted out" });
      // A row planned before the comment's time was recorded carries none: the platform's own answer decides it.
      const commentAt = typeof payload["comment_created_at"] === "string" ? Date.parse(payload["comment_created_at"]) : Number.NaN;
      if (applyPolicy && Number.isFinite(commentAt) && now.getTime() - commentAt > PRIVATE_REPLY_WINDOW_MS) return err({ errorClass: "terminal", code: "window_closed", message: "private reply more than 7 days after the comment" });
      return ok({ type: "dm.private_reply", commentId: String(payload["comment_id"]), recipientId: contact.platform_user_id, text });
    case "dm.send": {
      if (!contact) return err({ errorClass: "bug", code: "no_contact", message: "dm without contact" });
      if (applyPolicy && contact.opted_out) return err({ errorClass: "terminal", code: "opted_out", message: "user opted out" });
      const lastInboundAt = contact.last_inbound_at?.getTime();
      if (applyPolicy && (lastInboundAt === undefined || now.getTime() - lastInboundAt > DM_WINDOW_MS)) return err({ errorClass: "terminal", code: "window_closed", message: "no open 24h messaging window" });
      return ok({ type: "dm.send", recipientId: contact.platform_user_id, text });
    }
    case "http.webhook":
      return ok({ type: "http.webhook", url: String(payload["url"]), body: (payload["body"] as Record<string, unknown>) ?? {}, idempotencyKey: row.idempotency_key });
    default:
      return err({ errorClass: "bug", code: "unknown_action", message: `unknown action_type ${row.action_type}` });
  }
};
