import { z } from "zod";
import type { InboundEvent } from "../adapters/types.js";

/**
 * The body of `POST /events`: one platform event, already verified and normalised by Blotato's existing receiver.
 * The payload is what predicates and the matcher read as `event`. `occurred_at` is the platform's time of the
 * event: the reply boundary compares it. A redelivery is recognised by account, kind and id, not by time.
 */
const id = z.string().min(1).max(200);
const common = {
  social_account_id: id,
  platform: id,
  occurred_at: z.string().datetime({ offset: true }),
};
const messagePayload = z.object({
  message_id: id,
  text: z.string(),
  from_id: id, // the contact: for an echo, the user the account wrote to
}).strict();

export const eventBodySchema = z.discriminatedUnion("kind", [
  z.object({
    ...common,
    kind: z.literal("comment.created"),
    payload: z.object({
      comment_id: id,
      text: z.string(),
      from_id: id,
      username: z.string().max(200).nullable().optional(),
      media_id: id.nullable().optional(),
      parent_id: id.nullable().optional(),
    }).strict(),
  }).strict(),
  z.object({ ...common, kind: z.literal("message.received"), payload: messagePayload }).strict(),
  z.object({ ...common, kind: z.literal("message.echo"), payload: messagePayload }).strict(),
]);
export type EventBody = z.infer<typeof eventBodySchema>;

export const inboundEventFromBody = (body: EventBody): InboundEvent => ({
  platform: body.platform,
  socialAccountId: body.social_account_id,
  platformEventId: body.kind === "comment.created" ? body.payload.comment_id : body.payload.message_id,
  kind: body.kind,
  platformTs: new Date(body.occurred_at),
  payload: body.kind === "comment.created"
    ? { username: null, media_id: null, parent_id: null, ...body.payload }
    : body.payload,
});
