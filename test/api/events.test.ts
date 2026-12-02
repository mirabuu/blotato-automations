// POST /events, the engine's one way in for platform events: what it stores, and what it refuses before storing.
import { describe, expect, it } from "vitest";
import { query } from "../../src/db/pool.js";
import { commentEvent, dmEvent, echoEvent } from "../support/builders.js";
import { ACCOUNT } from "../support/db.js";
import { createEngine } from "../support/engine.js";

const h = await createEngine();
const post = (payload: unknown) => h.app.inject({ method: "POST", url: "/events", payload: payload as object });

describe("POST /events", () => {
  it("stores a comment with its match job and the platform's time", async () => {
    const at = new Date("2026-11-20T10:00:00Z");
    const res = await post(commentEvent({ id: "c1", text: "pricing", from: "u1", at }));
    expect(res.json()).toEqual({ inserted: true });
    expect(await query(h.db, `select platform, kind, platform_event_id, social_account_id, platform_ts, payload from inbound_events`)).toEqual([{
      platform: "instagram", kind: "comment.created", platform_event_id: "c1", social_account_id: ACCOUNT.id, platform_ts: at,
      payload: { comment_id: "c1", text: "pricing", from_id: "u1", username: "user", media_id: "media_1", parent_id: null },
    }]);
    expect(await query(h.db, `select kind from jobs`)).toEqual([{ kind: "match" }]);
  });

  it("answers inserted: false to a redelivery: same account, kind and id", async () => {
    const at = new Date();
    await post(dmEvent({ mid: "m1", text: "hi", from: "u1", at }));
    expect((await post(dmEvent({ mid: "m1", text: "hi", from: "u1", at }))).json()).toEqual({ inserted: false });
    expect((await post(echoEvent({ mid: "m1", text: "hi", to: "u1", at }))).json()).toEqual({ inserted: true }); // another kind
  });

  it.each([
    ["an unknown kind", { ...commentEvent({ id: "c1", text: "x", from: "u1" }), kind: "story.mention" }],
    ["no time", (({ occurred_at: _, ...rest }) => rest)(commentEvent({ id: "c1", text: "x", from: "u1" }))],
    ["a time without a zone", { ...dmEvent({ mid: "m1", text: "x", from: "u1" }), occurred_at: "2026-11-20T10:00:00" }],
    ["a payload of another kind", { ...dmEvent({ mid: "m1", text: "x", from: "u1" }), kind: "comment.created" }],
    ["an unknown key", { ...dmEvent({ mid: "m1", text: "x", from: "u1" }), extra: 1 }],
  ])("refuses %s with 400 and stores nothing", async (_name, body) => {
    expect((await post(body)).statusCode).toBe(400);
    expect(await query(h.db, `select id from inbound_events`)).toEqual([]);
  });
});
