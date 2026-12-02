// The automations API: create, publish a new version, enable/disable. Status codes and the shape of answers;
// what an automation then does is the engine tests' business.
import { describe, expect, it } from "vitest";
import { listen } from "../../src/db/notify.js";
import { query } from "../../src/db/pool.js";
import { PRICING_DEFINITION } from "../support/builders.js";
import { ACCOUNT, ACCOUNT_B, TEST_DATABASE_URL } from "../support/db.js";
import { createEngine } from "../support/engine.js";

const h = await createEngine();
const post = (url: string, payload?: unknown) => h.app.inject({ method: "POST", url, ...(payload === undefined ? {} : { payload: payload as object }) });
const create = (body: Record<string, unknown> = {}) =>
  post("/automations", { client_id: ACCOUNT.clientId, social_account_id: ACCOUNT.id, name: "pricing", definition: PRICING_DEFINITION, ...body });

describe("POST /automations", () => {
  it("creates an active automation with its first version and answers 201 with its id", async () => {
    const res = await create({ priority: 5 });
    expect(res.statusCode).toBe(201);
    const { id } = res.json() as { id: string };
    expect(await query(h.db, `select a.status, a.priority, a.social_account_id, v.version_no from automations a join automation_versions v on v.id = a.current_version_id where a.id = $1`, [id]))
      .toEqual([{ status: "active", priority: 5, social_account_id: ACCOUNT.id, version_no: 1 }]);
  });

  it("creates a client-wide automation when no account is given", async () => {
    const res = await create({ social_account_id: null });
    expect(res.statusCode).toBe(201);
    expect(await query(h.db, `select social_account_id, priority from automations`)).toEqual([{ social_account_id: null, priority: 100 }]);
  });

  it.each([
    ["a missing name", { name: undefined }],
    ["an empty name", { name: "" }],
    ["a fractional priority", { priority: 1.5 }],
    ["an invalid definition", { definition: { trigger: { type: "ig.comment.created" }, steps: [] } }],
    ["a definition using `event` for the trigger", { definition: { trigger: { type: "ig.comment.created" }, steps: [{ id: "s1", type: "dm.send", text: "{{ event.text }}" }] } }],
  ])("answers 400 with the validation issues for %s, storing nothing", async (_name, body) => {
    const res = await create(body);
    expect(res.statusCode).toBe(400);
    expect(res.json()).toMatchObject({ error: "validation", issues: expect.any(Array) });
    expect(await query(h.db, `select 1 from automations`)).toHaveLength(0);
  });

  it("answers 400 for an account that does not exist", async () => {
    const res = await create({ social_account_id: "acct_nope" });
    expect(res.statusCode).toBe(400);
    expect(res.json()).toMatchObject({ error: expect.stringContaining("unknown social account acct_nope") });
  });

  it("refuses to bind a client's automation to another client's account (tenant isolation)", async () => {
    const res = await create({ client_id: ACCOUNT.clientId, social_account_id: ACCOUNT_B.id });
    expect(res.statusCode).toBe(400);
    expect(res.json()).toMatchObject({ error: expect.stringContaining("does not belong to client") });
    expect(await query(h.db, `select 1 from automations`)).toHaveLength(0);
  });

  it.each([2 ** 31, -(2 ** 31) - 1])("answers 400 for a priority outside int4 (%s)", async (priority) => {
    expect((await create({ priority })).statusCode).toBe(400);
  });
});

describe("POST /automations/:id/publish", () => {
  it("adds the next version, makes it current, and answers in snake_case", async () => {
    const { id } = (await create()).json() as { id: string };
    const res = await post(`/automations/${id}/publish`, { definition: PRICING_DEFINITION });
    expect(res.statusCode).toBe(200);
    const version = res.json() as { version_id: string; version_no: number };
    expect(version).toEqual({ version_id: expect.any(String), version_no: 2 });
    expect(await query(h.db, `select status, current_version_id from automations where id = $1`, [id])).toEqual([{ status: "active", current_version_id: version.version_id }]);
    expect((await post(`/automations/${id}/publish`, { definition: PRICING_DEFINITION })).json()).toMatchObject({ version_no: 3 });
  });

  it("keeps a disabled automation disabled: publishing a fix does not switch it back on", async () => {
    const { id } = (await create()).json() as { id: string };
    await post(`/automations/${id}/disable`);
    expect((await post(`/automations/${id}/publish`, { definition: PRICING_DEFINITION })).statusCode).toBe(200);
    expect(await query(h.db, `select status from automations where id = $1`, [id])).toEqual([{ status: "disabled" }]);
  });

  it("answers 404 for an automation that does not exist", async () => {
    expect((await post("/automations/nope/publish", { definition: PRICING_DEFINITION })).statusCode).toBe(404);
  });

  it("answers 400 to a body without a definition object (a JSON null)", async () => {
    const { id } = (await create()).json() as { id: string };
    const res = await h.app.inject({ method: "POST", url: `/automations/${id}/publish`, headers: { "content-type": "application/json" }, payload: "null" });
    expect(res.statusCode).toBe(400);
  });

  it("answers 400 for an invalid definition, keeping the current version", async () => {
    const { id } = (await create()).json() as { id: string };
    expect((await post(`/automations/${id}/publish`, { definition: { steps: [] } })).statusCode).toBe(400);
    expect(await query(h.db, `select 1 from automation_versions where automation_id = $1`, [id])).toHaveLength(1);
  });
});

describe("the `automations` signal", () => {
  it("is sent on create, publish, disable and enable, so every worker drops its cached automations", async () => {
    const received: string[] = [];
    let next: (() => void) | undefined;
    const stopListening = await listen(TEST_DATABASE_URL, ["automations"], (name) => { received.push(name); next?.(); });
    const signalled = () => new Promise<void>((resolve) => { next = resolve; });
    try {
      let arrived = signalled();
      const { id } = (await create()).json() as { id: string };
      await arrived;
      for (const step of [`/automations/${id}/publish`, `/automations/${id}/disable`, `/automations/${id}/enable`]) {
        arrived = signalled();
        await post(step, step.endsWith("publish") ? { definition: PRICING_DEFINITION } : undefined);
        await arrived;
      }
      expect(received).toEqual(["automations", "automations", "automations", "automations"]);
    } finally {
      await stopListening();
    }
  });
});

describe("POST /automations/:id/disable and /enable", () => {
  it("switch the status", async () => {
    const { id } = (await create()).json() as { id: string };
    expect((await post(`/automations/${id}/disable`)).json()).toEqual({ ok: true });
    expect(await query(h.db, `select status from automations`)).toEqual([{ status: "disabled" }]);
    expect((await post(`/automations/${id}/enable`)).json()).toEqual({ ok: true });
    expect(await query(h.db, `select status from automations`)).toEqual([{ status: "active" }]);
  });

  it.each(["disable", "enable"])("%s answers 404 for an automation that does not exist", async (verb) => {
    expect((await post(`/automations/nope/${verb}`)).statusCode).toBe(404);
  });
});
