import Fastify, { type FastifyBaseLogger, type FastifyInstance } from "fastify";
import { z } from "zod";
import { createLogger, type Logger } from "../log.js";
import { parseNewAutomationDefinition } from "../automation/dsl.js";
import type { Db } from "../db/pool.js";
import { eventBodySchema, inboundEventFromBody } from "../ingress/event-body.js";
import { ingest } from "../ingress/ingress.js";
import { accountLeads, createAutomation, publishAutomation, requestRunCancel, resumeAccount, retryDeadAction, retryDeadActionsOfAccount, runTimeline, setAutomationStatus } from "./commands.js";

/**
 * HTTP surface: inbound events (ingress) and a minimal API for automations,
 * timelines, cancel, retry, leads and re-auth. Fastify, as in the rest of Blotato.
 * Routes only: every write is a command (api/commands.ts).
 */
export const buildServer = async (db: Db, log?: Logger): Promise<FastifyInstance> => {
  // One logger for HTTP too: the shared pino instance, or a silent one (tests, demo).
  const app = Fastify({ loggerInstance: (log ?? createLogger({ level: "silent" })) as unknown as FastifyBaseLogger });

  // JSON bodies, with an empty body read as `{}` (a bodiless POST to a route whose body is optional).
  app.addContentTypeParser("application/json", { parseAs: "string" }, (_req, body, done) => {
    try { done(null, body.length ? JSON.parse(body as string) : {}); }
    catch (e) { done(Object.assign(e as Error, { statusCode: 400 }), undefined); } // malformed JSON is the client's error
  });
  /** The parsed JSON body; `{}` when there is none or it is `null`. */
  const jsonBodyOf = (req: { body: unknown }): unknown => req.body ?? {};

  app.get("/health", async () => ({ ok: true }));

  // --- Events in -----------------------------------------------------------
  // Blotato's existing receiver verifies and normalises the platform's webhooks and posts each event here.
  app.post("/events", async (req, reply) => {
    const event = inboundEventFromBody(eventBodySchema.parse(jsonBodyOf(req)));
    const id = await ingest(db, event);
    return reply.send({ inserted: id !== undefined });
  });

  // --- Automations ---------------------------------------------------------
  const createAutomationBodySchema = z.object({
    client_id: z.string().min(1).max(200),
    social_account_id: z.string().max(200).nullable().optional(),
    name: z.string().min(1).max(200),
    priority: z.number().int().min(-(2 ** 31)).max(2 ** 31 - 1).optional(),
    definition: z.unknown(),
  });

  app.post("/automations", async (req, reply) => {
    const id = await createAutomation(db, createAutomationBodySchema.parse(jsonBodyOf(req)));
    return reply.code(201).send({ id });
  });

  app.post("/automations/:id/publish", async (req, reply) => {
    const { id } = req.params as { id: string };
    const { definition } = z.object({ definition: z.unknown() }).parse(jsonBodyOf(req));
    const version = await publishAutomation(db, id, parseNewAutomationDefinition(definition));
    if (!version) return reply.code(404).send({ error: "not found" });
    return reply.send(version);
  });

  for (const verb of ["disable", "enable"] as const) {
    app.post(`/automations/:id/${verb}`, async (req, reply) => {
      const { id } = req.params as { id: string };
      const ok = await setAutomationStatus(db, id, verb === "disable" ? "disabled" : "active");
      return ok ? reply.send({ ok: true }) : reply.code(404).send({ error: "not found" });
    });
  }

  // --- Runs: timeline, cancel, retry --------------------------------------
  app.get("/runs/:id", async (req, reply) => {
    const { id } = req.params as { id: string };
    const timeline = await runTimeline(db, id);
    if (!timeline) return reply.code(404).send({ error: "not found" });
    return reply.send(timeline);
  });

  app.post("/runs/:id/cancel", async (req, reply) => {
    const { id } = req.params as { id: string };
    const ok = await requestRunCancel(db, id);
    return ok ? reply.send({ ok: true }) : reply.code(404).send({ error: "not found or not active" });
  });

  app.post("/outbox/:id/retry", async (req, reply) => {
    const { id } = req.params as { id: string };
    const ok = await retryDeadAction(db, id);
    return ok ? reply.send({ ok: true }) : reply.code(404).send({ error: "no dead action with that id" });
  });

  // --- Accounts: leads, re-auth resume -----------------------------------
  app.get("/accounts/:id/leads", async (req, reply) => {
    const { id } = req.params as { id: string };
    return reply.send({ leads: await accountLeads(db, id) });
  });

  app.post("/accounts/:id/retry-dead", async (req, reply) => {
    const { id } = req.params as { id: string };
    const body = z.object({ error_class: z.string().min(1).max(100).optional() }).parse(jsonBodyOf(req));
    return reply.send(await retryDeadActionsOfAccount(db, id, body.error_class));
  });

  app.post("/accounts/:id/resume", async (req, reply) => {
    const { id } = req.params as { id: string };
    const body = z.object({ access_token: z.string().min(1).optional() }).parse(jsonBodyOf(req));
    const resumed = await resumeAccount(db, id, body.access_token);
    return reply.send({ resumed });
  });

  app.setErrorHandler((err, _req, reply) => {
    if (err instanceof z.ZodError) return reply.code(400).send({ error: "validation", issues: err.issues });
    // A client error Fastify or our body parser already classified (malformed JSON, a wrong content type) keeps its status.
    const statusCode = (err as { statusCode?: unknown }).statusCode;
    if (typeof statusCode === "number" && statusCode >= 400 && statusCode < 500) return reply.code(statusCode).send({ error: String(err) });
    // Postgres refusing the input itself (class 22: a value out of range; 23: a constraint) is the client's error,
    // but its message names tables and constraints: the client gets the class, the log gets the detail.
    const pgCode = (err as { code?: unknown }).code;
    if (typeof pgCode === "string" && /^2[23]/.test(pgCode)) {
      reply.log.warn({ err: String(err), pgCode }, "request refused by the database");
      return reply.code(pgCode.startsWith("23") ? 409 : 400).send({ error: pgCode.startsWith("23") ? "conflict" : "invalid value" });
    }
    reply.log.error({ err: String(err) }, "request failed");
    reply.code(500).send({ error: "internal error" }); // the detail (hosts, tables, stack) stays in the log
  });

  return app;
};
