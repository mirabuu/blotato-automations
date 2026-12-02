import { newId, triggerEventKey } from "../automation/ids.js";
import { evalPredicate, stepById, triggerTypeFor, type AutomationDefinition } from "../automation/dsl.js";
import { matchCondition, stepIdOfRow } from "../automation/plan.js";
import { query, queryOne, type Tx } from "../db/pool.js";
import type { AutomationRow, ContactRow, InboundEventRow, RunRow, SocialAccountRow } from "../db/rows.js";
import { cancelSiblingRows, markEventConsumedBy, tryConsumeWaitRow, waitingRowsOfRun } from "../db/run-steps.js";
import { scheduleAdvance } from "../db/jobs.js";
import { deadDmProvenByEcho, lockContactOfPlatformUser, setEventContact, wasSentByEngine } from "../db/contacts.js";
import { lockContact } from "../db/locks.js";
import { loadDefinitionOfVersion, type AutomationCache } from "./automation-cache.js";
import { ACTIVE_STATUSES, cancelActiveRunsOfContact, finaliseRun, withdrawQueuedReprompts } from "../advancer/runs.js";
import { conditionOfRow, replyBoundary } from "../advancer/waits.js";
import { recordProvenByEcho } from "../sender/verdict.js";

type MatchOutcome =
  | { kind: "ignored"; reason: string }
  | { kind: "consumed"; runId: string; stepRowId: string }
  | { kind: "deferred_for_reprompt"; runId: string }
  | { kind: "taken_over"; cancelledRunIds: string[] }
  | { kind: "send_proven"; actionId: string }
  | { kind: "triggered"; runIds: string[] };


/**
 * Matcher: one job = one inbound event. Decides "whose event is this?":
 * an open wait of an existing run, an automation that starts a new run, or nobody.
 * Runs under the contact row lock.
 */
export const matchEvent = async (tx: Tx, eventId: string, automationCache: AutomationCache): Promise<MatchOutcome> => {
  const event = await queryOne<InboundEventRow>(tx, `select * from inbound_events where id = $1`, [eventId]);
  if (!event) return { kind: "ignored", reason: "event vanished" };
  if (event.consumed_by_run_id) return { kind: "ignored", reason: "already consumed" };

  const account = await queryOne<SocialAccountRow>(tx, `select * from social_accounts where id = $1`, [event.social_account_id]);
  if (!account) return { kind: "ignored", reason: "unknown account" };

  const fromId = String(event.payload["from_id"] ?? "");
  const isSelf = fromId === account.platform_user_id;

  // Drop self-authored comments before find-or-create: our own replies must not open contacts or trigger automations.
  if (event.kind === "comment.created" && isSelf) return { kind: "ignored", reason: "self-authored comment" };

  if (event.kind === "message.echo") return recordEcho(tx, event, account, fromId);
  if (!fromId) return { kind: "ignored", reason: "no platform user" };

  // Find or create the contact. The upsert takes the row lock: this is the scope lock.
  const contact = await queryOne<ContactRow>(
    tx,
    `insert into contacts (id, social_account_id, platform, platform_user_id, username)
     values ($1, $2, $3, $4, $5)
     on conflict (social_account_id, platform, platform_user_id)
       do update set username = coalesce(excluded.username, contacts.username)
     returning *`,
    [newId(), account.id, event.platform, fromId, event.payload["username"] ?? null],
  );
  if (!contact) throw new Error("upsert returned nothing");
  await lockContact(tx, contact.id);

  // The event as it is now, under the contact lock. The copy read above may be stale: a worker that stalled
  // past its lease while another worker re-ran this job and consumed the event must not consume it again.
  const current = await queryOne<{ consumed_by_run_id: string | null }>(
    tx, `select consumed_by_run_id from inbound_events where id = $1 for update`, [event.id],
  );
  if (current?.consumed_by_run_id) return { kind: "ignored", reason: "already consumed" };

  // A run whose cancel was requested is over for the user: finalise it now, under the lock its advance would
  // take, so it neither takes this reply nor blocks a new run.
  const cancelRequested = await query<RunRow>(
    tx, `select * from runs where contact_id = $1 and cancel_requested and status = any($2) for update`, [contact.id, ACTIVE_STATUSES],
  );
  for (const run of cancelRequested) await finaliseRun(tx, run, "cancelled");

  await query(tx, `update inbound_events set contact_id = $2 where id = $1`, [event.id, contact.id]);
  if (event.kind === "message.received") {
    await query(tx, `update contacts set last_inbound_at = greatest(coalesce(last_inbound_at, '-infinity'), $2) where id = $1`, [contact.id, event.platform_ts]);
  }

  // An opted-out contact (the flag is the product's to set) gets nothing from an
  // automation: the sender refuses their DMs, so no run is started or continued for them either, and there is no
  // public "Sent you a DM!" for a DM that will not be sent.
  if (contact.opted_out) return { kind: "ignored", reason: "contact opted out" };

  // 1. Offer the event to open waits: this contact's waiting runs, newest first.
  const waitOutcome = await offerEventToOpenWaits(tx, event, contact);
  if (waitOutcome) return waitOutcome;

  // 2. Trigger evaluation, only if no open wait consumed the event or had it deferred for a reprompt.
  return startRunsForMatchingAutomations(tx, event, contact, account, automationCache);
};

/**
 * An echo is a message the account sent to a user. If the engine sent it, it changes nothing, or settles a row whose
 * call got no answer. If it did not, a person answered from the inbox (human takeover), and
 * the contact's runs are cancelled so the bot never talks over them. Under the contact lock, like every match.
 */
const recordEcho = async (tx: Tx, event: InboundEventRow, account: SocialAccountRow, platformUserId: string): Promise<MatchOutcome> => {
  const contact = await lockContactOfPlatformUser(tx, account.id, event.platform, platformUserId);
  if (!contact) return { kind: "ignored", reason: "echo" }; // a conversation the engine has no part in
  await setEventContact(tx, event, contact.id); // the read-back of an unknown outcome looks echoes up by contact
  if (await wasSentByEngine(tx, contact.id, event.platform_event_id)) return { kind: "ignored", reason: "echo" };
  // The echo of a DM we gave up on (it timed out, or its worker died mid-call): the proof that it went out.
  const provenRow = await deadDmProvenByEcho(tx, contact.id, { text: String(event.payload["text"] ?? ""), at: event.platform_ts });
  if (provenRow && (await recordProvenByEcho(tx, provenRow, event.platform_event_id))) return { kind: "send_proven", actionId: provenRow.id };
  const cancelledRunIds = await cancelActiveRunsOfContact(tx, contact.id, "human_takeover");
  return cancelledRunIds.length > 0 ? { kind: "taken_over", cancelledRunIds } : { kind: "ignored", reason: "echo" };
};

const offerEventToOpenWaits = async (tx: Tx, event: InboundEventRow, contact: ContactRow): Promise<MatchOutcome | undefined> => {
  const openRuns = await query<RunRow>(
    tx,
    `select * from runs where contact_id = $1 and status = 'waiting' order by started_at desc for update`,
    [contact.id],
  );
  let repromptCandidate: RunRow | undefined;
  for (const run of openRuns) {
    const rows = await waitingRowsOfRun(tx, run.id);
    if (rows.length === 0) continue;
    // A run on a version that no longer loads must not stop this contact's other runs and automations: skip it,
    // and let its own advance fail it into needs_attention.
    let definition: AutomationDefinition;
    try {
      definition = await loadDefinitionOfVersion(tx, run.automation_version_id);
    } catch {
      await scheduleAdvance(tx, run, new Date());
      continue;
    }
    const boundary = await replyBoundary(tx, run);
    if (event.platform_ts.getTime() <= boundary.getTime()) continue; // sent before our question
    for (const row of rows) {
      const condition = conditionOfRow(stepById(definition, stepIdOfRow(row.step_id)), row);
      if (!condition) continue;
      const conditionMatch = matchCondition(condition, { kind: event.kind, payload: event.payload }, run.vars);
      if (!conditionMatch.matched) continue;
      if (!(await tryConsumeWaitRow(tx, row.id, { event_id: event.id, vars: conditionMatch.vars }))) continue; // consumed or expired concurrently
      // wait.any is first-wins: the condition met first closes the wait, so a later event cannot answer a sibling.
      const stepId = stepIdOfRow(row.step_id);
      if (stepById(definition, stepId).type === "wait.any") await cancelSiblingRows(tx, run.id, stepId);
      if (!(await markEventConsumedBy(tx, event, run.id))) throw new Error(`event ${event.id} was consumed concurrently`); // roll back the row too
      // The user answered while a reprompt was still queued: withdraw it now rather than when the advancer
      // moves the run on, so the sender cannot send it in between.
      await withdrawQueuedReprompts(tx, run);
      await scheduleAdvance(tx, run, new Date());
      return { kind: "consumed", runId: run.id, stepRowId: row.id };
    }
    // Only the newest waiting run may reprompt.
    if (!repromptCandidate && event.kind === "message.received") {
      const step = stepById(definition, stepIdOfRow(rows[0]!.step_id));
      if (step.type === "wait.message" && step.on_no_match) repromptCandidate = run;
    }
  }
  if (repromptCandidate) {
    // Leave the event unconsumed; the advancer decides (case c).
    await scheduleAdvance(tx, repromptCandidate, new Date());
    return { kind: "deferred_for_reprompt", runId: repromptCandidate.id };
  }
  return undefined;
};

const startRunsForMatchingAutomations = async (tx: Tx, event: InboundEventRow, contact: ContactRow, account: SocialAccountRow, automationCache: AutomationCache): Promise<MatchOutcome> => {
  const triggerType = triggerTypeFor(event.kind);
  if (!triggerType) return { kind: "ignored", reason: `no trigger for ${event.kind}` };
  const matchingAutomations: Array<{ automation: AutomationRow; definition: AutomationDefinition }> = [];
  for (const automation of await automationCache.activeAutomationsForAccount(tx, account.id, account.client_id)) {
    // One broken definition (a version stored before today's checks, say) must not stop the account's other
    // automations: it is skipped here, and the runs on it fail on their own advance.
    let definition: AutomationDefinition;
    try {
      definition = await loadDefinitionOfVersion(tx, automation.current_version_id!);
      if (definition.trigger.type !== triggerType) continue;
      if (definition.trigger.post_ids && !definition.trigger.post_ids.includes(String(event.payload["media_id"] ?? ""))) continue;
      if (definition.trigger.filters && !evalPredicate(definition.trigger.filters, { event: event.payload })) continue;
    } catch {
      continue;
    }
    matchingAutomations.push({ automation, definition });
  }
  if (matchingAutomations.length === 0) return { kind: "ignored", reason: "no automation matched" };

  const activeRuns = await query<RunRow>(tx, `select * from runs where contact_id = $1 and status = any($2) for update`, [contact.id, ACTIVE_STATUSES]);
  const createdRunIds: string[] = [];
  const eventKey = triggerEventKey(event.social_account_id, event.kind, event.platform_event_id);
  for (const { automation, definition } of matchingAutomations) {
    // One run per trigger event, as a backstop behind the dedup key: a second copy of the event starts nothing,
    // and must not reach `restart` below, which would cancel the run the first copy started.
    if (await queryOne(tx, `select 1 from runs where automation_id = $1 and trigger_event_key = $2`, [automation.id, eventKey])) continue;
    // The cooldown comes first: a trigger inside it is ignored outright, so `restart` cannot cancel the run in
    // flight and then find itself unable to start the new one.
    if (definition.policy.cooldown_secs > 0) {
      const runInCooldown = await queryOne(tx, `select 1 from runs where automation_id = $1 and contact_id = $2 and started_at > now() - make_interval(secs => $3) limit 1`, [automation.id, contact.id, definition.policy.cooldown_secs]);
      if (runInCooldown) continue;
    }
    const ownActiveRun = activeRuns.find((r) => r.automation_id === automation.id);
    if (ownActiveRun) {
      if (definition.policy.conflict === "ignore_if_active") continue;
      await finaliseRun(tx, ownActiveRun, "cancelled"); // restart
    } else if (definition.policy.exclusive && activeRuns.length > 0) {
      continue; // another automation already has an active run on this contact
    }
    const run = await queryOne<RunRow>(
      tx,
      `insert into runs (id, automation_id, automation_version_id, social_account_id, contact_id,
                         trigger_event_id, trigger_event_key, status, current_step_id)
       values ($1, $2, $3, $4, $5, $6, $7, 'running', $8)
       on conflict do nothing returning *`,
      [newId(), automation.id, automation.current_version_id, account.id, contact.id,
        event.id, eventKey, definition.steps[0]!.id],
    );
    if (!run) continue; // duplicate trigger or a concurrent active run: the indexes decided
    createdRunIds.push(run.id);
    await scheduleAdvance(tx, run, new Date());
    if (definition.policy.match_mode === "first") break;
  }
  if (createdRunIds.length > 0 && !(await markEventConsumedBy(tx, event, createdRunIds[0]!))) {
    throw new Error(`event ${event.id} was consumed concurrently`); // cannot happen under the contact lock; roll back rather than consume twice
  }
  return { kind: "triggered", runIds: createdRunIds };
};
