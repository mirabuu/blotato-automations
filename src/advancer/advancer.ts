import { actionClassOf } from "../automation/actions.js";
import { newId, attemptIdempotencyKey, queueKeyForAccount } from "../automation/ids.js";
import { nextStepId, stepById, type AutomationDefinition, type Step } from "../automation/dsl.js";
import { plan, type PlanContext, type PlannedAction, type PlannedWait, type OnError } from "../automation/plan.js";
import { queryOne, type Tx } from "../db/pool.js";
import { lockContact } from "../db/locks.js";
import { IS_NOT_REPROMPT_ROW_SQL, registerWork, outboxQueueName } from "../db/queues.js";
import type { ContactRow, InboundEventRow, OutboxRow, RunRow } from "../db/rows.js";
import { insertWaitRows, rowsOfStep } from "../db/run-steps.js";
import { scheduleAdvance } from "../db/jobs.js";
import { loadDefinitionOfVersion } from "../matcher/automation-cache.js";
import { attemptNumberOf, finaliseRun, isTerminalStatus, moveRunOn, privateReplyUsed, recordStepStatus, setRunStatus, withPrivateReplyUsed } from "./runs.js";
import { nextDeadline, openWaitOf, rederiveWait } from "./waits.js";

export const MAX_STEPS_PER_JOB = 20;

type AdvanceOutcome = { status: RunRow["status"]; stepId: string; reason: string };

/**
 * Advance loop: one job = "advance run R". Takes the scope lock,
 * then the run; re-derives a waiting run from its step rows; plans steps until
 * the run blocks on an action or a wait. Never calls a platform.
 */
export const advanceRun = async (tx: Tx, runId: string): Promise<AdvanceOutcome> => {
  const scope = await queryOne<Pick<RunRow, "contact_id">>(tx, `select contact_id from runs where id = $1`, [runId]);
  if (!scope) return { status: "failed", stepId: "", reason: "run vanished" };
  await lockContact(tx, scope.contact_id);
  let run = (await queryOne<RunRow>(tx, `select * from runs where id = $1 for update`, [runId]))!;

  // Step 1: status guards.
  if (isTerminalStatus(run.status)) return outcomeOf(run, "terminal");
  if (run.cancel_requested) {
    await finaliseRun(tx, run, "cancelled");
    return { status: "cancelled", stepId: run.current_step_id, reason: "cancelled" };
  }
  if (run.status === "needs_attention") return outcomeOf(run, "needs attention: no advance scheduled until UI retry");
  if (run.status === "paused_account") return outcomeOf(run, "paused: no advance scheduled until re-auth");

  // The plan() context, loaded once per job: the definition, the trigger payload and the contact do not
  // change under the scope lock; vars do, so the context is rebuilt from the run row at each use.
  const definition = await loadDefinitionOfVersion(tx, run.automation_version_id);
  const triggerEvent = await queryOne<InboundEventRow>(tx, `select * from inbound_events where id = $1`, [run.trigger_event_id]);
  const triggerPayload = triggerEvent?.payload ?? {};
  const triggerOccurredAt = triggerEvent?.platform_ts ?? null;
  const contact = (await queryOne<ContactRow>(tx, `select * from contacts where id = $1`, [run.contact_id])) ?? null;
  const planContextOf: PlanContextOf = (r) => ({ definition, vars: r.vars, triggerPayload, triggerOccurredAt, contact, privateReplyUsed: privateReplyUsed(r.vars) });

  let stepsLeft = MAX_STEPS_PER_JOB;
  // Step 2: a waiting run is re-derived from its rows, never from the job's intent.
  if (run.status === "waiting") {
    const rederived = await rederiveWait(tx, openWaitOf(run, definition, planContextOf(run)));
    if (rederived.kind === "still_waiting") {
      await armDeadline(tx, run, definition, planContextOf);
      return outcomeOf(run, "still waiting");
    }
    run = rederived.run;
    if (isTerminalStatus(run.status)) return outcomeOf(run, "finalised by re-derivation");
  }

  // Step 3: plan until blocked.
  while (stepsLeft-- > 0) {
    const step = stepById(definition, run.current_step_id);
    const planned = plan(planContextOf(run), step);
    switch (planned.kind) {
      case "end": {
        await recordStepStatus(tx, run, step.id, "done");
        await finaliseRun(tx, run, "completed");
        return { status: "completed", stepId: step.id, reason: "end" };
      }
      case "next": {
        await recordStepStatus(tx, run, step.id, "done", planned.vars ?? null);
        run = await moveRunOn(tx, run, planned.stepId, planned.vars);
        if (run.status === "completed") return { status: "completed", stepId: step.id, reason: "ran off the end" };
        continue;
      }
      case "action": {
        const actionOutcome = await findOrEnqueueAction(tx, run, definition, step, planned.action);
        if (actionOutcome.kind === "blocked") return { status: "awaiting_action", stepId: step.id, reason: actionOutcome.reason };
        if (actionOutcome.kind === "ended") return { status: actionOutcome.status, stepId: step.id, reason: actionOutcome.reason };
        run = actionOutcome.run;
        continue;
      }
      case "wait": {
        run = await enterWait(tx, run, step, planned.wait);
        const rederived = await rederiveWait(tx, openWaitOf(run, definition, planContextOf(run))); // run step 2 immediately: (a0), then (a)/(b)/(c)
        if (rederived.kind === "still_waiting") {
          await armDeadline(tx, run, definition, planContextOf);
          return { status: "waiting", stepId: step.id, reason: "waiting" };
        }
        run = rederived.run;
        if (isTerminalStatus(run.status)) return outcomeOf(run, "finalised by re-derivation");
        continue;
      }
    }
  }
  // Out of steps for this job: yield and continue in a fresh one.
  await scheduleAdvance(tx, run, new Date());
  return { status: run.status, stepId: run.current_step_id, reason: "yielded after 20 steps" };
};

/** The outcome as the run now stands: its status, its step, and why. */
const outcomeOf = (run: RunRow, reason: string): AdvanceOutcome => ({ status: run.status, stepId: run.current_step_id, reason });
/** The plan() context for a run: trigger payload and contact included, so templates (a reprompt's `{{ user.username }}`) render. */
type PlanContextOf = (r: RunRow) => PlanContext;

// ---------------------------------------------------------------------------
// Actions
// ---------------------------------------------------------------------------
type ActionOutcome =
  | { kind: "blocked"; reason: string }
  | { kind: "continue"; run: RunRow }
  | { kind: "ended"; status: RunRow["status"]; reason: string };

const findOrEnqueueAction = async (tx: Tx, run: RunRow, definition: AutomationDefinition, step: Step, action: PlannedAction): Promise<ActionOutcome> => {
  const attempt = attemptNumberOf(run, step.id);
  // Idempotency: the step's outbox row for (run, step, attempt) is looked up first — plan() is pure
  // and describes the action; this is where a re-planned step finds its own row and never inserts a second one.
  const actionRow = await queryOne<OutboxRow>(
    tx,
    `select * from outbox_actions where run_id = $1 and step_id = $2 and attempt = $3
       and ${IS_NOT_REPROMPT_ROW_SQL}
     order by created_at desc limit 1`,
    [run.id, step.id, attempt],
  );
  if (actionRow) {
    switch (actionRow.status) {
      case "queued":
      case "sending":
        if (run.status !== "awaiting_action") await setRunStatus(tx, run, "awaiting_action");
        return { kind: "blocked", reason: `action ${actionRow.status}` };
      case "done": {
        await recordStepStatus(tx, run, step.id, "done", { platform_result: actionRow.platform_result }, actionRow.finished_at);
        const varsUpdate = action.type === "dm.private_reply" ? withPrivateReplyUsed() : {};
        const movedRun = await moveRunOn(tx, run, nextStepId(definition, step.id), varsUpdate);
        return movedRun.status === "completed" ? { kind: "ended", status: "completed", reason: "ran off the end" } : { kind: "continue", run: movedRun };
      }
      case "failed":
        // Close the step's running timeline row with the sender's verdict before on_error decides.
        await recordStepStatus(tx, run, step.id, "failed", null, actionRow.finished_at, actionRow.error_class ?? undefined);
        return applyOnError(tx, run, definition, step, action.onError, { error_class: actionRow.error_class, action: actionRow.id });
      case "dead": {
        await recordStepStatus(tx, run, step.id, "failed", null, actionRow.finished_at, actionRow.error_class ?? undefined);
        await setRunStatus(tx, run, "needs_attention", { error_class: "dead_action", action: actionRow.id });
        return { kind: "ended", status: "needs_attention", reason: "dead action" };
      }
      case "cancelled":
        break; // ignored: fall through to planning a fresh row (UI retry allocated attempt + 1)
    }
  }
  const queueKey = queueKeyForAccount(run.social_account_id);
  const actionClass = actionClassOf(action.type);
  if (actionRow && !action.blocking) return continueWithoutWaiting(tx, run, definition, step, actionRow.id);
  const inserted = await queryOne<{ id: string }>(
    tx,
    `insert into outbox_actions (id, run_id, step_id, attempt, social_account_id, queue_key, action_type, target_key, action_class, payload, idempotency_key)
     values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
     on conflict (social_account_id, action_type, target_key) where action_type = 'dm.private_reply' and status <> 'cancelled' do nothing
     returning id`,
    [newId(), run.id, step.id, attempt, actionClass === "internal" ? null : run.social_account_id, queueKey, action.type, action.targetKey, actionClass, action.payload, attemptIdempotencyKey(run.id, step.id, attempt)],
  );
  if (!inserted) {
    // Another run already holds the one private reply for this comment.
    await recordStepStatus(tx, run, step.id, "failed", null, null, "already_replied");
    return applyOnError(tx, run, definition, step, action.onError, { error_class: "already_replied" });
  }
  await registerWork(tx, queueKey, outboxQueueName(actionClass), new Date());
  if (!action.blocking) return continueWithoutWaiting(tx, run, definition, step, inserted.id);
  await recordStepStatus(tx, run, step.id, "running");
  await setRunStatus(tx, run, "awaiting_action");
  return { kind: "blocked", reason: `planned ${action.type}` };
};

/**
 * A non-blocking action (a public reply) is done for the run once its row is queued: the run moves on at once,
 * so a rate-limited reply class never holds up the DM. The row's own verdict is on the timeline.
 */
const continueWithoutWaiting = async (tx: Tx, run: RunRow, definition: AutomationDefinition, step: Step, outboxRowId: string): Promise<ActionOutcome> => {
  await recordStepStatus(tx, run, step.id, "done", { outbox_action_id: outboxRowId, blocking: false });
  const movedRun = await moveRunOn(tx, run, nextStepId(definition, step.id));
  return movedRun.status === "completed" ? { kind: "ended", status: "completed", reason: "ran off the end" } : { kind: "continue", run: movedRun };
};

const applyOnError = async (tx: Tx, run: RunRow, definition: AutomationDefinition, step: Step, onError: OnError, error: Record<string, unknown>): Promise<ActionOutcome> => {
  if (onError === "end") {
    await finaliseRun(tx, run, "failed", error);
    return { kind: "ended", status: "failed", reason: `on_error end (${String(error["error_class"])})` };
  }
  const targetStepId = onError === "continue" ? nextStepId(definition, step.id) : onError.goto;
  const movedRun = await moveRunOn(tx, run, targetStepId);
  return movedRun.status === "completed" ? { kind: "ended", status: "completed", reason: "on_error continue ran off the end" } : { kind: "continue", run: movedRun };
};

// ---------------------------------------------------------------------------
// Waits: entering one and arming its deadline (re-derivation is waits.ts)
// ---------------------------------------------------------------------------
const enterWait = async (tx: Tx, run: RunRow, step: Step, wait: PlannedWait): Promise<RunRow> => {
  const rows = await rowsOfStep(tx, run.id, step.id);
  const waitAlreadyOpen = rows.some((r) => r.status === "waiting" || r.status === "done"); // rows of this attempt that were neither expired nor cancelled
  // Fresh wait: one row per condition. An advance that re-plans the same wait finds its rows and keeps started_at.
  if (!waitAlreadyOpen) await insertWaitRows(tx, run.id, step.id, attemptNumberOf(run, step.id), wait.rowSpecs);
  return setRunStatus(tx, run, "waiting");
};

/** Step 4: a run left in `waiting` gets its job at next_deadline(step). The claimed job is deleted by the worker loop. */
const armDeadline = async (tx: Tx, run: RunRow, definition: AutomationDefinition, planContextOf: PlanContextOf): Promise<void> => {
  const step = stepById(definition, run.current_step_id);
  const planned = plan(planContextOf(run), step);
  if (planned.kind !== "wait") return;
  const rows = await rowsOfStep(tx, run.id, step.id);
  await scheduleAdvance(tx, run, nextDeadline(rows, planned.wait, step.id));
};
