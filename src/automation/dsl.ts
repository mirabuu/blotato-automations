import RE2 from "re2";
import { z } from "zod";
import { validateTemplate, getPath } from "./template.js";
import { webhookUrlProblem } from "./urls.js";

// ---------------------------------------------------------------------------
// Limits a definition must stay within. Waits and ages stay inside the inbound-event retention (90 days) with room
// to spare; a cooldown of a year is "once per user" in practice. Larger values would publish and then break at
// runtime (an Invalid Date, a timestamp out of range).
// ---------------------------------------------------------------------------
const DAY_SECS = 24 * 3600;
export const MAX_WAIT_SECS = 30 * DAY_SECS;
export const MAX_COOLDOWN_SECS = 365 * DAY_SECS;
const waitSecsSchema = z.number().int().positive().max(MAX_WAIT_SECS);

// ---------------------------------------------------------------------------
// Customer regexes (`matches`, `extract.pattern`): RE2, linear time, so no comment can stall a worker.
// Compiled at publish, where a pattern RE2 cannot compile is refused, and cached per pattern at match time.
// ---------------------------------------------------------------------------
const compiledRegexBySource = new Map<string, RE2>();
/** Patterns kept compiled per process; the oldest is dropped beyond this, so publishing many patterns cannot grow memory. */
const MAX_CACHED_REGEXES = 1000;
export const compileCustomerRegex = (source: string): RE2 => {
  let regex = compiledRegexBySource.get(source);
  if (!regex) {
    regex = new RE2(source, "i");
    if (compiledRegexBySource.size >= MAX_CACHED_REGEXES) compiledRegexBySource.delete(compiledRegexBySource.keys().next().value!);
    compiledRegexBySource.set(source, regex);
  }
  return regex;
};
export const MAX_REGEX_CHARS = 256;
/** Size limits of one definition: deep or huge JSON would cost the validator (and a nested predicate the matcher) without bound. */
export const MAX_DEFINITION_DEPTH = 32;
export const MAX_STEPS = 100;
export const MAX_CONDITIONS = 10;
export const MAX_RECORD_KEYS = 50;
export const MAX_REPROMPTS = 10;
const boundedRecord = <V extends z.ZodTypeAny>(values: V, keys: z.ZodString = z.string()) =>
  z.record(keys, values).refine((record) => Object.keys(record).length <= MAX_RECORD_KEYS, `at most ${MAX_RECORD_KEYS} keys`);
const customerRegexSchema = z.string().max(MAX_REGEX_CHARS).superRefine((source, ctx) => {
  try { compileCustomerRegex(source); } catch (error) { ctx.addIssue({ code: "custom", message: `invalid regex ${JSON.stringify(source)}: ${(error as Error).message}` }); }
});

/** Run vars the definition may name: the engine keeps its own bookkeeping under `__` keys (advancer/runs.ts). */
const varNameSchema = z.string().min(1).regex(/^(?!__)/, "var names starting with __ are reserved for the engine");

// ---------------------------------------------------------------------------
// Predicates: a JSON tree evaluated against { trigger, vars, user } (templates and branch; `event` is an alias of
// `trigger` there for stored versions), { event, vars } (a wait condition's `matches`: the reply being checked) or
// { event } (trigger `filters`: the event being checked).
// ---------------------------------------------------------------------------
type Predicate =
  | { all: Predicate[] }
  | { any: Predicate[] }
  | { not: Predicate }
  | { eq: [string, unknown] }
  | { contains: [string, string] }
  | { matches: [string, string] };

const predicateSchema: z.ZodType<Predicate> = z.lazy(() =>
  z.union([
    z.strictObject({ all: z.array(predicateSchema) }),
    z.strictObject({ any: z.array(predicateSchema) }),
    z.strictObject({ not: predicateSchema }),
    z.strictObject({ eq: z.tuple([z.string(), z.unknown()]) }),
    z.strictObject({ contains: z.tuple([z.string(), z.string()]) }),
    z.strictObject({ matches: z.tuple([z.string(), customerRegexSchema]) }),
  ]),
);

export const evalPredicate = (predicate: Predicate, context: unknown): boolean => {
  if ("all" in predicate) return predicate.all.every((c) => evalPredicate(c, context));
  if ("any" in predicate) return predicate.any.some((c) => evalPredicate(c, context));
  if ("not" in predicate) return !evalPredicate(predicate.not, context);
  if ("eq" in predicate) return getPath(context, predicate.eq[0]) === predicate.eq[1];
  if ("contains" in predicate) return String(getPath(context, predicate.contains[0]) ?? "").toLowerCase().includes(predicate.contains[1].toLowerCase());
  return compileCustomerRegex(predicate.matches[1]).test(String(getPath(context, predicate.matches[0]) ?? ""));
};

// ---------------------------------------------------------------------------
// Steps
// ---------------------------------------------------------------------------
export const MAX_TEMPLATE_CHARS = 2000;
const templateSchema = z.string().max(MAX_TEMPLATE_CHARS).superRefine((template, ctx) => {
  try { validateTemplate(template); } catch (error) { ctx.addIssue({ code: "custom", message: (error as Error).message }); }
});
// No '.' in step ids: run_steps.step_id uses `{step}.{NN}.{kind}` for the rows of a multi-condition wait.
// Step ids: letters, digits, '_' and '-'. No '.': run_steps.step_id uses `{step}.{NN}.{kind}` for the rows of a
// multi-condition wait; and nothing that could name an Object.prototype member of the engine's counters.
const stepRefSchema = z.string()
  .regex(/^[A-Za-z0-9_-]{1,64}$/, "step ids are 1-64 letters, digits, '_' or '-' (they must not contain '.')")
  .refine((id) => !(id in Object.prototype), "step ids are not built-in names such as constructor or __proto__");
const onErrorSchema = z.enum(["continue", "end"]).or(z.strictObject({ goto: stepRefSchema }));
const onTimeoutSchema = z.enum(["end"]).or(z.strictObject({ goto: stepRefSchema }));

/**
 * What a reply must contain, and where the captured text goes: always into `vars[var]`, and by default onto the
 * contact too (`contact_fields`), so the answer outlives the run that asked for it.
 */
const extractSchema = z.strictObject({ var: varNameSchema, pattern: customerRegexSchema, save_to_contact: z.boolean().default(true) });

const waitConditionSchema = z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("message"), extract: extractSchema.optional(), matches: predicateSchema.optional() }),
  z.strictObject({ kind: z.literal("comment"), matches: predicateSchema.optional() }),
  z.strictObject({ kind: z.literal("timer"), secs: waitSecsSchema }),
]);
export type WaitCondition = z.infer<typeof waitConditionSchema>;

const stepBaseSchema = { id: stepRefSchema, next: stepRefSchema.optional() };

const stepSchema = z.discriminatedUnion("type", [
  z.strictObject({ ...stepBaseSchema, type: z.literal("comment.reply"), text: templateSchema, on_error: onErrorSchema.default("continue"), max_age_secs: waitSecsSchema.default(15 * 60), blocking: z.boolean().default(false) }),
  z.strictObject({ ...stepBaseSchema, type: z.literal("dm.send"), text: templateSchema, on_error: onErrorSchema.default("end") }),
  z.strictObject({
    ...stepBaseSchema, type: z.literal("wait.message"),
    extract: extractSchema.optional(),
    matches: predicateSchema.optional(),
    timeout_secs: waitSecsSchema.default(48 * 3600),
    on_timeout: onTimeoutSchema.default("end"),
    on_no_match: z.strictObject({ reprompt: templateSchema, max: z.number().int().min(0).max(MAX_REPROMPTS).default(2), after_max: z.enum(["end", "keep_waiting"]).default("end") }).optional(),
  }),
  z.strictObject({ ...stepBaseSchema, type: z.literal("wait.delay"), secs: waitSecsSchema }),
  z.strictObject({
    ...stepBaseSchema, type: z.literal("wait.any"), conditions: z.array(waitConditionSchema).min(1).max(MAX_CONDITIONS), timeout_secs: waitSecsSchema.default(48 * 3600),
    on_timeout: onTimeoutSchema.default("end"), branches: boundedRecord(stepRefSchema).optional(),
  }),
  z.strictObject({ ...stepBaseSchema, type: z.literal("wait.all"), conditions: z.array(waitConditionSchema).min(1).max(MAX_CONDITIONS), timeout_secs: waitSecsSchema.default(48 * 3600), on_timeout: onTimeoutSchema.default("end") }),
  z.strictObject({ ...stepBaseSchema, type: z.literal("branch"), if: predicateSchema, then: stepRefSchema, else: stepRefSchema }),
  z.strictObject({ ...stepBaseSchema, type: z.literal("set_vars"), vars: boundedRecord(templateSchema, varNameSchema) }),
  z.strictObject({
    ...stepBaseSchema, type: z.literal("http.webhook"),
    url: z.string().superRefine((url, ctx) => { const problem = webhookUrlProblem(url); if (problem) ctx.addIssue({ code: "custom", message: problem }); }),
    body: boundedRecord(templateSchema).default({}), on_error: onErrorSchema.default("continue"),
  }),
  z.strictObject({ ...stepBaseSchema, type: z.literal("end") }),
]);
export type Step = z.infer<typeof stepSchema>;
// ---------------------------------------------------------------------------
// The automation definition: trigger, steps and policy of one version (`automation_versions.definition`)
// ---------------------------------------------------------------------------
const triggerTypeSchema = z.enum(["ig.comment.created", "ig.message.received"]);
type TriggerType = z.infer<typeof triggerTypeSchema>;

/** The trigger type an inbound event kind can fire, if any. */
export const triggerTypeFor = (kind: string): TriggerType | undefined =>
  ({ "comment.created": "ig.comment.created", "message.received": "ig.message.received" } as Record<string, TriggerType>)[kind];

const automationDefinitionSchema = z
  .strictObject({
    trigger: z.strictObject({
      type: triggerTypeSchema,
      filters: predicateSchema.optional(),
      post_ids: z.array(z.string()).optional(), // restrict to specific posts
    }),
    policy: z
      .strictObject({
        conflict: z.enum(["ignore_if_active", "restart"]).default("ignore_if_active"),
        cooldown_secs: z.number().int().min(0).max(MAX_COOLDOWN_SECS).default(0),
        exclusive: z.boolean().default(true),
        match_mode: z.enum(["first", "all"]).default("first"),
      })
      .default({}),
    steps: z.array(stepSchema).min(1).max(MAX_STEPS),
  })
  .superRefine((definition, ctx) => {
    const positionById = new Map<string, number>();
    definition.steps.forEach((step, position) => {
      if (positionById.has(step.id)) ctx.addIssue({ code: "custom", message: `duplicate step id ${step.id}` });
      else positionById.set(step.id, position);
    });
    const referencedStepIds = (step: Step): string[] => {
      const ids: string[] = [];
      if (step.next) ids.push(step.next);
      if (step.type === "branch") ids.push(step.then, step.else);
      if ("on_timeout" in step && typeof step.on_timeout === "object") ids.push(step.on_timeout.goto);
      if ("on_error" in step && typeof step.on_error === "object") ids.push(step.on_error.goto);
      if (step.type === "wait.any" && step.branches) ids.push(...Object.values(step.branches));
      return ids;
    };
    // Every reference (next, then/else, goto, branches) must point at a *later* step in list order. The
    // definition is a DAG, not a program: the bounded wait.message reprompt is the only loop, and
    // the engine relies on it — a revisited wait would reuse old rows and expire at once, a revisited action
    // would find its own done row and be skipped. Forward-only references make that impossible by construction.
    // A wait.any branch is keyed by condition kind: a key no condition of the step has would never be taken.
    definition.steps.forEach((step, position) => {
      if (step.type !== "wait.any") return;
      const kinds = new Set<string>(step.conditions.map((condition) => condition.kind));
      for (const key of Object.keys(step.branches ?? {})) {
        if (!kinds.has(key)) ctx.addIssue({ code: "custom", path: ["steps", position, "branches", key], message: `step ${step.id}: branch "${key}" names no condition of this wait (${[...kinds].join(", ")})` });
      }
    });
    definition.steps.forEach((step, position) => {
      for (const referencedId of referencedStepIds(step)) {
        const referencedPosition = positionById.get(referencedId);
        if (referencedPosition === undefined) ctx.addIssue({ code: "custom", message: `step ${step.id} references unknown step ${referencedId}` });
        else if (referencedPosition <= position) ctx.addIssue({ code: "custom", message: `step ${step.id} references ${referencedId}, which is not a later step: loops are not allowed` });
      }
    });
  });
export type AutomationDefinition = z.infer<typeof automationDefinitionSchema>;

/** Parse a stored or new definition. Throws ZodError with a readable path on failure. */
export const parseAutomationDefinition = (input: unknown): AutomationDefinition => {
  if (depthOf(input, MAX_DEFINITION_DEPTH) > MAX_DEFINITION_DEPTH) {
    throw new z.ZodError([{ code: "custom", path: [], message: `a definition nests at most ${MAX_DEFINITION_DEPTH} levels deep` }]);
  }
  return automationDefinitionSchema.parse(input);
};

/** How deeply objects and arrays nest in `value`, counted without recursion and given up past `limit`. */
const depthOf = (value: unknown, limit: number): number => {
  let deepest = 0;
  const pending: Array<{ node: unknown; depth: number }> = [{ node: value, depth: 0 }];
  while (pending.length > 0) {
    const { node, depth } = pending.pop()!;
    if (node === null || typeof node !== "object") continue;
    deepest = Math.max(deepest, depth + 1);
    if (deepest > limit) return deepest;
    for (const child of Object.values(node)) pending.push({ node: child, depth: depth + 1 });
  }
  return deepest;
};

/**
 * Validate a definition being published: everything `parseAutomationDefinition` checks, plus the names only new
 * definitions must follow. Templates and `branch` predicates name the trigger payload `trigger`; the old name
 * `event` stays readable for versions published before the rename (stored versions are parsed without this
 * check), but a new definition using it is refused, so `event` keeps one meaning there: the reply a wait
 * condition is checking.
 */
export const parseNewAutomationDefinition = (input: unknown): AutomationDefinition => {
  const definition = parseAutomationDefinition(input);
  const issues: z.ZodIssue[] = [];
  definition.steps.forEach((step, position) => {
    const templates = [
      "text" in step ? step.text : undefined,
      step.type === "wait.message" ? step.on_no_match?.reprompt : undefined,
      ...(step.type === "set_vars" ? Object.values(step.vars) : []),
      ...(step.type === "http.webhook" ? Object.values(step.body) : []),
    ];
    const usesEvent = templates.some((template) => template !== undefined && /\{\{\s*event(\.|\s|\||\})/.test(template))
      || (step.type === "branch" && predicatePaths(step.if).some((path) => path === "event" || path.startsWith("event.")));
    if (usesEvent) issues.push({ code: "custom", path: ["steps", position], message: `step ${step.id}: use trigger.* for the trigger payload; event.* is only for a wait condition's reply` });
  });
  if (issues.length > 0) throw new z.ZodError(issues);
  return definition;
};

const predicatePaths = (predicate: Predicate): string[] =>
  "all" in predicate ? predicate.all.flatMap(predicatePaths)
  : "any" in predicate ? predicate.any.flatMap(predicatePaths)
  : "not" in predicate ? predicatePaths(predicate.not)
  : "eq" in predicate ? [predicate.eq[0]]
  : "contains" in predicate ? [predicate.contains[0]]
  : [predicate.matches[0]];

export const stepById = (definition: AutomationDefinition, id: string): Step => {
  const step = definition.steps.find((candidate) => candidate.id === id);
  if (!step) throw new Error(`unknown step ${id}`);
  return step;
};

/** The step after `id`: explicit `next`, else the next in list order, else undefined (= end). */
export const nextStepId = (definition: AutomationDefinition, id: string): string | undefined => {
  const position = definition.steps.findIndex((candidate) => candidate.id === id);
  const step = definition.steps[position];
  if (step?.next) return step.next;
  return definition.steps[position + 1]?.id;
};
