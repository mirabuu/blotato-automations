/**
 * `{{ path | filter | filter:"arg" }}` templates over a plain JSON context.
 * Filters are a whitelist of pure functions; there is no code execution.
 */
type TemplateContext = Readonly<Record<string, unknown>>;

/** The whitelist. A null-prototype object, so `constructor` or `__proto__` is not a filter. */
const filters: Readonly<Record<string, (v: unknown, arg?: string) => unknown>> = Object.assign(Object.create(null) as Record<string, (v: unknown, arg?: string) => unknown>, {
  lower: (v: unknown) => String(v ?? "").toLowerCase(),
  upper: (v: unknown) => String(v ?? "").toUpperCase(),
  trim: (v: unknown) => String(v ?? "").trim(),
  urlencode: (v: unknown) => encodeURIComponent(String(v ?? "")),
  default: (v: unknown, arg?: string) => (v === undefined || v === null || v === "" ? (arg ?? "") : v),
});

/** The value at a dotted path, own properties only: `constructor` or `__proto__` reads nothing. */
export const getPath = (context: unknown, path: string): unknown =>
  path.split(".").reduce<unknown>((acc, key) => (acc !== null && typeof acc === "object" && Object.hasOwn(acc, key) ? (acc as Record<string, unknown>)[key] : undefined), context);

/** Split `path | filter | filter:"a|b"` on the pipes outside double quotes. */
const splitPipes = (expr: string): string[] => {
  const parts: string[] = [];
  let current = "";
  let quoted = false;
  for (const char of expr) {
    if (char === '"') quoted = !quoted;
    if (char === "|" && !quoted) { parts.push(current.trim()); current = ""; }
    else current += char;
  }
  parts.push(current.trim());
  return parts;
};

/** A filter spec `name` or `name:arg`: the name ends at the first ':', the rest (':' included) is the argument. */
const parseFilterSpec = (spec: string): { name: string; arg: string | undefined } => {
  const colon = spec.indexOf(":");
  if (colon < 0) return { name: spec.trim(), arg: undefined };
  return { name: spec.slice(0, colon).trim(), arg: spec.slice(colon + 1).trim().replace(/^"(.*)"$/s, "$1") };
};

const applyFilter = (value: unknown, spec: string): unknown => {
  const { name, arg } = parseFilterSpec(spec);
  const fn = Object.hasOwn(filters, name) ? filters[name] : undefined;
  if (!fn) throw new Error(`Unknown template filter: ${name}`);
  return fn(value, arg);
};

/**
 * The `{{ … }}` placeholders of a template, found by one left-to-right scan (a quoted argument may hold `}` or `|`).
 * Linear in the template's length: a regex here backtracked for seconds on an unclosed `{{` and spaces.
 */
const placeholdersOf = (template: string): Array<{ start: number; end: number; expr: string }> => {
  const found: Array<{ start: number; end: number; expr: string }> = [];
  let from = 0;
  for (;;) {
    const start = template.indexOf("{{", from);
    if (start < 0) return found;
    let quoted = false;
    let end = -1;
    for (let i = start + 2; i < template.length; i++) {
      if (template[i] === '"') quoted = !quoted;
      else if (!quoted && template[i] === "}" && template[i + 1] === "}") { end = i + 2; break; }
    }
    if (end < 0) return found; // an unclosed placeholder is plain text
    const expr = template.slice(start + 2, end - 2).trim();
    if (expr !== "") found.push({ start, end, expr });
    from = end;
  }
};

export const renderTemplate = (template: string, context: TemplateContext): string => {
  let out = "";
  let at = 0;
  for (const { start, end, expr } of placeholdersOf(template)) {
    const [path = "", ...filterSpecs] = splitPipes(expr);
    const value = filterSpecs.reduce<unknown>(applyFilter, getPath(context, path));
    out += template.slice(at, start) + (value === undefined || value === null ? "" : String(value));
    at = end;
  }
  return out + template.slice(at);
};

/** Validate at publish time: every filter must exist. Throws on an unknown one. */
export const validateTemplate = (template: string): void => {
  for (const { expr } of placeholdersOf(template)) {
    const [, ...filterSpecs] = splitPipes(expr);
    for (const spec of filterSpecs) {
      const { name } = parseFilterSpec(spec);
      if (!Object.hasOwn(filters, name)) throw new Error(`Unknown template filter: ${name}`);
    }
  }
};
