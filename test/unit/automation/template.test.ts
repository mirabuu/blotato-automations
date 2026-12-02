// `{{ path | filter | filter:"arg" }}` templates: rendering and publish-time validation.
import { describe, expect, it } from "vitest";
import { getPath, renderTemplate, validateTemplate } from "../../../src/automation/template.js";

const context = { user: { username: "Ann" }, vars: { email: "  a@b.co ", empty: "", none: null, n: 0 } };

describe("renderTemplate", () => {
  it.each([
    ["Hi {{ user.username }}!", "Hi Ann!"],
    ["{{user.username}}", "Ann"],
    ["{{ user.missing }}|{{ nothing.at.all }}", "|"],
    ["{{ vars.none }}", ""],
    ["{{ vars.n }}", "0"],
    ["{{ user.username | lower }}", "ann"],
    ["{{ user.username | upper }}", "ANN"],
    ["[{{ vars.email | trim }}]", "[a@b.co]"],
    ["{{ vars.email | trim | urlencode }}", "a%40b.co"],
    ['{{ vars.empty | default:"friend" }}', "friend"],
    ['{{ vars.none | default:"friend" }}', "friend"],
    ['{{ user.missing | default:"friend" }}', "friend"],
    ["{{ vars.empty | default }}", ""],
    ['{{ user.username | default:"friend" }}', "Ann"],
    ["{{ user.username | default:friend | upper }}", "ANN"],
    ["[{{ user.missing | upper }}{{ vars.none | lower }}{{ user.missing | trim | urlencode }}]", "[]"],
    ["no placeholders", "no placeholders"],
  ])("%s → %s", (template, expected) => {
    expect(renderTemplate(template, context)).toBe(expected);
  });

  it("refuses an unknown filter", () => {
    expect(() => renderTemplate("{{ user.username | shout }}", context)).toThrow("Unknown template filter: shout");
  });
});

describe("validateTemplate", () => {
  it.each(["{{ x }}", "{{ x | lower | upper }}", '{{ x | default:"y" }}', "plain"])("accepts %s", (template) => {
    expect(() => validateTemplate(template)).not.toThrow();
  });

  it.each(["{{ x | shout }}", '{{ x | lower | pad:"3" }}'])("refuses %s", (template) => {
    expect(() => validateTemplate(template)).toThrow("Unknown template filter");
  });
});

describe("getPath", () => {
  it("walks objects and stops at anything that is not one", () => {
    expect(getPath({ a: { b: 1 } }, "a.b")).toBe(1);
    expect(getPath({ a: "text" }, "a.length")).toBeUndefined();
    expect(getPath(null, "a")).toBeUndefined();
  });
});

describe("filter arguments", () => {
  it.each([
    ['{{ vars.url | default:"https://blotato.com" }}', "https://blotato.com"],
    ['{{ vars.x | default:"a|b" | upper }}', "A|B"],
    ['{{ vars.x | default:"}" }}', "}"],
    ['{{ vars.x | default:"a:b:c" }}', "a:b:c"],
  ])("keeps a quoted argument whole: %s → %s", (template, expected) => {
    expect(renderTemplate(template, { vars: {} })).toBe(expected);
  });

  it("validates the filter names around a quoted pipe", () => {
    expect(() => validateTemplate('{{ x | default:"a|b" | upper }}')).not.toThrow();
    expect(() => validateTemplate('{{ x | default:"a|b" | shout }}')).toThrow("Unknown template filter: shout");
  });
});

describe("hostile templates", () => {
  it("scans in linear time: an unclosed placeholder of 2000 characters returns at once", () => {
    const started = performance.now();
    validateTemplate("{{" + " ".repeat(1998));
    validateTemplate("{{ x }}{{ " + "a".repeat(1990));
    renderTemplate("{{" + " ".repeat(1998), {});
    expect(performance.now() - started).toBeLessThan(100);
  });

  it.each(["constructor", "__proto__", "toString", "valueOf", "hasOwnProperty"])("refuses %s as a filter: only the whitelist's own names are filters", (name) => {
    expect(() => validateTemplate(`{{ x | ${name} }}`)).toThrow(`Unknown template filter: ${name}`);
    expect(() => renderTemplate(`{{ x | ${name} }}`, {})).toThrow(`Unknown template filter: ${name}`);
  });

  it("reads own properties only: a path through the prototype renders nothing", () => {
    expect(renderTemplate("[{{ vars.constructor }}{{ vars.__proto__ }}{{ vars.toString }}]", { vars: {} })).toBe("[]");
    expect(getPath({ a: {} }, "a.constructor")).toBeUndefined();
  });

  it("leaves an unclosed placeholder as text", () => {
    expect(renderTemplate("a {{ x }} b {{ y", { x: 1 })).toBe("a 1 b {{ y");
  });
});
