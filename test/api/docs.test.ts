// docs/api.md lists every route the server registers, and nothing else: a route cannot drift from its reference.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { buildServer } from "../../src/api/server.js";
import { testDb } from "../support/db.js";

/** "METHOD /path" for each route, from Fastify's route tree (HEAD, which Fastify adds to every GET, left out). */
const registeredRoutes = (tree: string): string[] => {
  const routes: string[] = [];
  const pathAtDepth: string[] = [];
  for (const line of tree.split("\n")) {
    const match = /^((?:│ {3}| {4})*)[├└]── (\S+) \(([^)]*)\)/.exec(line);
    if (!match) continue;
    const depth = match[1]!.length / 4;
    pathAtDepth[depth] = (depth > 0 ? pathAtDepth[depth - 1]! : "") + match[2]!;
    for (const method of match[3]!.split(", ")) if (method !== "HEAD") routes.push(`${method} ${pathAtDepth[depth]}`);
  }
  return routes.sort();
};

/** "METHOD /path" for each row of the first table in docs/api.md. */
const documentedRoutes = (): string[] => {
  const doc = readFileSync(new URL("../../docs/api.md", import.meta.url), "utf8");
  return [...doc.matchAll(/^\| (GET|POST|PUT|PATCH|DELETE) \| (\S+) \|/gm)].map((m) => `${m[1]} ${m[2]}`).sort();
};

describe("docs/api.md", () => {
  it("documents exactly the routes the server registers", async () => {
    const app = await buildServer(testDb());
    try {
      await app.ready();
      const registered = registeredRoutes(app.printRoutes({ commonPrefix: false }));
      expect(registered.length).toBeGreaterThan(5);
      expect(documentedRoutes()).toEqual(registered);
    } finally {
      await app.close();
    }
  });
});
