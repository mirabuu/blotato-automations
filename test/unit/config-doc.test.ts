// Every environment variable the code reads is documented: in .env.example and in docs/configuration.md.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

const root = fileURLToPath(new URL("../..", import.meta.url));
const filesUnder = (dir: string): string[] =>
  readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? filesUnder(path) : path.endsWith(".ts") ? [path] : [];
  });

/** Names read as process.env["X"], process.env.X or requireEnv("X") in src/, scripts/ and the test support. */
const variablesRead = (): string[] => {
  const names = new Set<string>();
  for (const file of [...filesUnder(join(root, "src")), ...filesUnder(join(root, "scripts")), ...filesUnder(join(root, "test/support"))]) {
    const source = readFileSync(file, "utf8");
    for (const m of source.matchAll(/process\.env(?:\["([A-Z_]+)"\]|\.([A-Z_]+))|requireEnv\("([A-Z_]+)"/g)) names.add((m[1] ?? m[2] ?? m[3])!);
  }
  return [...names].sort();
};

describe("configuration docs", () => {
  const read = variablesRead();

  it("finds the variables", () => {
    expect(read).toEqual(expect.arrayContaining(["DATABASE_URL", "TEST_DATABASE_URL", "PORT", "WORKER_QUEUES"]));
  });

  it.each(read)("%s is in .env.example and docs/configuration.md", (name) => {
    expect(readFileSync(join(root, ".env.example"), "utf8")).toMatch(new RegExp(`^#? ?${name}=`, "m"));
    expect(readFileSync(join(root, "docs/configuration.md"), "utf8")).toContain(`\`${name}\``);
  });
});
