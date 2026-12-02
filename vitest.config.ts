import { defineConfig } from "vitest/config";

// Projects live in vitest.workspace.ts; coverage is configured once here and merged across them.
export default defineConfig({
  test: {
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      exclude: [
        // What Blotato already has and this design only references, and process wiring.
        "src/bin/**",
        "src/config.ts",
        "src/shutdown.ts",
        "src/log.ts",
        "src/adapters/lookup.ts",
        // Types and the test double.
        "src/db/rows.ts",
        "src/adapters/types.ts",
        "src/adapters/fake.ts",
      ],
      // Floors at what the suite reaches (a ratchet: raise them when coverage rises, never lower them to pass).
      thresholds: {
        statements: 98, branches: 94, functions: 97, lines: 98,
        "src/automation/**": { lines: 100, branches: 98 },
        "src/adapters/webhook.ts": { lines: 100, branches: 100 },
        "src/ingress/**": { lines: 100, branches: 100 },
        "src/advancer/**": { lines: 100, branches: 92 },
        "src/matcher/**": { lines: 98, branches: 92 }, // the gap: an event consumed concurrently under the contact lock (unreachable)
        "src/sender/**": { lines: 97, branches: 94 },
        "src/sender/sender.ts": { lines: 95, branches: 91 }, // per file: an aggregate would hide it; the gap is defensive catch branches
        "src/worker/worker.ts": { lines: 100, branches: 77 }, // the remaining branches are option defaults (pid worker id, logger)
        "src/worker/**": { lines: 100, branches: 96 },
        "src/api/**": { lines: 98, branches: 95 }, // the gap: Postgres class 22/23 errors the validation now stops first
        "src/db/**": { lines: 95, branches: 90 }, // the gap: migrate.ts's CLI entry, a reconnect attempt that fails while Postgres is down
      },
      reportOnFailure: true, // a flaky test must not hide the numbers
      reporter: ["text-summary", "text", "json-summary"],
    },
  },
});
