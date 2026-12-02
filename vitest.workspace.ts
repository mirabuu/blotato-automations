import { defineWorkspace } from "vitest/config";

// Two projects. `unit` needs nothing (no Postgres, no network, no timers) and runs files in parallel.
// `db` holds every test that needs the database: one database, so files run one after another, and each test
// starts from an empty schema (test/support/setup-db.ts).
export default defineWorkspace([
  { test: { name: "unit", include: ["test/unit/**/*.test.ts"] } },
  {
    test: {
      name: "db",
      include: ["test/{db,engine,api,worker}/**/*.test.ts"],
      setupFiles: ["test/support/setup-db.ts"],
      // One database: files must not run at once (each test truncates every table). `fileParallelism` alone is not
      // honoured per project in a vitest 2.1 workspace; one fork runs the files one after another.
      fileParallelism: false,
      pool: "forks",
      poolOptions: { forks: { singleFork: true } },
      testTimeout: 30_000, // no test waits on time; this only absorbs a slow, loaded machine
      hookTimeout: 30_000,
    },
  },
]);
