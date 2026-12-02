// Setup for every test that needs Postgres (db, engine, api, worker): migrate once, start each test from an empty
// schema with the two seeded accounts, a reset fake platform and an empty definition cache; after each test the
// queue counters must be exact (a test opts out with allowCounterDrift()).
import { afterAll, afterEach, beforeAll, beforeEach } from "vitest";
import { clearDefinitionCacheForTests } from "../../src/matcher/automation-cache.js";
import { closeTestDb, migrateOnce, seedAccounts, testDb, truncateAll } from "./db.js";
import { counterCheckWanted, expectCountersExact, resetCounterCheck } from "./expect.js";
import { platform } from "./fake-platform.js";

beforeAll(async () => { await migrateOnce(); });

beforeEach(async () => {
  resetCounterCheck();
  await truncateAll(testDb());
  await seedAccounts(testDb());
  platform.reset();
  clearDefinitionCacheForTests();
});

afterEach(async () => {
  if (counterCheckWanted()) await expectCountersExact(testDb());
});

afterAll(async () => { await closeTestDb(); });
