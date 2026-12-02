import { FakeAdapter } from "./fake.js";
import type { AdapterLookup } from "./types.js";
import { INTERNAL_PLATFORM, WebhookAdapter } from "./webhook.js";

/**
 * The process's adapters: `blotato` (internal actions) is the customer-webhook adapter; every social platform is
 * the in-memory fake. Blotato's existing send services take the fake's place, one adapter per platform.
 */
export const buildAdapterLookup = (): AdapterLookup => {
  const webhook = new WebhookAdapter();
  const fake = new FakeAdapter();
  return (platform) => (platform === INTERNAL_PLATFORM ? webhook : fake);
};
