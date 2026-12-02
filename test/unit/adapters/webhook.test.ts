// The customer-webhook adapter: what it posts, and how each answer is classed (at-least-once, no read-back).
import { describe, expect, it } from "vitest";
import { INTERNAL_ACCOUNT, WebhookAdapter } from "../../../src/adapters/webhook.js";
import type { SendRequest } from "../../../src/adapters/types.js";

const request: SendRequest = { type: "http.webhook", url: "https://example.com/h", body: { email: "a@b.co" }, idempotencyKey: "run:r1:step:s1:attempt:1" };

/** DNS that resolves every host to a public address, so no test reaches the network. */
const publicDns = async () => [{ address: "93.184.216.34" }];

/** A fetch that records its calls and answers `status`, or throws when `status` is an Error. */
const stubFetch = (status: number | Error, statusText = "") => {
  const calls: Array<{ url: string; init: RequestInit }> = [];
  const fetchImpl = (async (url: string, init: RequestInit) => {
    calls.push({ url, init });
    if (status instanceof Error) throw status;
    return new Response(null, { status, statusText });
  }) as unknown as typeof fetch;
  return { fetchImpl, calls };
};

describe("WebhookAdapter.send", () => {
  it("POSTs the JSON body with the idempotency header and a timeout", async () => {
    const { fetchImpl, calls } = stubFetch(204);
    expect(await new WebhookAdapter(fetchImpl, publicDns).send(INTERNAL_ACCOUNT, request)).toEqual({ ok: true, value: { platformObjectId: "", mode: "webhook", httpStatus: 204 } });
    expect(calls).toHaveLength(1);
    expect(calls[0]!.url).toBe("https://example.com/h");
    expect(calls[0]!.init).toMatchObject({
      method: "POST",
      headers: { "content-type": "application/json", "x-blotato-idempotency-key": "run:r1:step:s1:attempt:1" },
      body: JSON.stringify({ email: "a@b.co" }),
      redirect: "manual",
    });
    expect(calls[0]!.init.signal).toBeInstanceOf(AbortSignal);
  });

  it.each([
    [500, "retryable", 30],
    [503, "retryable", 30],
    [429, "retryable", 30],
    [400, "terminal", undefined],
    [404, "terminal", undefined],
  ])("classes HTTP %s as %s", async (status, errorClass, retryAfterSecs) => {
    const result = await new WebhookAdapter(stubFetch(status, "nope").fetchImpl, publicDns).send(INTERNAL_ACCOUNT, request);
    expect(result).toEqual({ ok: false, error: { errorClass, code: String(status), message: "nope", ...(retryAfterSecs ? { retryAfterSecs } : {}) } });
  });

  it("classes a network failure as retryable", async () => {
    const result = await new WebhookAdapter(stubFetch(new TypeError("fetch failed")).fetchImpl, publicDns).send(INTERNAL_ACCOUNT, request);
    expect(result).toMatchObject({ ok: false, error: { errorClass: "retryable", code: "network", retryAfterSecs: 15 } });
  });

  it("refuses a platform action as a bug, without calling out", async () => {
    const { fetchImpl, calls } = stubFetch(200);
    const result = await new WebhookAdapter(fetchImpl, publicDns).send(INTERNAL_ACCOUNT, { type: "dm.send", recipientId: "u1", text: "hi" });
    expect(result).toMatchObject({ ok: false, error: { errorClass: "bug", code: "wrong_adapter" } });
    expect(calls).toHaveLength(0);
  });
});

describe("WebhookAdapter.send: where it may call", () => {
  it.each([
    ["a host that resolves to a private address", "https://hooks.example.com/h", [{ address: "10.0.0.5" }]],
    ["a host that resolves to the metadata address", "https://hooks.example.com/h", [{ address: "169.254.169.254" }]],
    ["a host with one private address among public ones", "https://hooks.example.com/h", [{ address: "93.184.216.34" }, { address: "::1" }]],
    ["a literal private address", "https://192.168.1.1/h", [{ address: "192.168.1.1" }]],
    ["plain http", "http://hooks.example.com/h", [{ address: "93.184.216.34" }]],
  ])("refuses %s, terminally and without calling", async (_name, url, addresses) => {
    const { fetchImpl, calls } = stubFetch(200);
    const result = await new WebhookAdapter(fetchImpl, async () => addresses).send(INTERNAL_ACCOUNT, { ...request, url });
    expect(result).toMatchObject({ ok: false, error: { errorClass: "terminal", code: "forbidden_destination" } });
    expect(calls).toHaveLength(0);
  });

  it("does not call when the lookup fails: retryable, since fetch would look the name up again and could get another answer", async () => {
    const { fetchImpl, calls } = stubFetch(200);
    const result = await new WebhookAdapter(fetchImpl, async () => { throw new Error("SERVFAIL"); }).send(INTERNAL_ACCOUNT, request);
    expect(result).toMatchObject({ ok: false, error: { errorClass: "retryable", code: "dns" } });
    expect(calls).toHaveLength(0);
  });

  it("treats a redirect as terminal: it is not followed", async () => {
    const result = await new WebhookAdapter(stubFetch(302, "Found").fetchImpl, publicDns).send(INTERNAL_ACCOUNT, request);
    expect(result).toMatchObject({ ok: false, error: { errorClass: "terminal", code: "302" } });
  });
});

describe("WebhookAdapter.reconcile", () => {
  it("always answers absent: an abandoned row is sent again and the customer dedups on the key", async () => {
    expect(await new WebhookAdapter(stubFetch(200).fetchImpl, publicDns).reconcile()).toEqual({ kind: "absent" });
  });
});
