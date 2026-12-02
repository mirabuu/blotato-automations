import { lookup as dnsLookup } from "node:dns/promises";
import { ok, err, type Result } from "../automation/result.js";
import { isPrivateAddress, webhookUrlProblem } from "../automation/urls.js";
import type { PlatformAccount, AdapterError, PlatformAdapter, ReconcileAnswer, SendReceipt, SendRequest } from "./types.js";

/** The sentinel platform of internal actions (`http.webhook`) and of internal events. */
export const INTERNAL_PLATFORM = "blotato";
/** A customer webhook call gives up after this long. */
export const WEBHOOK_CALL_TIMEOUT_MS = 5000;

/** Internal rows have no social account; this stands in so the adapter interface stays one shape. */
export const INTERNAL_ACCOUNT: PlatformAccount = { id: INTERNAL_PLATFORM, platform: INTERNAL_PLATFORM, access_token: null, platform_user_id: INTERNAL_PLATFORM };

/**
 * The adapter of platform `blotato`: customer webhooks. Internal actions are
 * at-least-once with an idempotency header: 5xx/429 retryable,
 * other 4xx terminal, and no read-back — an abandoned `sending` row is simply requeued by the sweep.
 *
 * Where it may call: the URL was checked at publish, and is checked again at send, because a
 * host name can resolve somewhere else later: every address it resolves to must be public, and redirects are
 * not followed (a 3xx is a terminal answer). The resolved address is not pinned for the connection itself, so
 * a host that changes its answer between the check and the call is the remaining gap.
 */
type LookupAll = (host: string) => Promise<ReadonlyArray<{ address: string }>>;
const lookupAll: LookupAll = (host) => dnsLookup(host, { all: true });

export class WebhookAdapter implements PlatformAdapter {
  constructor(private readonly fetchImpl: typeof fetch = fetch, private readonly lookup: LookupAll = lookupAll) {}

  async send(_account: PlatformAccount, request: SendRequest): Promise<Result<SendReceipt, AdapterError>> {
    if (request.type !== "http.webhook") return err({ errorClass: "bug", code: "wrong_adapter", message: `${request.type} is a platform action` });
    const destination = await this.destinationProblem(request.url);
    if (destination?.kind === "refused") return err({ errorClass: "terminal", code: "forbidden_destination", message: destination.message });
    if (destination?.kind === "unresolved") return err({ errorClass: "retryable", code: "dns", message: destination.message, retryAfterSecs: 15 });
    try {
      const res = await this.fetchImpl(request.url, {
        method: "POST",
        headers: { "content-type": "application/json", "x-blotato-idempotency-key": request.idempotencyKey },
        body: JSON.stringify(request.body),
        signal: AbortSignal.timeout(WEBHOOK_CALL_TIMEOUT_MS),
        redirect: "manual",
      });
      if (res.ok) return ok({ platformObjectId: "", mode: "webhook", httpStatus: res.status });
      if (res.status >= 500 || res.status === 429) return err({ errorClass: "retryable", code: String(res.status), message: res.statusText, retryAfterSecs: 30 });
      return err({ errorClass: "terminal", code: String(res.status), message: res.statusText });
    } catch (e) {
      return err({ errorClass: "retryable", code: "network", message: String(e), retryAfterSecs: 15 });
    }
  }

  /**
   * Why the URL may not be called now: `refused` for a private destination (terminal), `unresolved` when the host
   * name cannot be looked up (retryable: the call is never made unchecked, since fetch would look the name up again
   * and could get another answer), or undefined.
   */
  private async destinationProblem(url: string): Promise<{ kind: "refused" | "unresolved"; message: string } | undefined> {
    const problem = webhookUrlProblem(url);
    if (problem) return { kind: "refused", message: problem };
    const host = new URL(url).hostname.replace(/^\[|\]$/g, "");
    let addresses: ReadonlyArray<{ address: string }>;
    try { addresses = await this.lookup(host); } catch (error) { return { kind: "unresolved", message: `cannot resolve ${host}: ${String(error)}` }; }
    const privateAddress = addresses.find((a) => isPrivateAddress(a.address));
    return privateAddress ? { kind: "refused", message: `webhook host ${host} resolves to ${privateAddress.address}, a private address` } : undefined;
  }

  async reconcile(): Promise<ReconcileAnswer> {
    return { kind: "absent" }; // at-least-once: the customer dedups on the idempotency key, so an abandoned row is sent again
  }
}
