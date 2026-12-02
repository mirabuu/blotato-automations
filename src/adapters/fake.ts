import { ok, err, type Result } from "../automation/result.js";
import type { PlatformAccount, AdapterError, PlatformAdapter, ReconcileAnswer, SendReceipt, SendRequest } from "./types.js";

type SentRecord = { accountId: string; request: SendRequest; platformObjectId: string; at: Date };

/**
 * In-memory platform for tests and the demo. Records every send, and lets a
 * test inject the next error (by request type) to exercise the error classes.
 */
export class FakeAdapter implements PlatformAdapter {
  readonly sent: SentRecord[] = [];
  private failures: Array<{ appliesTo: (request: SendRequest) => boolean; error: AdapterError; remaining: number; delivered: boolean }> = [];
  private platformObjectIdSeq = 0;
  /** Simulated platform latency per call (ms). */
  latencyMs = 0;
  /** Fault injection: the read-back endpoint is down (an abandoned `sending` row must go dead, not resend). */
  reconcileUnavailable = false;

  /** Forget everything a test did: sent messages, injected failures, latency, the read-back switch, the id sequence. */
  reset(): void {
    this.sent.length = 0;
    this.failures = [];
    this.platformObjectIdSeq = 0;
    this.latencyMs = 0;
    this.reconcileUnavailable = false;
  }

  /** The next `times` matching calls answer `error`. `delivered`: the platform carried the call out all the same (a timeout after delivery). */
  failNext(appliesTo: (request: SendRequest) => boolean, error: AdapterError, times = 1, options: { delivered?: boolean } = {}): void {
    this.failures.push({ appliesTo, error, remaining: times, delivered: options.delivered ?? false });
  }

  async send(account: PlatformAccount, request: SendRequest): Promise<Result<SendReceipt, AdapterError>> {
    if (this.latencyMs) await new Promise((r) => setTimeout(r, this.latencyMs));
    const failure = this.failures.find((x) => x.remaining > 0 && x.appliesTo(request));
    if (failure) {
      failure.remaining -= 1;
      if (failure.delivered) this.sent.push({ accountId: account.id, request, platformObjectId: `pf_${++this.platformObjectIdSeq}`, at: new Date() });
      return err(failure.error);
    }
    const platformObjectId = `pf_${++this.platformObjectIdSeq}`;
    this.sent.push({ accountId: account.id, request, platformObjectId, at: new Date() });
    const mode = request.type === "dm.private_reply" ? "private_reply" : request.type === "dm.send" ? "standard" : request.type;
    return ok({ platformObjectId, mode, ...(request.type === "dm.private_reply" ? { recipientId: request.recipientId } : {}) });
  }

  async reconcile(account: PlatformAccount, request: SendRequest): Promise<ReconcileAnswer> {
    if (this.reconcileUnavailable) return { kind: "unavailable" };
    const key = JSON.stringify(request);
    const hit = this.sent.find((s) => s.accountId === account.id && JSON.stringify(s.request) === key);
    return hit ? { kind: "found", receipt: { platformObjectId: hit.platformObjectId, mode: request.type } } : { kind: "absent" };
  }

  sentTexts(type?: SendRequest["type"]): string[] {
    return this.sent.filter((s) => !type || s.request.type === type).map((s) => ("text" in s.request ? s.request.text : ""));
  }
}
