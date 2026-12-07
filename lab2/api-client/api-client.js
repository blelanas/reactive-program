// api-client.js — resilient client: rate limit + per-attempt timeout + total deadline
// + retries with full-jitter backoff + Retry-After + cancellation + idempotency guard.
import { realClock, sleep } from './clock.js';
import { TokenBucket } from './token-bucket.js';
import {
  HttpError, NetworkError, AttemptTimeoutError, DeadlineExceededError,
  CancelledError, RetriesExhaustedError,
} from './errors.js';

const IDEMPOTENT_METHODS = new Set(['GET', 'HEAD', 'PUT', 'DELETE', 'OPTIONS']);

const DEFAULTS = {
  ratePerSecond: 10,
  burst: 10,
  attemptTimeoutMs: 1000,
  totalDeadlineMs: 5000,
  maxRetries: 3,
  baseDelayMs: 100,     // backoff base
  maxDelayMs: 2000,     // backoff cap
};

/** Retry-After is either delta-seconds ("2") or an HTTP date. Returns ms or null. */
export function parseRetryAfter(value, nowMs = Date.now()) {
  if (value == null) return null;
  const v = String(value).trim();
  if (/^\d+$/.test(v)) return Number(v) * 1000;
  const date = Date.parse(v);
  return Number.isNaN(date) ? null : Math.max(0, date - nowMs);
}

export class ApiClient {
  /**
   * @param {object} opts ClientOptions + optional injections for testing:
   *   clock  { now, setTimeout, clearTimeout }   (default: real timers)
   *   fetch  (url, init) => Promise<Response>    (default: global fetch)
   *   random () => number in [0,1)               (default: Math.random)
   */
  constructor(opts = {}) {
    this.opts = { ...DEFAULTS, ...opts };
    this.clock = opts.clock ?? realClock;
    this.fetchImpl = opts.fetch ?? ((url, init) => globalThis.fetch(url, init));
    this.random = opts.random ?? Math.random;
    this.limiter = opts.limiter ?? new TokenBucket({
      ratePerSecond: this.opts.ratePerSecond, burst: this.opts.burst, clock: this.clock,
    });
    this.stats = { calls: 0, attempts: 0, retries: 0, succeeded: 0, failed: 0 };
  }

  get(url, init = {}) {
    return this.request(url, { ...init, method: 'GET' });
  }

  post(url, body, init = {}) {
    return this.request(url, { ...init, method: 'POST', body });
  }

  /** Full-jitter backoff: random(0, min(cap, base * 2^attempt)). */
  backoffMs(attempt) {
    const { baseDelayMs, maxDelayMs } = this.opts;
    return this.random() * Math.min(maxDelayMs, baseDelayMs * 2 ** attempt);
  }

  async request(url, init = {}) {
    const { signal: callerSignal, idempotencyKey, ...fetchInit } = init;
    const method = (fetchInit.method ?? 'GET').toUpperCase();
    const headers = new Headers(fetchInit.headers);
    if (idempotencyKey) headers.set('Idempotency-Key', idempotencyKey);

    // Idempotency guard: never retry POST/PATCH unless an idempotency key is supplied.
    const mayRetry = IDEMPOTENT_METHODS.has(method) || Boolean(idempotencyKey);

    const { attemptTimeoutMs, totalDeadlineMs, maxRetries } = this.opts;
    const { clock } = this;
    this.stats.calls++;

    // One signal that fires on caller cancel OR total deadline.
    const deadlineCtl = new AbortController();
    const deadlineAt = clock.now() + totalDeadlineMs;
    const deadlineTimer = clock.setTimeout(
      () => deadlineCtl.abort(new DeadlineExceededError(totalDeadlineMs)), totalDeadlineMs);
    const signal = callerSignal
      ? AbortSignal.any([callerSignal, deadlineCtl.signal])
      : deadlineCtl.signal;

    // Turn an abort reason into the right typed error.
    const abortError = () => signal.reason instanceof DeadlineExceededError
      ? signal.reason
      : new CancelledError(signal.reason);

    try {
      for (let attempt = 0; ; attempt++) {
        let lastError;

        // 1) wait for a rate-limit token (cancellable)
        try {
          await this.limiter.acquire(signal);
        } catch {
          throw abortError();
        }

        // 2) one attempt with its own timeout
        const attemptCtl = new AbortController();
        const attemptTimer = clock.setTimeout(
          () => attemptCtl.abort(new AttemptTimeoutError(attemptTimeoutMs)), attemptTimeoutMs);
        this.stats.attempts++;

        try {
          const res = await this.fetchImpl(url, {
            ...fetchInit, method, headers,
            signal: AbortSignal.any([signal, attemptCtl.signal]),  // cancels the in-flight request
          });
          if (res.ok) {
            this.stats.succeeded++;
            return res;
          }
          await res.body?.cancel().catch(() => {});                // free the socket
          lastError = new HttpError(res.status, {
            retryAfterMs: parseRetryAfter(res.headers.get('retry-after')),
          });
        } catch (err) {
          if (signal.aborted) throw abortError();                   // caller cancel / deadline
          lastError = attemptCtl.signal.aborted ? attemptCtl.signal.reason : new NetworkError(err);
        } finally {
          clock.clearTimeout(attemptTimer);
        }

        // 3) decide whether to retry
        if (!lastError.retryable || !mayRetry) throw lastError;
        if (attempt >= maxRetries) throw new RetriesExhaustedError(attempt + 1, lastError);

        const delay = lastError.retryAfterMs ?? this.backoffMs(attempt);  // honour Retry-After
        if (clock.now() + delay >= deadlineAt) throw new DeadlineExceededError(totalDeadlineMs);

        this.stats.retries++;
        try {
          await sleep(clock, delay, signal);                         // cancellable backoff
        } catch {
          throw abortError();
        }
      }
    } catch (err) {
      this.stats.failed++;
      throw err;
    } finally {
      clock.clearTimeout(deadlineTimer);                             // no dangling timers
    }
  }
}
