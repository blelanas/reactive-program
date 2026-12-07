// errors.js — typed errors so callers can react with `instanceof` instead of parsing messages.

export class ApiClientError extends Error {
  constructor(message, options) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Server answered with a non-2xx status. `retryable` is true for 429 and 503. */
export class HttpError extends ApiClientError {
  constructor(status, { retryAfterMs = null } = {}) {
    super(`HTTP ${status}`);
    this.status = status;
    this.retryable = status === 429 || status === 503;
    this.retryAfterMs = retryAfterMs;
  }
}

/** Connection refused/reset, DNS failure… (retryable). */
export class NetworkError extends ApiClientError {
  constructor(cause) {
    super(`Network error: ${cause?.message ?? cause}`, { cause });
    this.retryable = true;
  }
}

/** A single attempt took longer than attemptTimeoutMs (retryable). */
export class AttemptTimeoutError extends ApiClientError {
  constructor(ms) {
    super(`Attempt timed out after ${ms} ms`);
    this.retryable = true;
  }
}

/** The total deadline across all attempts was reached. */
export class DeadlineExceededError extends ApiClientError {
  constructor(ms) {
    super(`Total deadline of ${ms} ms exceeded`);
  }
}

/** The caller aborted via its AbortSignal. */
export class CancelledError extends ApiClientError {
  constructor(reason) {
    super('Request cancelled by caller', { cause: reason });
  }
}

/** All retries were used and the last attempt still failed. */
export class RetriesExhaustedError extends ApiClientError {
  constructor(attempts, lastError) {
    super(`Failed after ${attempts} attempts: ${lastError.message}`, { cause: lastError });
    this.attempts = attempts;
    this.lastError = lastError;
  }
}
