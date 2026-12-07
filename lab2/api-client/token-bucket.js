// token-bucket.js — async rate limiter.
// - refills `ratePerSecond` tokens per second, holds at most `burst` tokens
// - acquire() resolves when a token is available
// - strict FIFO: once someone is waiting, newcomers queue behind them (fair for 100s of callers)
// - refill is computed from elapsed time (no setInterval: it drifts and keeps the process alive)
// - at most ONE timer exists, and only while someone is waiting
import { realClock } from './clock.js';

export class TokenBucket {
  constructor({ ratePerSecond = 10, burst = 10, clock = realClock } = {}) {
    this.rate = ratePerSecond;
    this.capacity = burst;
    this.clock = clock;
    this.tokens = burst;              // start full
    this.lastRefill = clock.now();
    this.waiters = [];                // FIFO queue of { resolve, reject, signal, onAbort }
    this.timer = null;
  }

  #refill() {
    const now = this.clock.now();
    const elapsed = now - this.lastRefill;
    if (elapsed > 0) {
      this.tokens = Math.min(this.capacity, this.tokens + (elapsed * this.rate) / 1000);
      this.lastRefill = now;
    }
  }

  /** Resolves when a token has been taken. Rejects with signal.reason if aborted while waiting. */
  acquire(signal) {
    if (signal?.aborted) return Promise.reject(signal.reason);

    this.#refill();
    if (this.waiters.length === 0 && this.tokens >= 1) {   // fast path, nobody ahead of us
      this.tokens -= 1;
      return Promise.resolve();
    }

    return new Promise((resolve, reject) => {
      const waiter = { resolve, reject, signal, onAbort: null };
      if (signal) {
        waiter.onAbort = () => {
          const i = this.waiters.indexOf(waiter);
          if (i !== -1) this.waiters.splice(i, 1);
          if (this.waiters.length === 0) this.#clearTimer();  // no dangling timer after cancel
          reject(signal.reason);
        };
        signal.addEventListener('abort', waiter.onAbort, { once: true });
      }
      this.waiters.push(waiter);
      this.#schedule();
    });
  }

  #drain() {
    this.timer = null;
    this.#refill();
    while (this.waiters.length > 0 && this.tokens >= 1) {
      const w = this.waiters.shift();
      this.tokens -= 1;
      w.signal?.removeEventListener('abort', w.onAbort);
      w.resolve();
    }
    this.#schedule();
  }

  #schedule() {
    if (this.timer !== null || this.waiters.length === 0) return;
    const missing = 1 - this.tokens;                         // tokens needed for next waiter
    const waitMs = Math.max(0, Math.ceil((missing * 1000) / this.rate));
    this.timer = this.clock.setTimeout(() => this.#drain(), waitMs);
  }

  #clearTimer() {
    if (this.timer !== null) {
      this.clock.clearTimeout(this.timer);
      this.timer = null;
    }
  }

  get pending() {
    return this.waiters.length;
  }
}
