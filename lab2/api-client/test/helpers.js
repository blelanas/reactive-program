// helpers.js — fake clock + scripted fake fetch, so tests are deterministic and run in ms.

const flushMicrotasks = async () => {
  for (let i = 0; i < 20; i++) await new Promise(r => setImmediate(r));
};

export class FakeClock {
  constructor() {
    this.t = 0;
    this.timers = new Map();
    this.nextId = 1;
  }

  now() { return this.t; }

  setTimeout(fn, ms) {
    const id = this.nextId++;
    this.timers.set(id, { id, at: this.t + Math.max(0, ms), fn });
    return id;
  }

  clearTimeout(id) { this.timers.delete(id); }

  /** Number of timers still scheduled (used to detect dangling timers). */
  get pending() { return this.timers.size; }

  /** Move time forward by `ms`, firing due timers in order and letting promises settle. */
  async advance(ms) {
    const end = this.t + ms;
    await flushMicrotasks();
    for (;;) {
      let next = null;
      for (const tm of this.timers.values()) {
        if (tm.at <= end && (!next || tm.at < next.at || (tm.at === next.at && tm.id < next.id))) next = tm;
      }
      if (!next) break;
      this.timers.delete(next.id);
      this.t = next.at;
      next.fn();
      await flushMicrotasks();
    }
    this.t = end;
    await flushMicrotasks();
  }
}

/**
 * Fake fetch driven by a script. Each call consumes the next step:
 *   200 / 404 / 503 ...           -> Response with that status
 *   { status, headers }           -> Response with headers (e.g. Retry-After)
 *   'hang'                        -> never resolves, rejects when the signal aborts
 *   'network'                     -> rejects like a connection reset
 * Every call is recorded in fetch.calls = [{ url, init, at }].
 */
export function scriptedFetch(clock, steps) {
  const fn = async (url, init) => {
    const step = steps[Math.min(fn.calls.length, steps.length - 1)];
    fn.calls.push({ url, init, at: clock.now() });
    const { signal } = init;
    if (signal.aborted) throw signal.reason;

    if (step === 'hang') {
      return new Promise((_, reject) => {
        signal.addEventListener('abort', () => { fn.aborted++; reject(signal.reason); }, { once: true });
      });
    }
    if (step === 'network') throw new TypeError('fetch failed (ECONNRESET)');

    const { status, headers } = typeof step === 'number' ? { status: step } : step;
    return new Response(status === 204 ? null : 'body', { status, headers });
  };
  fn.calls = [];
  fn.aborted = 0;
  return fn;
}
