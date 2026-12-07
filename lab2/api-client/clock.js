// clock.js — time is injected so tests can use a fake clock (lab hint: "inject a clock and sleep").
// A clock is any object with: now() (ms), setTimeout(fn, ms) -> id, clearTimeout(id).

export const realClock = {
  now: () => performance.now(),
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (id) => clearTimeout(id),
};

/** Abortable sleep: resolves after `ms`, rejects with signal.reason if aborted.
 *  The timer is always cleared on abort, so cancelling never leaves a dangling timer. */
export function sleep(clock, ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const onAbort = () => {
      clock.clearTimeout(id);
      reject(signal.reason);
    };
    const id = clock.setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
