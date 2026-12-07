// Reusable custom operators (Exercise 2 — requirement 5).
// Both keep BOUNDED state: entries older than the window are evicted.
// Time comes from asyncScheduler.now() so the operators work with TestScheduler (virtual time).
import { Observable, OperatorFunction, MonoTypeOperatorFunction, asyncScheduler } from 'rxjs';

/**
 * slidingCount(windowMs): for every input value, emits how many values arrived
 * in the last `windowMs` milliseconds (including this one).
 * State = a queue of timestamps, pruned on every value -> size <= values per window.
 */
export function slidingCount<T>(windowMs: number, scheduler = asyncScheduler): OperatorFunction<T, number> {
  return source => new Observable<number>(sub => {
    const times: number[] = [];
    let head = 0;                                   // index of the oldest timestamp still in the window
    return source.subscribe({
      next: () => {
        const now = scheduler.now();
        times.push(now);
        while (times[head] <= now - windowMs) head++;
        if (head > 1024 && head * 2 > times.length) { times.splice(0, head); head = 0; } // compact
        sub.next(times.length - head);
      },
      error: e => sub.error(e),
      complete: () => sub.complete(),
    });
  });
}

/**
 * rateLimitPerKey(keyFn, ms): lets a value through only if no value with the same key
 * passed during the last `ms` milliseconds. Other values are dropped.
 * State = Map<key, lastPassTime>. A key is deleted+re-inserted when it passes, so the Map is
 * ordered by time and expired keys are evicted from the front -> size <= keys active in `ms`.
 */
export function rateLimitPerKey<T, K>(keyFn: (v: T) => K, ms: number, scheduler = asyncScheduler): MonoTypeOperatorFunction<T> {
  return source => new Observable<T>(sub => {
    const last = new Map<K, number>();
    return source.subscribe({
      next: v => {
        const now = scheduler.now();
        for (const [k, t] of last) {                  // evict expired keys (oldest first)
          if (t <= now - ms) last.delete(k); else break;
        }
        const k = keyFn(v);
        if (last.has(k)) return;                      // still inside its quiet period -> drop
        last.set(k, now);
        sub.next(v);
      },
      error: e => sub.error(e),
      complete: () => sub.complete(),
    });
  });
}
