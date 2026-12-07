// Exercise 2 — the analytics pipelines. Each takes the shared events$ and returns an observable.
// Every piece of state is evicted by time, so memory stays bounded (see REPORT.md).
import {
  Observable, merge, interval, of, EMPTY, concat, timer, asyncScheduler,
} from 'rxjs';
import {
  windowTime, mergeMap, count, filter, map, scan, groupBy, debounceTime, takeWhile, reduce,
  catchError, switchMap, distinctUntilChanged,
} from 'rxjs/operators';
import { ShopEvent } from './generator.ts';
import { slidingCount, rateLimitPerKey } from './operators.ts';

const now = () => asyncScheduler.now();

// ---------- 1. Live KPIs ----------

/** events per second: tumbling 1 s windows -> count */
export const eventsPerSecond = (events$: Observable<ShopEvent>) =>
  events$.pipe(windowTime(1000), mergeMap(w => w.pipe(count())));

/** revenue of the last `windowMs` (sliding), emitted every `everyMs` */
export function revenueLast(events$: Observable<ShopEvent>, windowMs = 5 * 60_000, everyMs = 1000) {
  const purchases$ = events$.pipe(filter(e => e.type === 'purchase'), map(e => e.payload.amount ?? 0));
  const tick$ = interval(everyMs).pipe(map(() => null));
  return merge(purchases$, tick$).pipe(
    scan((st, amount) => {
      const t = now();
      if (amount !== null) { st.q.push({ amount, t }); st.sum += amount; }
      while (st.q.length && st.q[0].t <= t - windowMs) st.sum -= st.q.shift()!.amount;   // evict
      st.emit = amount === null;
      return st;
    }, { q: [] as { amount: number; t: number }[], sum: 0, emit: false }),
    filter(st => st.emit),
    map(st => +st.sum.toFixed(2)),
  );
}

/** sessions with at least one event in the last `idleMs`, emitted every `everyMs` */
export function activeSessions(events$: Observable<ShopEvent>, idleMs = 30_000, everyMs = 1000) {
  const tick$ = interval(everyMs).pipe(map(() => null));
  return merge(events$, tick$).pipe(
    scan((st, e) => {
      const t = now();
      if (e) { st.last.delete(e.sessionId); st.last.set(e.sessionId, t); }   // Map ordered by last activity
      else {
        for (const [k, lt] of st.last) { if (lt <= t - idleMs) st.last.delete(k); else break; }  // evict idle
      }
      st.emit = e === null;
      return st;
    }, { last: new Map<string, number>(), emit: false }),
    filter(st => st.emit),
    map(st => st.last.size),
  );
}

// ---------- 2. Top-N search terms ----------

/** top `n` terms of the last `windowMs`, emitted every `everyMs`. Counts are decremented on eviction. */
export function topTerms(events$: Observable<ShopEvent>, n = 10, windowMs = 60_000, everyMs = 5000) {
  const terms$ = events$.pipe(filter(e => e.type === 'search'), map(e => e.payload.term!));
  const tick$ = interval(everyMs).pipe(map(() => null));
  return merge(terms$, tick$).pipe(
    scan((st, term) => {
      const t = now();
      if (term !== null) { st.q.push({ term, t }); st.counts.set(term, (st.counts.get(term) ?? 0) + 1); }
      while (st.q.length && st.q[0].t <= t - windowMs) {               // evict searches older than 1 min
        const old = st.q.shift()!;
        const c = st.counts.get(old.term)! - 1;
        if (c === 0) st.counts.delete(old.term); else st.counts.set(old.term, c);
      }
      st.emit = term === null;
      return st;
    }, { q: [] as { term: string; t: number }[], counts: new Map<string, number>(), emit: false }),
    filter(st => st.emit),
    map(st => [...st.counts].sort((a, b) => b[1] - a[1]).slice(0, n)),
  );
}

/** search-as-you-type: wait for a 300 ms pause, ignore repeats, cancel the previous request */
export function searchAsYouType(keystrokes$: Observable<string>, api: (q: string) => Observable<string[]>) {
  return keystrokes$.pipe(
    debounceTime(300),
    distinctUntilChanged(),
    switchMap(q => api(q).pipe(map(results => ({ q, results })), catchError(() => of({ q, results: [] as string[] })))),
  );
}

// ---------- 3. Session funnel ----------

export interface FunnelRecord {
  sessionId: string;
  status: 'started' | 'purchased' | 'abandoned';
  clickToCartMs?: number | null;
  cartToPurchaseMs?: number | null;
}

/**
 * One group per session. A group is RELEASED (duration selector) when the session purchases
 * or stays idle for `abandonMs` -> no session is kept forever.
 */
export function funnel(events$: Observable<ShopEvent>, abandonMs = 30 * 60_000): Observable<FunnelRecord> {
  return events$.pipe(
    groupBy(e => e.sessionId, {
      duration: g => merge(g.pipe(debounceTime(abandonMs)), g.pipe(filter(e => e.type === 'purchase'))),
    }),
    mergeMap(g => concat(
      of<FunnelRecord>({ sessionId: g.key, status: 'started' }),
      g.pipe(
        takeWhile(e => e.type !== 'purchase', true),                 // stop at the purchase (inclusive)
        reduce((st, e) => {
          if (e.type === 'click' && st.click === null) st.click = e.ts;
          if (e.type === 'add_to_cart' && st.cart === null && st.click !== null) st.cart = e.ts;
          if (e.type === 'purchase') st.purchase = e.ts;
          return st;
        }, { click: null as number | null, cart: null as number | null, purchase: null as number | null }),
        map((st): FunnelRecord => ({
          sessionId: g.key,
          status: st.purchase !== null ? 'purchased' : 'abandoned',
          clickToCartMs: st.click !== null && st.cart !== null ? st.cart - st.click : null,
          cartToPurchaseMs: st.cart !== null && st.purchase !== null ? st.purchase - st.cart : null,
        })),
      ),
    ).pipe(catchError(() => EMPTY))),                                // one bad session can't kill the stream
  );
}

// ---------- 4. Bot detector ----------

export interface BotAlert { userId: string; count: number; at: number }

/** > `limit` events in any `windowMs` window from one user, at most once per `quietMs` per user */
export function botDetector(events$: Observable<ShopEvent>, limit = 50, windowMs = 5000, quietMs = 60_000) {
  return events$.pipe(
    groupBy(e => e.userId, { duration: g => g.pipe(debounceTime(windowMs)) }),  // release idle users
    mergeMap(g => g.pipe(
      slidingCount(windowMs),
      filter(c => c > limit),
      map((c): BotAlert => ({ userId: g.key, count: c, at: now() })),
      catchError(() => EMPTY),
    )),
    rateLimitPerKey(a => a.userId, quietMs),
  );
}

// fake search API used by the search-as-you-type demo
const CATALOG = ['shoes', 'shirt', 'shorts', 'jacket', 'jeans', 'phone', 'phone case', 'laptop', 'lamp', 'watch'];
export const fakeApi = (q: string) =>
  timer(50 + Math.random() * 300).pipe(map(() => CATALOG.filter(c => c.startsWith(q))));
