// Marble tests for the two custom operators (Exercise 2 deliverable) + the funnel abandon rule.
import { test } from 'node:test';
import { deepStrictEqual } from 'node:assert';
import { TestScheduler } from 'rxjs/testing';
import { slidingCount, rateLimitPerKey } from './operators.ts';
import { funnel } from './pipeline.ts';
import type { ShopEvent } from './generator.ts';

const newTs = () => new TestScheduler((actual, expected) => deepStrictEqual(actual, expected));

// window = 5 ms. Events at t=0,2,4,8. At t=8 the events at 0 and 2 are older than 5 ms -> count 2.
test('slidingCount(5) counts values of the last 5 ms', () => newTs().run(({ cold, expectObservable }) => {
  const input = cold('a-b-c---d|');
  expectObservable(input.pipe(slidingCount(5))).toBe('a-b-c---d|', { a: 1, b: 2, c: 3, d: 2 });
}));

// quiet period = 5 ms per key. x@0 passes, y@2 passes, x@4 dropped (only 4 ms), x@6 passes, x@10 dropped.
test('rateLimitPerKey(key, 5) lets one value per key every 5 ms', () => newTs().run(({ cold, expectObservable }) => {
  const input = cold('a-b-a-a---a|', { a: 'x', b: 'y' });
  expectObservable(input.pipe(rateLimitPerKey(v => v, 5))).toBe('a-b---a----|', { a: 'x', b: 'y' });
}));

// funnel with abandonMs = 10: session s1 buys, session s2 goes idle and is abandoned 10 ms after its last event.
test('funnel emits purchased and abandoned records', () => newTs().run(({ cold, expectObservable }) => {
  const ev = (type: ShopEvent['type'], sessionId: string, ts: number): ShopEvent =>
    ({ type, userId: 'u', sessionId, ts, payload: {} });
  const input = cold('a-b-c-d---|', {
    a: ev('click', 's1', 0), b: ev('add_to_cart', 's1', 2), c: ev('click', 's2', 4), d: ev('purchase', 's1', 6),
  });
  // s2's last event is at t=4: abandoned at 4 + 10 = 14 -> but source completes at 10, which completes
  // every group first, so s2 is reported as abandoned at t=10.
  expectObservable(funnel(input, 10)).toBe('a---b-c---(d|)', {
    a: { sessionId: 's1', status: 'started' },
    b: { sessionId: 's2', status: 'started' },
    c: { sessionId: 's1', status: 'purchased', clickToCartMs: 2, cartToPurchaseMs: 4 },
    d: { sessionId: 's2', status: 'abandoned', clickToCartMs: null, cartToPurchaseMs: null },
  });
}));

test('funnel: idle session is abandoned after abandonMs', () => newTs().run(({ cold, expectObservable }) => {
  const e: ShopEvent = { type: 'click', userId: 'u', sessionId: 's9', ts: 0, payload: {} };
  const input = cold('a 30ms |', { a: e });
  // event at 0, idle 10 ms -> group closed at 10 -> abandoned record at 10, stream completes at 31
  expectObservable(funnel(input, 10)).toBe('a 9ms b 20ms |', {
    a: { sessionId: 's9', status: 'started' },
    b: { sessionId: 's9', status: 'abandoned', clickToCartMs: null, cartToPurchaseMs: null },
  });
}));
