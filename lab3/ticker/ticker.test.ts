// Marble tests for tasks 2 and 3 — same TestScheduler setup and input as the lab template.
// Time is scaled: 1 virtual ms here stands for 1 s in the real pipeline.
import { test } from 'node:test';
import { strictEqual } from 'node:assert';
import { TestScheduler } from 'rxjs/testing';
import { map } from 'rxjs/operators';
import { movingAverage, spikeAlert, Tick } from './operators.ts';

const newTs = () => new TestScheduler((actual, expected) => {
  strictEqual(JSON.stringify(actual), JSON.stringify(expected));
});

// Task 2: window 4, a new window every 2 (sliding). Input shifted by one frame so no value falls exactly
// on a window boundary (at a boundary the order "value vs. window open/close" depends on the scheduler).
//   values 1..5 at t = 1,3,5,7,9, complete at 11
//   [0,4)={1,2} -> 1.5 at 4   [2,6)={2,3} -> 2.5 at 6   [4,8)={3,4} -> 3.5 at 8   [6,10)={4,5} -> 4.5 at 10
//   at completion (t=11) the open window [8,12)={5} -> 5 is flushed ([10,14) is empty and filtered out)
test('task 2 — movingAverage is a sliding window average', () => newTs().run(({ cold, expectObservable }) => {
  const input = cold('-a-b-c-d-e-|', { a: 1, b: 2, c: 3, d: 4, e: 5 })
    .pipe(map((price): Tick => ({ symbol: 'AAPL', price, ts: 0 })));
  const expected = '----x-y-z-u(v|)';
  expectObservable(input.pipe(movingAverage(4, 2))).toBe(expected, { x: 1.5, y: 2.5, z: 3.5, u: 4.5, v: 5 });
}));

// Task 3: lookback 4, threshold 2%.
//   t=4 c=101  vs price at t=0 (100)    -> +1.00%  no alert
//   t=6 d=103  vs price at t=2 (100.5)  -> +2.49%  ALERT
//   t=8 e=103  vs price at t=4 (101)    -> +1.98%  no alert
test('task 3 — spikeAlert compares with the price lookbackMs earlier', () => newTs().run(({ cold, expectObservable }) => {
  const prices = { a: 100, b: 100.5, c: 101, d: 103, e: 103 };
  const tick = (price: number, ts: number): Tick => ({ symbol: 'AAPL', price, ts });
  const input = cold('a-b-c-d-e|', {
    a: tick(prices.a, 0), b: tick(prices.b, 2), c: tick(prices.c, 4), d: tick(prices.d, 6), e: tick(prices.e, 8),
  });
  const expected = '------x--|';                          // alert at t=6, complete at t=9
  expectObservable(input.pipe(spikeAlert(4, 0.02))).toBe(expected, {
    x: { symbol: 'AAPL', price: 103, refPrice: 100.5, refTs: 2, ts: 6, changePct: 2.49 },
  });
}));

// Task 3: an alert is emitted when ENTERING the spike state, not again while it lasts; a drop also alerts.
test('task 3 — one alert per spike, up or down', () => newTs().run(({ cold, expectObservable }) => {
  const tick = (price: number, ts: number): Tick => ({ symbol: 'TSLA', price, ts });
  const input = cold('a-b-c-d|', { a: tick(100, 0), b: tick(103, 2), c: tick(104, 4), d: tick(97, 6) });
  // lookback 2: b vs a +3% ALERT; c vs b +0.97% back to normal; d vs c -6.73% ALERT
  expectObservable(input.pipe(spikeAlert(2, 0.02))).toBe('--x---y|', {
    x: { symbol: 'TSLA', price: 103, refPrice: 100, refTs: 0, ts: 2, changePct: 3 },
    y: { symbol: 'TSLA', price: 97, refPrice: 104, refTs: 4, ts: 6, changePct: -6.73 },
  });
}));
