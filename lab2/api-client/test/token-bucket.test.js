import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TokenBucket } from '../token-bucket.js';
import { FakeClock } from './helpers.js';

test('burst: the first 10 acquires resolve immediately, the 11th waits 100 ms', async () => {
  const clock = new FakeClock();
  const bucket = new TokenBucket({ ratePerSecond: 10, burst: 10, clock });
  const times = [];
  for (let i = 0; i < 11; i++) bucket.acquire().then(() => times.push(clock.now()));

  await clock.advance(0);
  assert.equal(times.length, 10);
  assert.ok(times.every(t => t === 0));

  await clock.advance(99);
  assert.equal(times.length, 10, 'not yet');
  await clock.advance(1);
  assert.deepEqual(times.slice(10), [100]);
});

test('FIFO: 50 concurrent callers are served in arrival order', async () => {
  const clock = new FakeClock();
  const bucket = new TokenBucket({ ratePerSecond: 10, burst: 10, clock });
  const order = [];
  for (let i = 0; i < 50; i++) bucket.acquire().then(() => order.push(i));

  await clock.advance(5000);
  assert.deepEqual(order, [...Array(50).keys()]);
});

test('rate: never more than rate + burst grants in any 1 s window', async () => {
  const clock = new FakeClock();
  const bucket = new TokenBucket({ ratePerSecond: 10, burst: 10, clock });
  const grants = [];
  for (let i = 0; i < 200; i++) bucket.acquire().then(() => grants.push(clock.now()));

  await clock.advance(20_000);
  assert.equal(grants.length, 200);
  let maxInWindow = 0;
  for (const start of grants) {
    maxInWindow = Math.max(maxInWindow, grants.filter(t => t >= start && t < start + 1000).length);
  }
  assert.ok(maxInWindow <= 20, `max ${maxInWindow} in 1 s`);
  // steady state: 190 tokens after the burst at 10/s -> ~19 s
  assert.ok(grants.at(-1) >= 18_900 && grants.at(-1) <= 19_100, `last grant at ${grants.at(-1)}`);
});

test('newcomers cannot jump the queue even if a token appears', async () => {
  const clock = new FakeClock();
  const bucket = new TokenBucket({ ratePerSecond: 10, burst: 1, clock });
  const order = [];
  await bucket.acquire();                       // empties the bucket
  bucket.acquire().then(() => order.push('first'));
  await clock.advance(100);                     // token refilled -> 'first' gets it
  bucket.acquire().then(() => order.push('second'));
  bucket.acquire().then(() => order.push('third'));
  await clock.advance(300);
  assert.deepEqual(order, ['first', 'second', 'third']);
});

test('abort while waiting: rejects, leaves the queue, and clears the timer', async () => {
  const clock = new FakeClock();
  const bucket = new TokenBucket({ ratePerSecond: 10, burst: 1, clock });
  await bucket.acquire();
  const ctl = new AbortController();
  const p = bucket.acquire(ctl.signal);
  assert.equal(clock.pending, 1);

  ctl.abort(new Error('stop'));
  await assert.rejects(p, /stop/);
  assert.equal(bucket.pending, 0);
  assert.equal(clock.pending, 0, 'no dangling timer');
});
