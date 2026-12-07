import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ApiClient, parseRetryAfter } from '../api-client.js';
import {
  HttpError, AttemptTimeoutError, DeadlineExceededError, CancelledError, RetriesExhaustedError,
  NetworkError,
} from '../errors.js';
import { FakeClock, scriptedFetch } from './helpers.js';

function setup(steps, opts = {}) {
  const clock = new FakeClock();
  const fetch = scriptedFetch(clock, steps);
  const client = new ApiClient({ clock, fetch, random: () => 0.5, ...opts });
  return { clock, fetch, client };
}

/** Start a call and keep its outcome so we can advance fake time first. */
function track(promise) {
  const box = { done: false };
  box.promise = promise.then(
    v => { box.done = true; box.value = v; },
    e => { box.done = true; box.error = e; });
  return box;
}

test('success on first try', async () => {
  const { client, clock } = setup([200]);
  const call = track(client.get('http://api/x'));
  await clock.advance(0);
  assert.equal(call.value.status, 200);
  assert.equal(client.stats.retries, 0);
  assert.equal(clock.pending, 0, 'no timers left');
});

test('retries 503 and 429, then succeeds (full-jitter delays 50, 100 ms with random=0.5)', async () => {
  const { client, clock, fetch } = setup([503, 429, 200]);
  const call = track(client.get('http://api/x'));
  await clock.advance(1000);
  assert.equal(call.value.status, 200);
  assert.deepEqual(fetch.calls.map(c => c.at), [0, 50, 150]); // 0.5*100, then 0.5*200
  assert.equal(client.stats.retries, 2);
});

test('backoff = random(0, min(cap, base * 2^attempt))', () => {
  const client = new ApiClient({ random: () => 1, baseDelayMs: 100, maxDelayMs: 1000 });
  assert.deepEqual([0, 1, 2, 3, 4, 5].map(a => client.backoffMs(a)), [100, 200, 400, 800, 1000, 1000]);
});

test('honours Retry-After (seconds)', async () => {
  const { client, clock, fetch } = setup([{ status: 429, headers: { 'Retry-After': '2' } }, 200]);
  const call = track(client.get('http://api/x'));
  await clock.advance(1999);
  assert.equal(fetch.calls.length, 1, 'still waiting for Retry-After');
  await clock.advance(1);
  assert.equal(fetch.calls.length, 2);
  assert.equal(call.value.status, 200);
});

test('parseRetryAfter handles seconds and HTTP dates', () => {
  assert.equal(parseRetryAfter('3'), 3000);
  const now = Date.parse('2026-12-07T10:00:00Z');
  assert.equal(parseRetryAfter('Mon, 07 Dec 2026 10:00:05 GMT', now), 5000);
  assert.equal(parseRetryAfter(null), null);
});

test('does not retry non-retryable status (404)', async () => {
  const { client, clock, fetch } = setup([404]);
  const call = track(client.get('http://api/x'));
  await clock.advance(1000);
  assert.ok(call.error instanceof HttpError);
  assert.equal(call.error.status, 404);
  assert.equal(fetch.calls.length, 1);
});

test('network errors are retried', async () => {
  const { client, clock, fetch } = setup(['network', 200]);
  const call = track(client.get('http://api/x'));
  await clock.advance(1000);
  assert.equal(call.value.status, 200);
  assert.equal(fetch.calls.length, 2);
});

test('per-attempt timeout (1 s): a hanging request is aborted and retried', async () => {
  const { client, clock, fetch } = setup(['hang', 200]);
  const call = track(client.get('http://api/x'));
  await clock.advance(999);
  assert.equal(call.done, false);
  await clock.advance(1);                 // attempt timeout fires
  assert.equal(fetch.aborted, 1, 'in-flight request was aborted');
  await clock.advance(100);
  assert.equal(call.value.status, 200);
  assert.equal(fetch.calls[1].at, 1050);  // 1000 timeout + 50 backoff
});

test('retries exhausted -> RetriesExhaustedError with the last cause', async () => {
  const { client, clock, fetch } = setup([503], { maxRetries: 2 });
  const call = track(client.get('http://api/x'));
  await clock.advance(5000);
  assert.ok(call.error instanceof RetriesExhaustedError);
  assert.equal(call.error.attempts, 3);
  assert.equal(call.error.lastError.status, 503);
  assert.equal(fetch.calls.length, 3);
  assert.equal(clock.pending, 0);
});

test('total deadline across attempts (5 s) -> DeadlineExceededError', async () => {
  const { client, clock } = setup(['hang'], { maxRetries: 100 });
  const call = track(client.get('http://api/x'));
  await clock.advance(4999);
  assert.equal(call.done, false);
  await clock.advance(1);
  assert.ok(call.error instanceof DeadlineExceededError, String(call.error));
  assert.equal(clock.pending, 0, 'no timers left');
});

test('a Retry-After longer than the remaining deadline fails fast', async () => {
  const { client, clock, fetch } = setup([{ status: 503, headers: { 'Retry-After': '10' } }, 200]);
  const call = track(client.get('http://api/x'));
  await clock.advance(0);
  assert.ok(call.error instanceof DeadlineExceededError);
  assert.equal(fetch.calls.length, 1);
});

test('cancel during an in-flight request aborts it, no timers left', async () => {
  const { client, clock, fetch } = setup(['hang']);
  const ctl = new AbortController();
  const call = track(client.get('http://api/x', { signal: ctl.signal }));
  await clock.advance(300);
  ctl.abort();
  await clock.advance(0);
  assert.ok(call.error instanceof CancelledError);
  assert.equal(fetch.aborted, 1);
  assert.equal(clock.pending, 0);
});

test('cancel during backoff stops retrying', async () => {
  const { client, clock, fetch } = setup([503, 200], { random: () => 1 });
  const ctl = new AbortController();
  const call = track(client.get('http://api/x', { signal: ctl.signal }));
  await clock.advance(50);                // inside the 100 ms backoff
  ctl.abort();
  await clock.advance(1000);
  assert.ok(call.error instanceof CancelledError);
  assert.equal(fetch.calls.length, 1, 'no retry after cancel');
  assert.equal(clock.pending, 0);
});

test('cancel while waiting for a rate-limit token', async () => {
  const { client, clock, fetch } = setup([200], { burst: 1, ratePerSecond: 1 });
  await track(client.get('http://api/a')).promise;   // uses the only token
  const ctl = new AbortController();
  const call = track(client.get('http://api/b', { signal: ctl.signal }));
  await clock.advance(100);
  ctl.abort();
  await clock.advance(0);
  assert.ok(call.error instanceof CancelledError);
  assert.equal(fetch.calls.length, 1);
  assert.equal(clock.pending, 0);
});

test('POST without idempotency key is NOT retried', async () => {
  const { client, clock, fetch } = setup([503, 200]);
  const call = track(client.post('http://api/x', '{}'));
  await clock.advance(1000);
  assert.ok(call.error instanceof HttpError);
  assert.equal(fetch.calls.length, 1);
});

test('POST with idempotency key IS retried and sends the header', async () => {
  const { client, clock, fetch } = setup([503, 200]);
  const call = track(client.post('http://api/x', '{}', { idempotencyKey: 'order-42' }));
  await clock.advance(1000);
  assert.equal(call.value.status, 200);
  assert.equal(fetch.calls.length, 2);
  assert.equal(fetch.calls[1].init.headers.get('Idempotency-Key'), 'order-42');
});

test('rate limit applies across concurrent callers (25 calls, 10 rps, burst 10)', async () => {
  const { client, clock, fetch } = setup([200]);
  const calls = Array.from({ length: 25 }, (_, i) => track(client.get(`http://api/${i}`)));
  await clock.advance(3000);
  assert.ok(calls.every(c => c.value?.status === 200));
  const starts = fetch.calls.map(c => c.at);
  assert.equal(starts.filter(t => t === 0).length, 10);  // burst
  assert.equal(starts.at(-1), 1500);                     // 15 more at 100 ms each
});

test('typed errors are distinguishable', () => {
  assert.ok(new AttemptTimeoutError(1).retryable);
  assert.ok(new NetworkError('x').retryable);
  assert.ok(new HttpError(503).retryable);
  assert.ok(!new HttpError(400).retryable);
});
