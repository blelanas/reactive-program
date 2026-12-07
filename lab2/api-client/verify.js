// verify.js — the lab's verification scenario.
// Fires 100 concurrent get() calls at a mock API that fails 30% of the time and reports:
//   total time, max requests in any 1 s window, retries, final failures,
//   and whether cancelling mid-run leaves dangling timers.
// Usage: node api-client/verify.js [totalDeadlineMs=30000]
import { fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { ApiClient } from './api-client.js';

const BASE = 'http://localhost:4100';
const N = 100;
const deadline = Number(process.argv[2] ?? 30_000);

// Run the mock API in a separate process so its own timers don't pollute our timer check.
const api = fork(fileURLToPath(new URL('./mock-api.js', import.meta.url)), { stdio: 'inherit' });
await new Promise(r => api.once('message', r));

function maxPerWindow(times, windowMs = 1000) {
  times.sort((a, b) => a - b);
  let max = 0;
  for (let i = 0, j = 0; i < times.length; i++) {
    while (times[i] - times[j] >= windowMs) j++;
    max = Math.max(max, i - j + 1);
  }
  return max;
}

async function run(label, { cancelAfterMs = null } = {}) {
  await fetch(`${BASE}/__reset`);
  const client = new ApiClient({
    ratePerSecond: 10, burst: 10, attemptTimeoutMs: 1000, totalDeadlineMs: deadline, maxRetries: 3,
  });
  const ctl = new AbortController();
  const cancelTimer = cancelAfterMs && setTimeout(() => ctl.abort(), cancelAfterMs);

  const t0 = performance.now();
  const outcomes = await Promise.allSettled(
    Array.from({ length: N }, (_, i) => client.get(`${BASE}/item/${i}`, { signal: ctl.signal })
      .then(res => res.text())));
  const elapsed = (performance.now() - t0) / 1000;
  clearTimeout(cancelTimer);

  const { arrivals, counts } = await (await fetch(`${BASE}/__stats`)).json();
  const failures = {};
  for (const o of outcomes) {
    if (o.status === 'rejected') failures[o.reason.name] = (failures[o.reason.name] ?? 0) + 1;
  }

  console.log(`\n===== ${label} =====`);
  console.log(`Calls:                   ${N}`);
  console.log(`Total elapsed:           ${elapsed.toFixed(2)} s`);
  console.log(`HTTP attempts sent:      ${arrivals.length}  (server saw ok=${counts.ok}, 429=${counts[429]}, 503=${counts[503]}, hang=${counts.hang})`);
  console.log(`Max requests in any 1 s: ${maxPerWindow(arrivals)}  (limit: 10 + burst 10 = 20)`);
  console.log(`Retries:                 ${client.stats.retries}`);
  console.log(`Succeeded:               ${client.stats.succeeded}`);
  console.log(`Final failures:          ${client.stats.failed} ${JSON.stringify(failures)}`);
  return client;
}

await run(`Run 1 — 100 concurrent calls, 30% failures, deadline ${deadline} ms`);
await run('Run 2 — same, but cancelled after 2 s', { cancelAfterMs: 2000 });

// Dangling-timer check: give the event loop one turn, then list what is still alive.
await new Promise(r => setImmediate(r));
const timers = process.getActiveResourcesInfo().filter(r => r === 'Timeout');
console.log(`\nActive timers after cancel: ${timers.length}  ` +
  `(process.getActiveResourcesInfo() = ${JSON.stringify(process.getActiveResourcesInfo())})`);
console.log(timers.length === 0 ? 'OK: no dangling timers' : 'WARNING: dangling timers found');

api.kill();
