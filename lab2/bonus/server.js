// server.js — bonus exercise server.
//   GET /        awaits a simulated 50 ms I/O call (non-blocking)
//   GET /cpu     computes fib(35)
//                  MODE=inline  -> on the event loop (BLOCKS every other request)
//                  MODE=worker  -> in a worker_threads pool (loop stays free)
//   GET /__stats memory + OS thread count of this process
// A loop-lag monitor logs to the console and to bonus/results/loop-lag-<MODE>.log
//
// Usage: MODE=inline node bonus/server.js      (PowerShell: $env:MODE="inline"; node bonus/server.js)
//        MODE=worker POOL_SIZE=4 node bonus/server.js
import http from 'node:http';
import os from 'node:os';
import fs from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { fib } from './fib.js';
import { WorkerPool } from './worker-pool.js';

const PORT = Number(process.env.PORT ?? 3000);
const MODE = process.env.MODE ?? 'inline';
const POOL_SIZE = Number(process.env.POOL_SIZE ?? os.availableParallelism());
const FIB_N = Number(process.env.FIB_N ?? 35);

const pool = MODE === 'worker'
  ? new WorkerPool(fileURLToPath(new URL('./cpu-worker.js', import.meta.url)), POOL_SIZE)
  : null;

// ---- loop-lag monitor (code from the lab) -------------------------------------------------
fs.mkdirSync(new URL('./results/', import.meta.url), { recursive: true });
const lagLog = fs.createWriteStream(new URL(`./results/loop-lag-${MODE}.log`, import.meta.url));
let last = process.hrtime.bigint();
let maxLag = 0;
setInterval(() => {
  const now = process.hrtime.bigint();
  const lagMs = Number(now - last) / 1e6 - 100;   // expected interval 100 ms
  if (lagMs > 20) {
    const line = `${new Date().toISOString()} event-loop lag ${lagMs.toFixed(0)} ms`;
    console.warn(line);
    lagLog.write(line + '\n');
  }
  maxLag = Math.max(maxLag, lagMs);
  last = now;
}, 100);

// ---- OS thread count (Linux: /proc; other OS: see REPORT.md) ------------------------------
function threadCount() {
  try {
    return Number(/Threads:\s+(\d+)/.exec(fs.readFileSync('/proc/self/status', 'utf8'))[1]);
  } catch {
    return null; // Windows: (Get-Process -Id <pid>).Threads.Count
  }
}

// ---- HTTP server ---------------------------------------------------------------------------
const server = http.createServer(async (req, res) => {
  if (req.url === '/cpu') {
    const result = pool ? await pool.run({ n: FIB_N }) : fib(FIB_N);
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ fib: result, mode: MODE }));
  }
  if (req.url === '/__stats') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({
      pid: process.pid, mode: MODE,
      rssMB: +(process.memoryUsage().rss / 1048576).toFixed(1),
      threads: threadCount(),
      maxLagMs: Math.round(maxLag),
    }));
  }
  await sleep(50);                                  // simulated 50 ms I/O call
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('ok');
});

server.maxConnections = 20_000;
server.listen(PORT, () => {
  console.log(`bonus server on :${PORT} mode=${MODE}${pool ? ` pool=${POOL_SIZE}` : ''} pid=${process.pid}`);
  process.send?.('ready');
});
