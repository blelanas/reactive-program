// bench.js — runs the whole bonus experiment and writes bonus/results/*.json + summary.md
//   Part A : MODE=inline, load only "/"                       (throughput baseline)
//   Part B1: MODE=inline, load "/" + hit /cpu while it runs     (loop blocked)
//   Part B2: MODE=worker, load "/" + hit /cpu while it runs     (fix)
// Usage: node bonus/bench.js [connectionsPartA=10000] [durationSec=20] [connectionsPartB=same as A]
//   Part B can use fewer connections: if the machine is already CPU-saturated by the
//   load test itself, the effect of /cpu is hidden in the noise (see REPORT.md).
// Tip (Linux/macOS): raise the file limit first:  ulimit -n 65535
import { fork, spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import fs from 'node:fs';

const CONN_A = Number(process.argv[2] ?? 10_000);
const DURATION = Number(process.argv[3] ?? 20);
const CONN_B = Number(process.argv[4] ?? CONN_A);
const CPU_EVERY_MS = Number(process.env.CPU_EVERY_MS ?? 1000);   // one /cpu call per second
const URL_BASE = 'http://localhost:3000';
const here = (p) => fileURLToPath(new URL(p, import.meta.url));
const autocannonBin = createRequire(import.meta.url).resolve('autocannon/autocannon.js');
fs.mkdirSync(here('./results/'), { recursive: true });

function startServer(mode) {
  const child = fork(here('./server.js'), { env: { ...process.env, MODE: mode }, stdio: 'pipe' });
  child.stderr.on('data', d => process.stderr.write(`[${mode}] ${d}`));
  return new Promise(r => child.once('message', () => r(child)));
}

function runAutocannon(connections) {
  return new Promise((resolve, reject) => {
    const p = spawn(process.execPath,
      [autocannonBin, '-c', String(connections), '-d', String(DURATION), '--json', `${URL_BASE}/`],
      { stdio: ['ignore', 'pipe', 'ignore'] });
    let out = '';
    p.stdout.on('data', d => (out += d));
    p.on('close', () => { try { resolve(JSON.parse(out)); } catch (e) { reject(e); } });
  });
}

async function scenario(name, mode, hitCpu, connections) {
  console.log(`\n--- ${name} (c=${connections}, mode=${mode}, /cpu ${hitCpu ? `every ${CPU_EVERY_MS} ms` : 'off'}) ---`);
  const server = await startServer(mode);
  let maxRss = 0, maxThreads = 0;
  const sampler = setInterval(async () => {
    try {
      const s = await (await fetch(`${URL_BASE}/__stats`)).json();
      maxRss = Math.max(maxRss, s.rssMB);
      maxThreads = Math.max(maxThreads, s.threads ?? 0);
    } catch { /* server busy */ }
  }, 1000);

  const cpuLatencies = [];
  let cpuTimer = null;
  if (hitCpu) {
    cpuTimer = setInterval(async () => {
      const t = performance.now();
      try { await fetch(`${URL_BASE}/cpu`); cpuLatencies.push(performance.now() - t); } catch {}
    }, CPU_EVERY_MS);
  }

  const r = await runAutocannon(connections);
  clearInterval(sampler);
  clearInterval(cpuTimer);
  const final = await (await fetch(`${URL_BASE}/__stats`)).json();
  server.kill();
  await new Promise(res => server.once('exit', res));

  const row = {
    name, mode, connections, durationSec: DURATION,
    reqPerSec: Math.round(r.requests.average),
    p50ms: r.latency.p50, p99ms: r.latency.p99, maxMs: r.latency.max,
    errors: r.errors, timeouts: r.timeouts, non2xx: r.non2xx,
    rssMB: Math.max(maxRss, final.rssMB), threads: Math.max(maxThreads, final.threads ?? 0) || 'n/a',
    maxLoopLagMs: final.maxLagMs,
    cpuCalls: cpuLatencies.length,
    cpuAvgMs: cpuLatencies.length ? Math.round(cpuLatencies.reduce((a, b) => a + b) / cpuLatencies.length) : null,
  };
  console.log(row);
  fs.writeFileSync(here(`./results/${name.split(':')[0]}-${mode}${hitCpu ? '-cpu' : ''}-c${connections}.json`), JSON.stringify({ row, autocannon: r }, null, 2));
  return row;
}

const rows = [
  await scenario('A: throughput (no /cpu)', 'inline', false, CONN_A),
  await scenario('B0: baseline (no /cpu)', 'inline', false, CONN_B),
  await scenario('B1: /cpu inline (blocking)', 'inline', true, CONN_B),
  await scenario('B2: /cpu in worker pool', 'worker', true, CONN_B),
];

const table = [
  '| Scenario | connections | req/s | p50 (ms) | p99 (ms) | max (ms) | errors | RSS (MB) | threads | max loop lag (ms) | /cpu avg (ms) |',
  '|---|---|---|---|---|---|---|---|---|---|---|',
  ...rows.map(r => `| ${r.name} | ${r.connections} | ${r.reqPerSec} | ${r.p50ms} | ${r.p99ms} | ${r.maxMs} | ${r.errors} | ${r.rssMB} | ${r.threads} | ${r.maxLoopLagMs} | ${r.cpuAvgMs ?? '-'} |`),
].join('\n');
fs.writeFileSync(here('./results/summary.md'),
  `# Bonus results\n\nautocannon -c <connections> -d ${DURATION} ${URL_BASE}/ ; /cpu hit every ${CPU_EVERY_MS} ms in B1/B2\n\n${table}\n`);
console.log('\n' + table);
