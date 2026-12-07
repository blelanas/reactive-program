// mock-api.js — flaky third-party API for the verification scenario.
// FAIL_RATE (default 0.3) of requests fail, split evenly between:
//   429 (half of them with "Retry-After: 1"), 503, and a request that never answers.
// GET /__stats returns the arrival time of every request (to check the rate limit).
// Usage: node api-client/mock-api.js     (port 4100, or PORT=...)
import http from 'node:http';

const PORT = Number(process.env.PORT ?? 4100);
const FAIL_RATE = Number(process.env.FAIL_RATE ?? 0.3);

const arrivals = [];
const counts = { ok: 0, 429: 0, 503: 0, hang: 0 };

const server = http.createServer((req, res) => {
  if (req.url === '/__stats') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ arrivals, counts }));
  }
  if (req.url === '/__reset') {
    arrivals.length = 0;
    for (const k in counts) counts[k] = 0;
    return res.end('ok');
  }

  arrivals.push(Date.now());
  const r = Math.random();

  if (r < FAIL_RATE / 3) {                       // 429 Too Many Requests
    counts[429]++;
    const headers = Math.random() < 0.5 ? { 'Retry-After': '1' } : {};
    res.writeHead(429, headers);
    return res.end('slow down');
  }
  if (r < (2 * FAIL_RATE) / 3) {                 // 503 Service Unavailable
    counts[503]++;
    res.writeHead(503);
    return res.end('unavailable');
  }
  if (r < FAIL_RATE) {                           // hang forever
    counts.hang++;
    return;
  }

  counts.ok++;
  setTimeout(() => {                             // 20–80 ms normal latency
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, path: req.url }));
  }, 20 + Math.random() * 60);
});

server.listen(PORT, () => {
  console.log(`mock API on :${PORT} (fail rate ${FAIL_RATE})`);
  process.send?.('ready');
});
