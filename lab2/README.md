# Lab 2 — Async/Await & Promise-Based Programming (RCAP-401)

```
lab2/
├── REPORT.md          timings, Mermaid diagrams, reflection answers
├── package.json       "type": "module", scripts, autocannon
├── warmup/            warm-ups A, B, C
├── crawler/           Exercise 1 (JS + Python), with its own README
├── api-client/        Exercise 2: client, token bucket, tests, verification
└── bonus/             Exercise 3: server, worker pool, benchmark, results/
```

## Setup

```powershell
npm install                      # installs autocannon (bonus only)
pip install aiohttp              # Python crawler only
```

## Commands

| What | Command |
|---|---|
| Warm-ups | `node warmup/warmup-a.cjs` · `node warmup/warmup-b.cjs` · `python warmup/warmup-c.py` |
| Crawler | see `crawler/README.md` |
| API client tests (fake clock, about 0.3 s) | `npm test` |
| API client verification (100 calls, 30% failures) | `npm run verify` (or `node api-client/verify.js 5000` for a 5 s deadline) |
| Bonus server by hand | `$env:MODE="inline"; node bonus/server.js` or `$env:MODE="worker"; node bonus/server.js` |
| Bonus load test by hand | `npx autocannon -c 10000 -d 20 http://localhost:3000` |
| Whole bonus experiment | `node bonus/bench.js 10000 20 200` → writes `bonus/results/` |
