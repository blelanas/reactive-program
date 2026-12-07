# Lab 2 — Every Step Explained Simply

This guide explains what each file does and how to run it. The full answers and tables are in `REPORT.md`.

## 0. Setup

```powershell
npm install          # installs autocannon (for the bonus)
pip install aiohttp  # for the Python crawler
```

`package.json` now has `"type": "module"`, so Node accepts `import` in `.js` files (needed by `mock-server.js`).

---

## 1. Warm-ups (`warmup/`)

| File | Run | Output | Why |
|---|---|---|---|
| `warmup-a.cjs` | `node warmup/warmup-a.cjs` | `A1 A6 A4 A5 A2 A3` (A2/A3 can swap) | Normal code first → `nextTick` → Promise → timers/immediate |
| `warmup-b.cjs` | `node warmup/warmup-b.cjs` | `B1 B3 B4 B2` | Code before `await` runs right away; `await` always pauses at least once |
| `warmup-c.py` | `python warmup/warmup-c.py` | `C1 C3 C2 C4` | `sleep(0)` gives control to the other coroutine |

**New thing we found:** as an ES module (`warmup-a.mjs`), the order becomes `A5` **before** `A4`. That's why the lab file is kept as `.cjs`.

---

## 2. Crawler (`crawler/`)

Always start the server first in a **separate terminal**: `cd crawler; node mock-server.js`

### Task 1 — Sequential (already done)
`node sequential.js`: one page at a time. **43.5 s** for 200 pages.

### Task 2 — Naive parallel (already done, small change)
`node naive-parallel.js`: all pages at once with `Promise.all`. **0.6 s**.

**New:** it now takes a page count, so you can test 2,000 pages:
```powershell
$env:PAGES=2000; node mock-server.js     # terminal 1
node naive-parallel.js 2000              # terminal 2
```
**What breaks:** 2,000 sockets open at the same time. With a normal limit of 1,024 open files, we got `EMFILE`, and since `Promise.all` stops at the first error, **every** result was lost.

### Task 3 — Bounded crawler (updated)
`node bounded.js 5` → at most 5 requests at a time.
- Depth 2 = only 7 pages, so N > 4 changes nothing.
- **New:** `node bounded.js 5 7` crawls all 200 pages. N=1 → 40 s, N=5 → 8 s, N=20 → 3 s, N=50 → 2.2 s.

### Task 4 — Visited set (updated)
The check `!visited.has(url)` and `visited.add(url)` happen together with **no `await` between them**, so another worker can't run in the middle.
**New:** every run prints `Duplicate fetches: 0` as proof.
**Java threads:** two threads can both run `has()` → false before either calls `add()` → the same page gets fetched twice. That's why Java needs a lock or `ConcurrentHashMap`.

### Task 5 — Error isolation (NEW)
1. `mock-server.js` got two switches: `FAIL_500` (that page returns an error) and `HANG` (that page never answers).
2. `bounded.js` now uses `fetch(url, { signal: AbortSignal.timeout(2000) })`, which gives up after 2 s.
3. Errors are caught, saved and printed, and the worker moves on.

```powershell
$env:FAIL_500=3; $env:HANG=5; node mock-server.js   # terminal 1
node bounded.js 5                                   # terminal 2
```
Result: 5 pages OK, 2 errors (`HTTP 500`, `timeout after 2000 ms`), and the crawl **still finishes** (2.4 s).

### Task 6 — Python port (NEW): `crawler.py`
Same crawler in Python:
- `aiohttp` makes the requests,
- `asyncio.Semaphore(N)` limits them to N at a time,
- `ClientTimeout(total=2)` is the 2 s timeout.

Run: `python crawler.py 5` (or `python crawler.py 5 7` for 200 pages). Same speed as JS.

`crawler/README.md` explains how to run everything (required by the submission).

---

## 3. API client + rate limiter (`api-client/`) — NEW, 35% of the grade

**The problem:** the API allows 10 requests/second and sometimes answers 429, 503, or nothing at all. The client must hide all of that from the caller.

| File | What it does (simple) |
|---|---|
| `token-bucket.js` | A bucket of 10 tokens that refills at 10 per second. Each request takes 1 token. No token → wait in line (first come, first served). |
| `api-client.js` | `client.get(url)`: takes a token → tries the request (max 1 s) → if it fails with 429/503/timeout, waits and retries → gives up after 3 retries or after 5 s in total. |
| `errors.js` | Clear error types: `HttpError`, `AttemptTimeoutError`, `DeadlineExceededError`, `CancelledError`, `RetriesExhaustedError`… |
| `clock.js` | Time is passed in as a parameter, so tests can use a **fake clock**. |
| `mock-api.js` | Fake API that fails 30% of the time. |
| `verify.js` | The lab's verification: 100 calls at the same time. |
| `test/` | 23 automatic tests. |

**Key rules implemented:**
- **Wait before retrying** = `random(0, min(2000, 100 × 2^attempt))` ms ("full jitter"). The randomness stops all clients from retrying at the same moment.
- **`Retry-After` header** → wait exactly the time the server asks for.
- **Cancel** → `AbortController`: stops the waiting, the retries and the request itself, and leaves no timers running.
- **POST** is only retried if an `idempotencyKey` is given, so a payment doesn't get charged twice.

**Run:**
```powershell
npm test          # 23 tests pass in ~0.3 s (fake clock = no real waiting)
npm run verify    # real test with the fake API
```
**Verification results:** 14.2 s for 100 calls (≥ 10 s ✓), max 20 requests in any 1 second (≤ 10 + 10 ✓), 47 retries, 2 final failures, **0 timers left after cancel** ✓.

---

## 4. Bonus (`bonus/`) — NEW, 15%

| File | Role |
|---|---|
| `server.js` | `/` waits 50 ms (fake I/O). `/cpu` computes `fib(35)` (heavy CPU). Logs loop lag. |
| `fib.js` | The slow Fibonacci function. |
| `worker-pool.js` + `cpu-worker.js` | Runs `fib` in background threads (`worker_threads`). |
| `bench.js` | Runs the whole experiment with autocannon and writes `bonus/results/`. |

**Run everything:** `node bonus/bench.js 10000 20 200`
**Or by hand:** `$env:MODE="inline"; node bonus/server.js`, then `npx autocannon -c 10000 -d 20 http://localhost:3000`

**What we saw:**
- **Part A:** 10,000 connections → about 27,000 req/s with only 11 threads. This is the event loop's strength.
- **Part B (before):** `/cpu` blocks the single thread, so **all** requests wait. p99 goes 63 → **182 ms**, and the loop lags up to 135 ms.
- **Part B (after, worker pool):** p99 is back to **61 ms** and there is no lag. This is the fix.

---

## 5. REPORT.md (required)

It has:
- all timing tables,
- **3 Mermaid diagrams** (the lab asks for at least 2): warm-up order, crawler sequence, API retry flow,
- the answers to the 6 reflection questions.

---

## 6. Before you submit

1. Rerun the commands on your own PC and replace the numbers in `REPORT.md` if you want them to match your machine.
2. Delete `node_modules/`.
3. ZIP the `lab2/` folder.
