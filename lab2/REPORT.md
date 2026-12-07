# Lab 2 — Async/Await & Promise-Based Programming — Report

**Course:** RCAP-401 · Chapter 2
**Tools:** Node.js 22, Python 3.13 (asyncio + aiohttp), autocannon 8

> **Where the numbers come from.** The Task 1–3 (depth 2) numbers were measured on our own PC. Everything else (depth-7 runs, Python, API client, bonus) was measured on a 2-vCPU Linux machine. Absolute times depend on the machine. The comparisons between runs are what matter.

---

## 1. Warm-up — predict the output

| Snippet | Our prediction | Actual output | Match? |
|---|---|---|---|
| A (CommonJS) | `A1 A6 A4 A5 A2 A3` | `A1 A6 A4 A5 A2 A3`, sometimes `A1 A6 A4 A5 A3 A2` | Yes. The A2/A3 order changes from run to run. |
| B | `B1 B3 B4 B2` | `B1 B3 B4 B2` | Yes |
| C | `C1 C3 C2 C4` | `C1 C3 C2 C4` | Yes |

**A, explained.**
1. `A1` and `A6` are synchronous, so they print first.
2. When the main script finishes, Node empties the `process.nextTick` queue (`A4`), then the promise microtask queue (`A5`).
3. Then the event loop starts. `setTimeout(0)` really means "at least 1 ms" and belongs to the *timers* phase. `setImmediate` belongs to the *check* phase. If 1 ms has already passed when the loop starts, the timer fires first (`A2 A3`). If not, the loop goes on to the check phase first (`A3 A2`). Out of 6 runs we got `A2 A3` 4 times and `A3 A2` 2 times. Inside an I/O callback, `setImmediate` always runs first.

**Difference we found: ES modules.** Our `package.json` has `"type": "module"`, so a `.js` file runs as an ES module. In that case the output is `A1 A6 A5 A4 …`. An ES module is evaluated inside a promise job, so the microtask queue is already being emptied when the module ends, and `A5` runs before Node gets to the `nextTick` queue. For that reason we kept the lab's snippet as `warmup/warmup-a.cjs`. `warmup/warmup-a.mjs` shows the ESM order.

**B.** The code before the first `await` runs synchronously: `B1`, then `g()` runs and prints `B3`. `await` always yields at least once, even when the value is already resolved, so `f` is suspended and `B4` prints. `B2` runs as a microtask afterwards.

**C.** `gather` schedules `a` and `b` as tasks. Each one prints, then gives control back with `await asyncio.sleep(0)`. The output alternates: `C1 C3 C2 C4`.

```mermaid
sequenceDiagram
    participant S as Main script
    participant NT as nextTick queue
    participant MQ as Promise microtasks
    participant T as Timers phase
    participant C as Check phase
    S->>S: log A1
    S->>T: setTimeout(A2, 0)
    S->>C: setImmediate(A3)
    S->>NT: nextTick(A4)
    S->>MQ: then(A5)
    S->>S: log A6
    Note over S: script ends
    NT->>NT: A4
    MQ->>MQ: A5
    Note over T,C: event loop starts — order depends on whether 1 ms has passed
    T->>T: A2
    C->>C: A3
```

---

## 2. Exercise 1 — Async web crawler

### Tasks 1–2: sequential vs naive parallel (200 pages)

| Crawler | Pages | Total time |
|---|---|---|
| Sequential (`for` + `await`) | 200 | 43.553 s |
| Naive parallel (`Promise.all`) | 200 | 0.614 s |

Sequential takes about 200 × 200 ms (the average latency) ≈ 40 s, because every request waits for the one before it. Naive parallel takes roughly the time of the slowest single request.

**What breaks at 2,000 pages?** We started the server with `PAGES=2000`:

| Run | Result |
|---|---|
| `node naive-parallel.js 2000` (file limit 20,000) | OK, 1.85 s |
| Same, with `ulimit -n 1024` (default on many Linux systems) | **`Crawler failed: fetch failed EMFILE`** after 0.36 s, **0 results** |
| 20,000 pages (file limit 20,000) | OK, 7.7 s, but 20,000 sockets open at once |

Problems we saw:
1. Every request opens a socket at the same moment. The process runs out of file descriptors (`EMFILE`), or the server runs out of connections (`ECONNRESET`).
2. `Promise.all` **fails fast**. One rejected request rejects the whole batch, and the 1,999 successful pages are lost.
3. Memory grows with the number of pages, because every promise and response is held at once.
4. Against a real site, this is a flood of requests that gets you rate-limited or banned.

### Task 3: bounded worker pool

**Depth 2 (as specified), 7 pages, measured on our PC:**

| N | Total time | Peak in-flight | Errors |
|---|---|---|---|
| 1 | 1.546 s | 1 | 0 |
| 5 | 0.926 s | 4 | 0 |
| 20 | 0.836 s | 4 | 0 |
| 50 | 0.865 s | 4 | 0 |

With depth 2 the tree only has 1 + 2 + 4 = 7 pages, and at most 4 are available at the same time. Any N ≥ 4 therefore gives the same result.

**Depth 7 (all 200 pages), to compare with Tasks 1–2:**

| N | Total time | Peak in-flight | Errors |
|---|---|---|---|
| 1 | 39.94 s | 1 | 0 |
| 5 | 8.26 s | 5 | 0 |
| 20 | 2.95 s | 20 | 0 |
| 50 | 2.20 s | 50 | 0 |

N = 1 behaves like the sequential crawler. The time drops roughly as 1/N until the limiting factor becomes the depth of the tree (8 levels × ~0.2 s), not the concurrency. N = 50 reaches 2.2 s with at most 50 sockets open. Naive parallel used 200.

### Task 4: visited set

Before a URL goes into the queue we run `if (!visited.has(url)) { visited.add(url); queue.push(...) }`. Every run prints `Duplicate fetches: 0` (counted with a `Map` of fetches per URL).

**Why this is safe in JS:** the check and the insert are in one synchronous block with no `await` between them. JavaScript runs one piece of code at a time on a single thread and only switches tasks at an `await`, so no other worker can run in the middle.

**Why it is not safe with Java threads:** threads really do run in parallel, and the OS can pause a thread at any point. Two threads can both run `contains(url)` → `false` before either calls `add`, and then both fetch the page (a check-then-act race). `HashSet` is also not thread-safe, so concurrent writes can corrupt it. In Java you need one atomic operation, for example `ConcurrentHashMap.newKeySet().add(url)`, which returns `false` if the URL is already there, or a lock around the check and the insert.

### Task 5: error isolation

The server was started with `FAIL_500=3 HANG=5`. Every fetch uses `AbortSignal.timeout(2000)`:

```text
Error:   http://localhost:4000/3 -> HTTP 500
Error:   http://localhost:4000/5 -> timeout after 2000 ms
========== CRAWLER RESULTS ==========
URLs discovered:   7
Pages fetched OK:  5
Errors:            2
  - http://localhost:4000/3: HTTP 500
  - http://localhost:4000/5: timeout after 2000 ms
Duplicate fetches: 0
Total time:        2.391 s
```

The crawl finishes in about 2.4 s instead of hanging forever. Each failure is caught inside the worker's `try/catch`, recorded, and the worker moves on to the next URL. Without the timeout, the worker that took page 5 would wait forever and `crawl()` would never return.

### Task 6: Python port (`asyncio` + `aiohttp` + `Semaphore`)

| N (depth 7, 200 pages) | Python | JS |
|---|---|---|
| 1 | 41.35 s | 39.94 s |
| 5 | 8.32 s | 8.26 s |
| 20 | 2.81 s | 2.95 s |
| 50 | 1.89 s | 2.20 s |

The error-isolation test gives the same result in Python (5 OK, 2 errors: `HTTP 500`, `timeout after 2 s`). The design is different: instead of N workers pulling from a queue, every page is a coroutine, and `asyncio.Semaphore(N)` limits how many are inside the `fetch` part at once. The times match the JS version because the work is I/O-bound.

### Crawler sequence of events

```mermaid
sequenceDiagram
    participant Q as Queue + visited
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant S as Mock server
    Q->>W1: shift() → /0 (depth 0)
    W2->>W2: queue empty, active=1 → sleep 10 ms
    W1->>S: fetch /0 (timeout 2 s)
    S-->>W1: 200 + links /1 /2
    W1->>Q: not visited → add + push /1, /2
    Q->>W1: shift() → /1
    Q->>W2: shift() → /2
    par in parallel
        W1->>S: fetch /1
        W2->>S: fetch /2
    end
    S-->>W1: 200 + links /3 /4
    S-->>W2: 500
    W2->>W2: catch → record error, continue
    Note over Q,W2: queue empty and active = 0 → all workers return
```

---

## 3. Exercise 2 — Resilient API client + rate limiter

### Design

| File | Role |
|---|---|
| `token-bucket.js` | `acquire(signal)`. Refill is computed from elapsed time (no `setInterval`). Strict FIFO queue of waiters. At most one timer, and only while someone is waiting. |
| `api-client.js` | `get` / `post` / `request`. Rate limit → attempt with a 1 s timeout → retry decision → full-jitter backoff or `Retry-After` → total deadline of 5 s. |
| `errors.js` | Typed errors: `HttpError`, `NetworkError`, `AttemptTimeoutError`, `DeadlineExceededError`, `CancelledError`, `RetriesExhaustedError`. |
| `clock.js` | The clock (`now`, `setTimeout`, `clearTimeout`) is injected, plus an abortable `sleep` that always clears its timer. |
| `test/` | `node:test` with a `FakeClock` and a scripted fake `fetch`. **23 tests, about 0.3 s, deterministic.** |

Requirements → implementation:
1. **Token bucket.** `tokens = min(burst, tokens + elapsed × rate)`. If anyone is already waiting, newcomers join the end of the queue, which keeps the order fair.
2. **Timeouts.** One `AbortController` per attempt (1 s) plus one for the deadline (5 s). They are combined with `AbortSignal.any([caller, deadline, attempt])`.
3. **Retries.** Only on 429, 503, network errors and timeouts. `Retry-After` (seconds or an HTTP date) replaces the backoff. Backoff = `random(0, min(cap, base·2^attempt))`. If the wait would go past the deadline, the client fails immediately.
4. **Cancellation.** The caller's signal is part of every wait: the limiter queue, the in-flight `fetch`, and the backoff sleep. Each of them removes its timer when aborted.
5. **Idempotency guard.** `POST` is retried only if `idempotencyKey` is given. The key is sent as the `Idempotency-Key` header.
6. **Tests.** Fake time. For example, "the 11th call waits exactly 100 ms", "Retry-After: 2 → next attempt at 2000 ms", "cancel → `clock.pending === 0`".

### Retry flow

```mermaid
flowchart TD
    A["client.get(url, {signal})"] --> B["limiter.acquire(signal)<br/>FIFO token bucket"]
    B -->|aborted| X1["throw CancelledError /<br/>DeadlineExceededError"]
    B --> C["fetch with attempt timeout 1 s<br/>AbortSignal.any(caller, deadline, attempt)"]
    C -->|2xx| OK["return Response"]
    C -->|404, 400…| E1["throw HttpError"]
    C -->|429 / 503 / network / timeout| D{"retryable method?<br/>GET, or POST + idempotency key"}
    D -->|no| E2["throw the error"]
    D -->|yes| F{"retries left?"}
    F -->|no| E3["throw RetriesExhaustedError"]
    F -->|yes| G["delay = Retry-After<br/>or random(0, min(cap, base·2^n))"]
    G --> H{"now + delay < deadline?"}
    H -->|no| E4["throw DeadlineExceededError"]
    H -->|yes| I["sleep(delay, signal)"]
    I -->|aborted| X1
    I --> B
```

### Verification scenario (`npm run verify`)

The mock API fails 30% of the time: 429 (half of them with `Retry-After: 1`), 503, or no answer at all. We fired 100 concurrent `get()` calls at 10 rps, burst 10, 3 retries.

| Metric | Run 1 (deadline 30 s) | Run 2 (cancelled after 2 s) |
|---|---|---|
| Total elapsed | **14.23 s** (≥ 10 s ✓) | 2.00 s |
| HTTP attempts sent | 147 | 29 |
| Max requests in any 1 s window | **20** (≤ 10 + burst 10 ✓) | 20 |
| Retries | 47 | 10 |
| Succeeded | 98 | 19 |
| Final failures | 2 (`RetriesExhaustedError`) | 81 (`CancelledError`) |
| Timers alive after cancel | — | **0** ✓ (`process.getActiveResourcesInfo()` = `["PipeWrap","ProcessWrap"]`, which is only the child process running the mock API) |

**Note on the 5 s default deadline:** at 10 requests per second, the 100th call has to wait about 10 s for a token, which is longer than a 5 s deadline. With `node api-client/verify.js 5000`, 41 calls succeeded and 59 failed with `DeadlineExceededError` after 5.0 s. This is the intended behaviour: the client gives up on time instead of queueing forever (load shedding). The verification therefore uses a 30 s deadline, so that it measures the rate and the retries.

---

## 4. Bonus — 10,000 concurrent requests & loop lag

`node bonus/bench.js 10000 20 200` (2-vCPU machine). `/` awaits 50 ms of simulated I/O. `/cpu` = `fib(35)` (about 100–130 ms of CPU) and is called once per second in B1 and B2.

| Scenario | connections | req/s | p50 (ms) | p99 (ms) | max (ms) | errors | RSS (MB) | OS threads | max loop lag (ms) | /cpu avg (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| A: throughput, no /cpu | 10000 | 27225 | 251 | 1951 | 12026 | 3609 (timeouts) | 293 | 11 | 513 | — |
| B0: baseline, no /cpu | 200 | 3887 | 50 | 63 | 130 | 0 | 87.6 | 11 | 10 | — |
| **B1: /cpu inline (before)** | 200 | 3422 | 51 | **182** | 214 | 0 | 88.5 | 11 | **135** | 127 |
| **B2: /cpu in worker pool (after)** | 200 | 3878 | 50 | **61** | 148 | 0 | 111.4 | 13 | **8** | 130 |

**Deliverable — `/` p99 while `/cpu` is being called:** **182 ms before → 61 ms after** the worker fix (baseline without /cpu: 63 ms).

**Loop-lag log excerpt** (`bonus/results/loop-lag-inline.log`, B1, one line per `/cpu` call):

```text
2026-12-07T19:46:30.113Z event-loop lag 135 ms
2026-12-07T19:46:31.107Z event-loop lag 90 ms
2026-12-07T19:46:32.101Z event-loop lag 94 ms
2026-12-07T19:46:33.112Z event-loop lag 109 ms
2026-12-07T19:46:34.086Z event-loop lag 73 ms
```

`loop-lag-worker.log` (B2) is **empty**: the loop never lagged more than 20 ms.

**Analysis**
- **Strength (Part A):** one thread with 11 OS threads in total (the main thread, libuv's pool of 4, V8 helpers) handled 10,000 open connections and about 27k req/s, using 293 MB. Thread-per-request would need 10,000 threads. Each request is cheap because it only waits on a timer.
- **Why Part A has errors and 513 ms of lag:** on 2 vCPUs, autocannon and the server compete for the same 2 cores, so the CPU is saturated before `/cpu` is even called (autocannon's 10 s timeouts). For this reason we measured Part B at 200 connections, where the machine is not saturated and the effect of `/cpu` can be seen. On a machine with more cores, Part B can be run at 10,000 connections: `node bonus/bench.js 10000 20 10000`.
- **Weakness (Part B1):** `fib(35)` runs on the event loop, so for about 130 ms **no other request can run**. All 200 clients stall, p99 triples, and the loop-lag monitor reports 73–135 ms.
- **Fix (B2):** `/cpu` runs in a `worker_threads` pool (2 workers = `os.availableParallelism()`, +2 OS threads, +23 MB). The main loop only sends a message and waits for the reply, so p99 returns to the baseline. `/cpu` itself still takes about 130 ms. Per the lab hint, if more `/cpu` calls arrived than there are workers, they would wait in the pool's queue.

**OS thread count on Windows:** `(Get-Process -Id <pid>).Threads.Count`. `/__stats` returns `null` there.

---

## 5. Reflection questions

**1. Why can `await` inside a `for` loop make code 100× slower, and when is it actually required?**
Each `await` waits for one operation to finish before the next one starts, so the total time is the **sum** of the latencies instead of the **max**. For 200 pages of about 200 ms each: 43.6 s sequential vs 0.6 s parallel, about 70×. With more items or higher latency the gap grows to 100× or more. Sequential `await` is required when:
- each step needs the previous result (pagination with a cursor, a chain of dependent calls);
- order matters (writing to a file, applying migrations, replaying events);
- you must not run in parallel (a strict rate limit, or a shared non-thread-safe resource such as one DB transaction).

**2. Single-threaded JS has no data races, yet you can still get logic races. Example with two `await`s.**

```js
async function withdraw(amount) {
  const balance = await db.getBalance();      // await #1: both calls read 100
  if (balance >= amount) {
    await db.setBalance(balance - amount);    // await #2: both write 100 - 80 = 20
  }
}
withdraw(80); withdraw(80);                   // 160 withdrawn, balance shows 20
```

No two lines ever run at the same time, but the calls **interleave at the `await` points**: both read the balance before either writes it. The check from before the `await` is out of date afterwards. Fixes: do the check and the update in one atomic step (`UPDATE … WHERE balance >= 80`), use a lock or mutex per account, or re-check after each `await`. Our crawler avoids this by doing check + insert on `visited` with no `await` in between.

**3. What happens to a pending request when the caller cancels? Whose job is it to free the socket?**
Cancelling (`controller.abort()`) does not "kill a promise". It is a signal. `fetch` listens to it: it rejects the promise with an `AbortError`, and undici **destroys the socket** (or, if the response body was not read, the body has to be cancelled before the connection can be reused). If the request had already reached the server, the server may still finish the work, so the operation may or may not have taken effect. That is why we only retry POST with an idempotency key. Freeing resources is the job of **whoever created them**: the HTTP library closes its socket, and our client clears its own timers and listeners. Our `sleep` and token bucket clear their timers on abort, and the client calls `res.body.cancel()` on failed responses. The verification confirmed **0 timers alive after cancel**. A server should also watch `req.on('close')` / `AbortSignal` and stop working for a client that has left.

**4. Compare Node's event loop to Java 21 virtual threads. When would you pick each?**

| | Node event loop | Java 21 virtual threads |
|---|---|---|
| Model | 1 JS thread; async through callbacks/promises; you write `await` | Millions of cheap threads scheduled onto a few OS threads; ordinary blocking code |
| Code style | Async "colours" every function (`async` spreads upward) | Plain sequential code; blocking I/O parks the virtual thread |
| CPU-bound work | Blocks everything (as in our bonus); needs worker threads | Runs on several cores automatically |
| Shared state | No data races (only logic races) | Real parallelism → needs locks or concurrent collections |
| Pitfalls | Blocking the loop | Pinning (`synchronized` + blocking), ThreadLocal overuse |

Pick **Node** for I/O-heavy services, gateways, real-time apps, or teams that share JS/TS between front and back end. Pick **virtual threads** when there is mixed I/O and CPU work, an existing Java/JDBC codebase, or a need for simple blocking-style code with true multi-core parallelism.

**5. How would you design backpressure if the crawler discovers URLs faster than it can fetch them?**
The queue is unbounded today. Each page adds 2 links, so the frontier grows exponentially and uses ever more memory. Options:
- **Bounded queue.** When it is full, `enqueue` waits until a worker frees a slot, so producers slow down to the consumers' speed. Or the crawler drops or spills the extra URLs to disk or a DB.
- **Pull instead of push.** Parse a page's links only when a worker is ready for more work (async iterators / streams with `highWaterMark`).
- **Limits.** Maximum depth, maximum pages, a per-domain rate limit (our token bucket), and a priority queue (shallow pages first).
- **Measure.** Watch queue length and loop lag, and lower concurrency when they rise.
Chapter 4 formalizes this with streams that slow the producer down when the consumer lags (`highWaterMark`, `pause()`/`resume()`).

**6. A promise represents one future value. What would you need to model "a price update every 100 ms forever"?**
A **stream of values over time**: an `AsyncIterable` (`for await (const price of prices)`), a Node `Readable`/EventEmitter, or an **Observable** (RxJS) with `subscribe`, `map`/`filter`/`throttle` operators, and `unsubscribe` for cancellation. Unlike a promise, it can emit many values, it can end or fail, and the consumer needs a way to stop it and to handle backpressure when it cannot keep up (buffer, drop, or sample the latest). This is the subject of Chapter 3.
