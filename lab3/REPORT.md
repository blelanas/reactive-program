# Lab 3 — Reactive Programming Fundamentals — Report

**Course:** RCAP-401 · **Languages:** RxJS / TypeScript (main) + Python asyncio/aiostream (bonus B)
**Machine used for all outputs below:** 2 CPU cores, Node.js 22, RxJS 7.8, Python 3.13.
Raw outputs are in each `outputs/` folder; run instructions are in `README.md`. `npm test` → **13 tests, 13 pass**.

---

## Warm-up — Read the marbles

The expected marble of each item was written first (comments in `warmup/warmup.test.ts`), then checked with `TestScheduler` (run mode, 1 character = 1 ms). **All 6 predictions were correct.**

| # | Input | Operator | Predicted output |
|---|---|---|---|
| 1 | `--1--2--3--\|` | `map(x => x * 2)` | `--2--4--6--\|` |
| 2 | `--1--2--3--4--\|` | `filter(even)`, `scan(sum)` | `-----2-----6--\|` |
| 3 | a: `--a-----b-----\|`  b: `-----x-----y--\|` | `combineLatest` | `-----1--2--3--\|` → `[a,x] [b,x] [b,y]` |
| 3 | same | `zip` | `-----1-----2--\|` → `[a,x] [b,y]` |
| 4 | `--a--b--c--\|`, inner `timer(0,10).take(2)` | `mergeMap` | a0@2 b0@5 c0@8 a1@12 b1@15 c1@18 \| |
| 4 | same | `concatMap` | a0@2 (a1 b0)@12 (b1 c0)@22 c1@32 \| |
| 4 | same | `switchMap` | a0@2 b0@5 c0@8 c1@18 \| (a1, b1 cancelled) |

- **combineLatest vs zip:** combineLatest emits once both sources have a value, then on *every* change, re-using the latest value of the other source. zip waits for *pairs* (1st with 1st, 2nd with 2nd).
- **mergeMap / concatMap / switchMap:** mergeMap runs all inner streams at once, so results interleave. concatMap waits for each inner stream to finish (serialised, ends at 32 instead of 18). switchMap cancels the previous inner stream when a new value arrives, so only `c` finishes.

---

## Exercise 1 — Operators & the stock ticker

Files: `ticker/ticker.ts` (tasks 1–4, 6), `ticker/operators.ts` (tasks 2–3), `ticker/hot-cold.ts` (task 5), `ticker/ticker.test.ts` (marble tests). The starter code (`priceFeed`, `merge(...).pipe(share())`) is used unchanged.

### Task 1 — Per-symbol streams
`feed$.pipe(groupBy(t => t.symbol), mergeMap(group$ => ...))`. Each symbol gets its own `ticks$ = group$.pipe(distinctUntilChanged(price), share())`, and the three branches below are merged.

### Task 2 — Moving average (5 s sliding, every 1 s)
`bufferTime(5000, 1000)` opens a new 5 s buffer every second (overlapping buffers = sliding window), then we average. Output (`outputs/run-30s.txt`):
```
t=5.3s   TSLA price=256.49 avg5s=254.59 | AAPL price=187.03 avg5s=188.28 | MSFT price=423.57 avg5s=425.08
t=10.3s  TSLA price=250.46 avg5s=252.7  | AAPL price=189.16 avg5s=186.85 | MSFT price=424.46 avg5s=425.86
```

### Task 3 — Spike alert (> 2 % vs the price 60 s earlier)
**Design chosen: `scan` with a small, time-pruned buffer of ticks.** On each tick the oldest ticks are removed while the second-oldest is already ≥ 60 s old. The oldest remaining tick is then exactly *the price in force 60 s ago*.

Why not the other designs:
- `pairwise` compares only with the *previous* tick (≈ 100 ms ago), not 60 s ago.
- `windowTime(60 s)` gives fixed windows, so the reference would not be "60 s before *now*".
- `scan` gives an exact lookback, bounded memory (≈ 8 ticks/s × 60 s ≈ 500 ticks per symbol) and O(1) work per tick.

The alert fires when a symbol **enters** the spike state, not on every tick while it stays in it. Otherwise one move would print dozens of identical alerts.

A 30 s run cannot have a 60 s reference, so alerts were checked with a 90 s run (`outputs/run-90s.txt`):
```
t=60.2s  ALERT TSLA +3.52% in 60 s (251.07 -> 259.9)
t=60.3s  ALERT MSFT -9.28% in 60 s (421.45 -> 382.35)
t=61.6s  ALERT AAPL -2.18% in 60 s (192.06 -> 187.88)
```
The first alert came at t = 60.2 s, as expected (no reference price before that).

### Marble tests (tasks 2 and 3)
`ticker/ticker.test.ts` uses the lab's `TestScheduler` setup and `a-b-c-d-e|` input (1 virtual ms stands for 1 s):
- **Task 2:** `movingAverage(4, 2)` on 1..5 → `----x-y-z-u(v|)` = 1.5, 2.5, 3.5, 4.5, 5. The input is shifted by one frame: a value landing exactly on a window boundary goes into the old or new window depending on scheduling order.
- **Task 3:** `spikeAlert(4, 2%)` on 100, 100.5, 101, 103, 103 → one alert at t = 6 (+2.49 % vs t = 2). Another test checks *one* alert per spike, and that a drop also alerts.

### Task 4 — UI throttling: `sampleTime(250)`
Measured: **119 renders per symbol in 30 s = 3.97/s** (≤ 4/s).
**Why `sampleTime` rather than `throttleTime`:** a price display must show the *latest* price. `sampleTime(250)` emits the most recent value at each 250 ms tick. `throttleTime(250)` emits the *first* value and ignores the rest of the 250 ms, so the screen can show a price that is already up to 250 ms stale while newer prices were dropped. (`sampleTime` also emits nothing when no new tick arrived, which is fine for a display.)

### Task 5 — Hot vs cold (`outputs/hot-cold.txt`)
Every `setInterval` call was counted, with 3 subscribers:

| | setIntervals created | cleared after unsubscribe | first AAPL price seen by sub1 / sub2 / sub3 |
|---|---|---|---|
| **without** `share()` | **9** (3 feeds × 3 subscribers) | 9 | 189.56 / 190.08 / 189.34 (all different) |
| **with** `share()` | **3** | 3 | 189.81 / 189.81 / 189.81 (same) |

Without `share()` the observable is **cold**: each subscriber runs the producer function again, which creates 3 new timers and its own random price walk, so subscribers see *different* prices. With `share()` it is **hot**: one producer is multicast to all subscribers.

### Task 6 — Unsubscribe after 30 s
`takeUntil(timer(30000))` is the last operator of the pipeline. Output:
```
Completed after 30.0 s. Renders per symbol: TSLA=119 (3.97/s), AAPL=119 (3.97/s), MSFT=119 (3.97/s)
why-is-node-running report:
There are 1 handle(s) keeping the process running.
# TickObject
process exited by itself (exit code 0) at t=30.0s
```
`takeUntil` unsubscribes from `feed$`. `share()` then unsubscribes from the 3 `priceFeed`s, and each teardown calls `clearInterval`. **No timer remains.** The only handle reported is a `TickObject`: the pending `process.nextTick` of the console write, which ends immediately. The proof is that the **process exits by itself at 30.0 s with code 0**. A leaked `setInterval` would keep Node running forever.

### Task 7 — Final pipeline

```mermaid
flowchart TD
    A["priceFeed AAPL / MSFT / TSLA<br/>random walk, setInterval 50-200 ms"] --> B["merge"]
    B --> C["share() — one producer, hot"]
    C --> D["groupBy(symbol)"]
    D --> E["per symbol: distinctUntilChanged(price) + share()"]
    E --> F["bufferTime(5000, 1000)<br/>filter non-empty, average"]
    E --> G["scan: ticks of the last 60 s<br/>change vs price 60 s ago"]
    E --> H["sampleTime(250)"]
    G --> I{"abs change > 2%<br/>and not already spiking?"}
    I -- yes --> J["Alert stream"]
    F --> K["mergeMap: merge the 3 branches"]
    J --> K
    H --> K
    K --> L["takeUntil(timer(30000))"]
    L --> M["Console dashboard"]
```

---

## Exercise 2 — Real-time e-commerce analytics

Files: `ecommerce/generator.ts`, `pipeline.ts`, `operators.ts`, `dashboard.ts`, `operators.test.ts`.

**Generator:** ~500 events/s from 300 users with **80 % click, 12 % search, 6 % add_to_cart, 2 % purchase**. Search terms follow a Zipf-like popularity. A purchase is only produced for a session that has a cart, and starts a new session. A session can also be abandoned at random (0.2 % per event). One extra user `u-bot` sends 15 clicks/s (75 per 5 s).

### Pipeline

```mermaid
flowchart TD
    G["generator ~500 events/s"] --> S["events$ = share()"]
    S --> K1["windowTime(1000) → count<br/>events per second"]
    S --> K2["purchases + 1 s tick → scan queue<br/>evict > 5 min → revenue (sliding)"]
    S --> K3["Map sessionId → last event<br/>evict > 30 s → active sessions"]
    S --> T["searches + 5 s tick → scan queue + counts<br/>evict > 1 min → top 10"]
    KS["simulated keystrokes"] --> SA["debounceTime(300) → distinctUntilChanged<br/>→ switchMap(api + catchError)"]
    S --> F["groupBy(sessionId, duration = idle 30 min OR purchase)"]
    F --> F2["per session: takeWhile(not purchase, inclusive)<br/>→ reduce click / cart / purchase times + catchError"]
    F2 --> F3["purchased record or abandoned record"]
    S --> B["groupBy(userId, duration = idle 5 s)"]
    B --> B2["slidingCount(5000) → filter > 50"]
    B2 --> B3["rateLimitPerKey(userId, 60 000)"]
    K1 --> D["combineLatest → console dashboard<br/>(takeUntil on every subscription)"]
    K2 --> D
    K3 --> D
    T --> D
    F3 --> D
    SA --> D
    B3 --> D
```

### Requirements → implementation

| # | Requirement | Implementation |
|---|---|---|
| 1 | events/s | `windowTime(1000)` + `count()` (tumbling 1 s) |
| 1 | revenue, last 5 min (sliding) | `scan` over purchases + a 1 s tick. Queue of `{amount, t}`, entries older than 5 min are evicted and subtracted |
| 1 | active sessions (event in last 30 s) | `scan` with `Map<sessionId, lastTime>`. Each event deletes and re-inserts its key, so the Map stays ordered by time and expired sessions are evicted from the front |
| 2 | top-10 terms, last minute, every 5 s | `scan` with a queue of `{term, t}` + `Map<term, count>`. When a search leaves the 1 min window its count is decremented, and a term at 0 is **deleted** |
| — | search-as-you-type | `debounceTime(300)` → `distinctUntilChanged()` → `switchMap(api)` with `catchError` **inside** the switchMap |
| 3 | funnel | `groupBy(sessionId, { duration })`. The group is **released** on purchase *or* after 30 min idle (`debounceTime`). Inside: `takeWhile(..., true)` + `reduce` → `purchased` record with click→cart and cart→purchase times, or `abandoned` record. `catchError` inside `mergeMap` |
| 4 | bot detector | `groupBy(userId)` (released after 5 s idle) → `slidingCount(5000)` → `> 50` → `rateLimitPerKey(userId, 60 s)` |
| 5 | custom operators | `slidingCount(windowMs)` and `rateLimitPerKey(keyFn, ms)` in `operators.ts` |

### Dashboard output (5-minute run, `outputs/dashboard-5min.txt`)
```
=== t=295s ===
events/s=504  revenue(5 min)=240617.68  active sessions(30 s)=561
top10 (1 min): shoes:907 jacket:335 phone:223 watch:142 bag:142 laptop:139 headphones:117 hat:110 jeans:103 tv:102
funnel: started=2864 purchased=2306 abandoned=0 conversion=80.5% avg click→cart=7.5s avg cart→purchase=24.4s
search-as-you-type: "sh" -> [shoes, shirt, shorts]
```
Bot alerts: `u-bot` flagged at **t = 4, 64, 124, 184, 244 s**, exactly **once per minute** although it is above 50 events / 5 s the whole time (51 at the first alert, then 74).
(The conversion rate is high because the generator ends a session at each purchase. It shows the funnel works; it is not a realistic shop figure.)

### Marble tests for the custom operators (`ecommerce/operators.test.ts`)
- `slidingCount(5)`: events at t = 0, 2, 4, 8 → counts `1, 2, 3, 2` (at t = 8 the events at 0 and 2 have left the window).
- `rateLimitPerKey(v => v, 5)`: `x@0 y@2 x@4 x@6 x@10` → `x@0 y@2 x@6` (x@4 is 4 ms after x@0, too early; x@10 is 4 ms after x@6, too early).
- Funnel: a purchase record (click→cart 2 ms, cart→purchase 4 ms) and an abandoned record after the idle timeout.

### Memory check (heapUsed every 10 s, 5 minutes)

![heap](ecommerce/outputs/heap.png)

| Run | heapUsed after GC at 10 s → 150 s → 290 s | after unsubscribe (300 s) |
|---|---|---|
| abandon timeout 30 min (the real setting) | 16.1 → 19.3 → 20.1 MB | 9.3 MB |
| abandon timeout 60 s | 16.4 → 18.5 → 19.0 MB (almost flat from ~150 s) | 10.3 MB |

The raw `heapUsed` saw-tooths between 17 and 34 MB because of normal garbage collection. The **after-GC** value (what is really retained) is the one to watch. With the real 30 min timeout it still rises slowly (about +0.4 MB/min in the second half). The reason: sessions that never buy keep their `groupBy` group until they have been idle for 30 min, and no session reached that during a 5-minute run (`abandoned=0`). With a 60 s timeout the same code becomes **almost flat** once the windows are full (`abandoned=243`). So the growth is the funnel waiting for its timeout, bounded by "sessions abandoned in 30 min", not a leak.

**How unbounded growth was avoided (paragraph):** Every piece of per-event or per-key state is evicted by time. The revenue queue keeps 5 minutes of purchases. The top-10 queue keeps 1 minute of searches, and terms whose count drops to 0 are deleted from the Map. The active-sessions Map is ordered by last activity, so idle sessions are removed from the front. Both custom operators prune their queue/Map on every value. Every `groupBy` has a **duration selector**, so session groups are released on purchase or after 30 min idle, and user groups after 5 s idle. `distinct()` and a never-pruned `Map` in `scan` are not used. Finally, every subscription ends with `takeUntil(stop$)` (the `interval` ticks would otherwise keep running), and when everything is unsubscribed the heap falls back to about 9–10 MB.

---

## Exercise 3 (bonus) — Option B: Sensor aggregation, RxJS vs Python

1,000 sensors at 10 Hz = **10,000 events/s**. For each sensor: 10 s **tumbling** window min / max / avg, and an alert when avg > the sensor's configured threshold (50–59). About 12–15 % of the sensors alert in every window, e.g. `sensor 3: min=50.1 max=59.8 avg=54.7 > 53`.

- **RxJS** (`bonus/rxjs/sensors.ts`): `windowTime(10000)` → `mergeMap(w => w.pipe(reduce(...)))` into typed arrays per sensor → alert check.
- **Python** (`bonus/python/sensors.py`): async generator → `aiostream` `stream.iterate` → custom `@pipable_operator tumbling_stats` → `pipe.map(alerts)`.

The producer emits every event that is due at the target rate. **Lag** = time between when an event was due and when it was processed. Each rate ran for 11 s (`bonus/outputs/`).

| Target events/s | RxJS achieved | RxJS CPU | RxJS max lag | Python achieved | Python CPU | Python max lag |
|---|---|---|---|---|---|---|
| **10,000** (the spec) | 9,989 | 2 % | 17 ms | 9,990 | 2 % | 24 ms |
| 100,000 | 99,921 | 3 % | 13 ms | 99,896 | 11 % | 15 ms |
| 400,000 | 399,724 | 9 % | 16 ms | 399,276 | 37 % | 61 ms |
| 800,000 | 799,571 | 15 % | 13 ms | 797,746 | 72 % | 92 ms |
| 1,200,000 | — | — | — | **1,034,496** | 92 % | **1,624 ms** |
| 1,600,000 | 1,599,417 | 25 % | 18 ms | 1,060,248 | 94 % | 4,162 ms |
| 3,200,000 | 3,198,046 | 56 % | 35 ms | 1,200,619 | 98 % | 11,314 ms |
| 6,400,000 | **5,765,124** | 94 % | **1,320 ms** | — | — | — |

| | RxJS | Python |
|---|---|---|
| Lines of code (no comments/blank) | 73 | 63 |
| Sustained max (≈ 1 core) | ~5.8 M events/s | ~1.1 M events/s |
| CPU per event (from 800 k row) | ≈ 0.19 µs | ≈ 0.9 µs |

**Comparison:** Both handle the required 10,000 events/s with about 2 % of a core. RxJS needs about 5× less CPU per event (V8 JIT, a synchronous `next()` chain). Python pays for an `async` generator step per event through aiostream. Python was slightly shorter (63 vs 73 lines), but aiostream has no `windowTime`, so the time window had to be written by hand. RxJS gets it from one operator. Both are single-threaded, so the limit is one core (CPU ≈ 95–100 % when they fall behind).

**Twist — when does it fall behind?** **Python falls behind between 0.8 and 1.2 M events/s, RxJS between 3.2 and 6.4 M events/s.** What we observe:
- the achieved rate stops following the target and plateaus (~1.06 M/s Python, ~5.8 M/s RxJS)
- the **lag grows without limit** (Python: 1.6 s → 4.2 s → 11.3 s)
- CPU sits at ~95–100 % of one core.

Two more effects show up. In RxJS, `windowTime`'s timer fires late when the event loop is busy, so a "10 s" window stretched to about 12 s of data (69 M events instead of 58 M). In Python, events are put in a window by *processing* time, so late events land in the wrong window. And because the producer runs on the same thread, it is slowed down **by accident**. With a real external producer (network, Kafka) the backlog would pile up in memory until the process crashed. This is why Chapter 4's backpressure is needed: the system must explicitly choose to buffer, drop/sample, or slow the producer.

---

## Reflection questions

**1. Why are observables called lazy, and how does that influence where you place `share()`?**
An observable is only a recipe: nothing runs until someone subscribes, and *each* subscription runs the producer again (task 5: 3 subscribers = 9 timers). So `share()` must go right after the expensive or side-effecting part (the feed, an HTTP call) and before the point where the stream branches. Placed too late, every branch still creates its own producer. Placed too early, branches that need their own state (e.g. per-subscriber timing) would share it by mistake.

**2. When would you intentionally choose `mergeMap` over `switchMap` for a search box? For an order-submit button?**
Search box: normally `switchMap`, because only the latest query matters. `mergeMap` would make sense if *every* request must complete, e.g. to log or cache results for every prefix typed, or to prefetch suggestions. Order button: **never `switchMap`**, because cancelling a submitted order is dangerous (the server may have charged already). Use `exhaustMap` (ignore clicks while an order is in flight) or `concatMap` (process in order). `mergeMap` only if several independent orders are really allowed at the same time.

**3. How does `combineLatest` differ in memory and semantics from `zip` when one source is much faster?**
`combineLatest` keeps only the **latest** value of each source (constant memory) and emits on every change, so the fast source drives the output and repeats the slow source's last value. `zip` pairs values by index, so it must **buffer** every unmatched value of the fast source until the slow one catches up. Memory grows without limit and the pairs become older and older.

**4. Compare hot and cold in terms of "who owns the producer". How does that change error handling?**
Cold: the **subscriber** owns the producer, because each subscription creates its own (its own timer, its own request). An error only kills that subscriber's producer, and `retry` simply re-subscribes and creates a fresh one. Hot: the producer is **shared** and lives outside any single subscriber (a Subject, a WebSocket, `share()`). An error terminates the stream for *all* subscribers at once. Retrying may restart it for everyone, or may not restart it at all if the producer itself is gone, and late subscribers miss events. Errors must be handled where the producer lives, or `catchError` must be placed per branch.

**5. What bad things can happen when a Subject is exposed publicly?**
Any code can call `next()` (fake or out-of-order data), `error()` or `complete()`, which **terminates the stream for every subscriber, permanently**. Nobody knows who pushes what, so the data flow can't be reasoned about or tested. Consumers may also call `next()` re-entrantly from inside a subscriber, causing ordering bugs and infinite loops. Expose `subject.asObservable()` and keep `next()` private (the `BehaviorSubject` for "do not disturb" in option A would be private to the hub).

**6. In the sensor option your pipeline fell behind at some rate. What should the system do: buffer, drop, slow the producer? What are the trade-offs?**
- **Buffer:** absorbs short bursts with no data loss, but latency grows and memory is unbounded if the overload lasts (our lag went to 11 s). Only with a bounded buffer.
- **Drop / sample / aggregate earlier:** keeps latency and memory bounded but loses data. Fine for sensor readings, where an average of 10 s barely changes with sampling. Not fine for payments.
- **Slow the producer (backpressure):** no loss and bounded memory, but only possible if the producer *can* slow down (a pull-based source, TCP, Kafka consumer); physical sensors can't. In practice, combine them: a bounded buffer, then drop or sample when full, plus scale out (partition sensors across cores or machines).

**7. How does reactive programming relate to the actor model's message-passing?**
Both are **asynchronous, message-driven** and avoid shared mutable state: an observable pushes events to subscribers, and an actor receives messages in its mailbox and processes them one at a time. A `scan` with its accumulator is like an actor's private state. The differences: Rx describes a **dataflow pipeline** with operators composing streams, mostly in one process, while actors are **addressable entities** that send messages to whomever they choose. Actors have mailboxes (natural buffering and backpressure points), supervision for failures, and location transparency (they can run on other machines, see Chapter 5). Reactive streams can be built on actors (Akka Streams), and actors can expose their output as streams.
