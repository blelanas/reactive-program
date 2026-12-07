# Lab 2 --- Async/Await & Promise-Based Programming

## Goal

Understand how JavaScript handles asynchronous tasks, then build a small
web crawler.

## 1. Warm-up A --- Node.js execution order

We ran a small program using: - `console.log()` for normal
instructions - `setTimeout()` and `setImmediate()` for scheduled
callbacks - `process.nextTick()` and `Promise.then()` for microtasks

**What we learned:** Normal instructions run first. Then
`process.nextTick()` runs before Promise callbacks. The order between
`setTimeout()` and `setImmediate()` is not guaranteed in this example.

## 2. Warm-up B --- async/await

We ran two async functions. The `await` instruction paused the current
function until the awaited function finished.

**What we learned:** `await` does not stop the whole program. Other
instructions can continue while the async function is waiting.

## 3. Warm-up C --- Python asyncio

We looked at two Python coroutines running with `asyncio.gather()`.

**What we learned:** `asyncio` allows multiple asynchronous tasks to
make progress without waiting for each task to finish one by one.

## 4. Create the mock web server

We created a `crawler` folder and added `mock-server.js` using the code
from the lab.

We started it with:

``` powershell
node mock-server.js
```

The server displayed:

``` text
mock on :4000
```

We opened `http://localhost:4000/0` to check that it worked.

**What we learned:** The mock server creates pages with links and adds a
small random delay to simulate network latency.

## 5. Task 1 --- Sequential crawler

We created `sequential.js`.

The crawler: 1. Starts a timer. 2. Requests pages one by one using
`await`. 3. Reads each page. 4. Handles errors. 5. Displays the total
execution time.

Command:

``` powershell
node sequential.js
```

**Our result:** 200 pages were fetched in **43.553 seconds**.

**What we learned:** With sequential execution, each request waits for
the previous request to finish. This is simple, but slow.

## 6. Task 2 --- Naive parallel crawler

We created `naive-parallel.js`.

The crawler: 1. Creates requests for all 200 pages. 2. Starts the
requests without waiting one by one. 3. Uses `Promise.all()` to wait
until all requests finish. 4. Displays the total execution time.

Command:

``` powershell
node naive-parallel.js
```

**Our result:** 200 pages were fetched in **0.614 seconds**.

**What we learned:** `Promise.all()` allows many requests to run at the
same time. It is much faster here, but launching too many requests can
overload a server or use too many resources.

## 7. Task 3 --- Bounded concurrency crawler

We created `bounded.js` using the worker-pool idea from the lab.

Important elements: - `queue`: pages waiting to be fetched. - `visited`:
pages already discovered, to avoid duplicates. - `active`: number of
requests currently running. - `concurrency`: maximum number of workers
allowed to fetch pages.

We limited the crawl to depth 2 and tested different concurrency values:

``` powershell
node bounded.js 1
node bounded.js 5
node bounded.js 20
node bounded.js 50
```

**Our results:**

    Concurrency   Pages visited   Peak in-flight      Time
  ------------- --------------- ---------------- ---------
              1               7                1   1.546 s
              5               7                4   0.926 s
             20               7                4   0.836 s
             50               7                4   0.865 s

**What we learned:** - Bounded concurrency controls how many requests
run at once. - The crawler visited 7 pages because the maximum depth was
2. - The page structure only provided 4 pages at the last level, so the
peak number of simultaneous requests was 4. - Increasing the limit above
4 did not make the crawl faster.

**Important:** These times are not a direct comparison with the first
two crawlers because those fetched 200 pages, while this crawler fetched
only 7.

## 8. Task 4 --- Visited Set

We used a JavaScript `Set` to remember URLs already discovered.

Before adding a link to the queue, we check whether it is already in
`visited`. If it is new, we add it to the Set and then add it to the
queue.

We also added counters to display: - the number of URLs in `visited`; -
the number of unique fetched URLs.

**What we learned:** The Set prevents the crawler from adding the same
URL more than once. In JavaScript, the check and the insertion happen
together in one synchronous section when there is no `await` between
them.

## 9. Tasks not completed yet

The next task is **error isolation**: - simulate a page that returns
HTTP 500; - simulate a page that never responds; - use
`AbortSignal.timeout(2000)` to stop waiting after 2 seconds; - make sure
the crawler continues after an error.

The optional Python crawler and the bonus exercise have not been covered
in this progress summary.

## Main conclusion

-   Sequential requests are easy but can be slow.
-   `Promise.all()` is fast but can start too many requests.
-   Bounded concurrency gives control over the number of simultaneous
    requests.
-   A `Set` prevents duplicate URLs.
-   Timeouts and error handling help a crawler finish even when some
    pages fail.
