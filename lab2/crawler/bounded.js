// bounded.js — Tasks 3, 4 and 5
// Usage: node bounded.js [concurrency=5] [maxDepth=2] [seed=http://localhost:4000/0]
const visited = new Set();      // Task 4: URLs already discovered (never enqueued twice)
const fetchCount = new Map();   // Task 4: proof that each URL is fetched exactly once
const queue = [];
let active = 0;
let peakInFlight = 0;

const errors = [];
const results = [];

const TIMEOUT_MS = 2000;        // Task 5: give up on a page after 2 s

async function crawl(seed, maxDepth, concurrency) {
  queue.push({ url: seed, depth: 0 });
  visited.add(seed);

  const startTime = Date.now();
  const seedOrigin = new URL(seed).origin;

  async function worker() {
    while (true) {
      const item = queue.shift();

      if (!item) {
        if (active === 0) return;                 // nothing queued, nobody working
        await new Promise(r => setTimeout(r, 10));
        continue;
      }

      active++;
      peakInFlight = Math.max(peakInFlight, active);
      fetchCount.set(item.url, (fetchCount.get(item.url) ?? 0) + 1);

      try {
        // Task 5: the timeout signal aborts both the request and the body read.
        const response = await fetch(item.url, { signal: AbortSignal.timeout(TIMEOUT_MS) });

        if (!response.ok) {
          throw new Error(`HTTP ${response.status}`);
        }

        const html = await response.text();
        results.push(item.url);
        console.log(`Fetched: ${item.url} (depth ${item.depth})`);

        if (item.depth < maxDepth) {
          for (const match of html.matchAll(/href="([^"]+)"/g)) {
            const nextURL = new URL(match[1], item.url).href;

            // Task 4: check + insert in one synchronous block (no await between them),
            // so no other worker can run in the middle → no duplicates.
            if (new URL(nextURL).origin === seedOrigin && !visited.has(nextURL)) {
              visited.add(nextURL);
              queue.push({ url: nextURL, depth: item.depth + 1 });
            }
          }
        }
      } catch (error) {
        // Task 5: record the failure and keep going — one bad page never stops the crawl.
        const message = error.name === 'TimeoutError' ? `timeout after ${TIMEOUT_MS} ms` : error.message;
        errors.push({ url: item.url, message });
        console.log(`Error:   ${item.url} -> ${message}`);
      } finally {
        active--;
      }
    }
  }

  await Promise.all(Array.from({ length: concurrency }, () => worker()));

  const duplicates = [...fetchCount.values()].filter(c => c > 1).length;
  const endTime = Date.now();

  console.log('\n========== CRAWLER RESULTS ==========');
  console.log(`Concurrency:       ${concurrency}`);
  console.log(`URLs discovered:   ${visited.size}`);
  console.log(`Pages fetched OK:  ${results.length}`);
  console.log(`Peak in-flight:    ${peakInFlight}`);
  console.log(`Errors:            ${errors.length}`);
  for (const e of errors) console.log(`  - ${e.url}: ${e.message}`);
  console.log(`Duplicate fetches: ${duplicates}`);
  console.log(`Total time:        ${(endTime - startTime) / 1000} s`);
}

const concurrency = Number(process.argv[2] || 5);
const maxDepth = Number(process.argv[3] ?? 2);
const seed = process.argv[4] || 'http://localhost:4000/0';

crawl(seed, maxDepth, concurrency);
