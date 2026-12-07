# crawler.py — Task 6: Python port (asyncio + aiohttp + asyncio.Semaphore)
# Usage: python crawler.py [concurrency=5] [max_depth=2] [seed=http://localhost:4000/0]
import asyncio
import re
import sys
import time
from urllib.parse import urljoin, urlparse

import aiohttp

TIMEOUT_S = 2  # same 2 s per-page timeout as the JS version
LINK_RE = re.compile(r'href="([^"]+)"')


async def crawl(seed: str, max_depth: int, concurrency: int) -> None:
    visited = {seed}          # check + add happen with no await in between -> no duplicates
    results, errors = [], []
    sem = asyncio.Semaphore(concurrency)   # at most N fetches in flight
    in_flight = peak = 0
    origin = urlparse(seed).netloc
    timeout = aiohttp.ClientTimeout(total=TIMEOUT_S)

    async with aiohttp.ClientSession(timeout=timeout) as session:

        async def fetch(url: str, depth: int) -> None:
            nonlocal in_flight, peak
            async with sem:
                in_flight += 1
                peak = max(peak, in_flight)
                try:
                    async with session.get(url) as resp:
                        if resp.status >= 400:
                            raise RuntimeError(f"HTTP {resp.status}")
                        html = await resp.text()
                    results.append(url)
                    print(f"Fetched: {url} (depth {depth})")
                except asyncio.TimeoutError:
                    errors.append((url, f"timeout after {TIMEOUT_S} s"))
                    print(f"Error:   {url} -> timeout")
                    return
                except Exception as e:  # record and continue
                    errors.append((url, str(e)))
                    print(f"Error:   {url} -> {e}")
                    return
                finally:
                    in_flight -= 1

            # Parse links outside the semaphore, then crawl children concurrently.
            if depth < max_depth:
                children = []
                for href in LINK_RE.findall(html):
                    nxt = urljoin(url, href)
                    if urlparse(nxt).netloc == origin and nxt not in visited:
                        visited.add(nxt)
                        children.append(fetch(nxt, depth + 1))
                await asyncio.gather(*children)

        start = time.perf_counter()
        await fetch(seed, 0)
        elapsed = time.perf_counter() - start

    print("\n========== CRAWLER RESULTS (Python) ==========")
    print(f"Concurrency:      {concurrency}")
    print(f"URLs discovered:  {len(visited)}")
    print(f"Pages fetched OK: {len(results)}")
    print(f"Peak in-flight:   {peak}")
    print(f"Errors:           {len(errors)}")
    for url, msg in errors:
        print(f"  - {url}: {msg}")
    print(f"Total time:       {elapsed:.3f} s")


if __name__ == "__main__":
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    depth = int(sys.argv[2]) if len(sys.argv) > 2 else 2
    seed = sys.argv[3] if len(sys.argv) > 3 else "http://localhost:4000/0"
    asyncio.run(crawl(seed, depth, n))
