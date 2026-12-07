# crawler/ — how to run

Requirements: Node.js 20+ (fetch and `AbortSignal.timeout` are built in). For the Python version: Python 3.11+ and `pip install aiohttp`.

Run every command from the `crawler/` folder.

## 1. Start the mock server (terminal 1)

```powershell
node mock-server.js                          # 200 pages, normal
```

Optional settings:

| Variable | Effect | Example (PowerShell) |
|---|---|---|
| `PAGES` | number of pages | `$env:PAGES=2000; node mock-server.js` |
| `FAIL_500` | this page answers HTTP 500 | `$env:FAIL_500=3` |
| `HANG` | this page never answers | `$env:HANG=5` |

In bash, write `FAIL_500=3 HANG=5 node mock-server.js` instead. In PowerShell, remove a variable with `Remove-Item Env:HANG`.

## 2. Run a crawler (terminal 2)

| Task | Command |
|---|---|
| 1. Sequential (200 pages) | `node sequential.js` |
| 2. Naive parallel (200 pages) | `node naive-parallel.js` |
| 2. Naive parallel (2,000 pages; start the server with `PAGES=2000`) | `node naive-parallel.js 2000` |
| 3. Bounded, N = 1/5/20/50, depth 2 | `node bounded.js 5` |
| 3. Bounded, depth 7 (all 200 pages) | `node bounded.js 5 7` |
| 4. Visited set | every `bounded.js` run prints `Duplicate fetches: 0` |
| 5. Error isolation (server started with `FAIL_500=3`, `HANG=5`) | `node bounded.js 5` |
| 6. Python port | `python crawler.py 5` or `python crawler.py 5 7` |

`bounded.js` arguments: `[concurrency=5] [maxDepth=2] [seed=http://localhost:4000/0]`.
`crawler.py` takes the same arguments.
