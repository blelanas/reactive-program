# Lab 3 — Reactive Programming Fundamentals

RxJS (TypeScript, run with `tsx`) + Python (asyncio + aiostream) for the bonus.

## Setup

```bash
npm install                                  # rxjs, typescript, tsx, why-is-node-running
pip install aiostream matplotlib             # bonus (Python) + plots
```
Node.js 20+ (tested with Node 22), Python 3.11+ (tested with 3.13).

## Tests

```bash
npm test          # warm-up marbles, ticker tasks 2 & 3, e-commerce custom operators + funnel
```

## Run

| What | Command |
|---|---|
| Warm-up (marble predictions) | `npm test` (file `warmup/warmup.test.ts`) |
| Ticker, tasks 1–4 + 6 (30 s, then `why-is-node-running`) | `npx tsx ticker/ticker.ts` |
| Ticker, long run to see 60 s spike alerts | `RUN_MS=90000 npx tsx ticker/ticker.ts` |
| Ticker, task 5 (hot vs cold, setInterval count) | `npx tsx ticker/hot-cold.ts` |
| E-commerce dashboard + heap check (5 min) | `node --expose-gc --import tsx ecommerce/dashboard.ts` |
| E-commerce, short run | `RUN_SECONDS=30 node --import tsx ecommerce/dashboard.ts` |
| E-commerce heap graph | `cd ecommerce && python3 plot_heap.py` |
| Bonus B — RxJS | `npx tsx bonus/rxjs/sensors.ts` |
| Bonus B — Python | `python3 bonus/python/sensors.py` |

Options: `ABANDON_MS` (funnel idle timeout, default 30 min), `HEAP_FILE` (heap CSV name),
`RATES` and `SECONDS` (bonus rates to test and seconds per rate).

## Layout

```
warmup/      warmup.test.ts                     marble predictions verified with TestScheduler
ticker/      ticker.ts  operators.ts  hot-cold.ts  ticker.test.ts  outputs/
ecommerce/   generator.ts  operators.ts  pipeline.ts  dashboard.ts  operators.test.ts  plot_heap.py  outputs/
bonus/       rxjs/sensors.ts   python/sensors.py   outputs/
REPORT.md
```
