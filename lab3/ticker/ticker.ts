// Guided exercise — stock ticker (tasks 1, 2, 3, 4, 6). Run: npx tsx ticker/ticker.ts
// RUN_MS changes the run length (task 6 says 30 s; use RUN_MS=90000 to see 60-second spike alerts).
import whyIsNodeRunning from 'why-is-node-running';   // must be the first import
import { Observable, merge, timer } from 'rxjs';
import { map, share, groupBy, mergeMap, distinctUntilChanged, sampleTime, takeUntil } from 'rxjs/operators';
import { Tick, movingAverage, spikeAlert } from './operators.ts';

const RUN_MS = Number(process.env.RUN_MS ?? 30_000);

// ---------------- starter code ----------------
function priceFeed(symbol: string, start: number): Observable<Tick> {
  return new Observable<Tick>(sub => {
    let price = start;
    const id = setInterval(() => {
      price = +(price * (1 + (Math.random() - 0.5) * 0.01)).toFixed(2);
      sub.next({ symbol, price, ts: Date.now() });
    }, 50 + Math.random() * 150);
    return () => clearInterval(id); // teardown!
  });
}

const feed$ = merge(
  priceFeed('AAPL', 190), priceFeed('MSFT', 420), priceFeed('TSLA', 250),
).pipe(share());
// ----------------------------------------------

type Out =
  | { kind: 'avg'; symbol: string; avg: number }
  | { kind: 'alert'; symbol: string; text: string }
  | { kind: 'render'; symbol: string; price: number };

// Task 1 — one independent pipeline per symbol
const dashboard$ = feed$.pipe(
  groupBy(t => t.symbol),
  mergeMap(group$ => {
    const ticks$ = group$.pipe(distinctUntilChanged((a, b) => a.price === b.price), share());
    return merge(
      // Task 2 — 5 s sliding moving average, every second
      ticks$.pipe(movingAverage(5000, 1000), map((avg): Out => ({ kind: 'avg', symbol: group$.key, avg }))),
      // Task 3 — >2% vs the price 60 s earlier
      ticks$.pipe(spikeAlert(60_000, 0.02), map((a): Out => ({
        kind: 'alert', symbol: a.symbol,
        text: `${a.symbol} ${a.changePct > 0 ? '+' : ''}${a.changePct}% in 60 s (${a.refPrice} -> ${a.price})`,
      }))),
      // Task 4 — at most 4 renders/second per symbol
      ticks$.pipe(sampleTime(250), map((t): Out => ({ kind: 'render', symbol: t.symbol, price: t.price }))),
    );
  }),
  takeUntil(timer(RUN_MS)),                            // Task 6 — stop everything
);

// The process must end by itself once everything is unsubscribed (no timer left).
process.on('exit', code => console.log(`process exited by itself (exit code ${code}) at t=${sec()}s`));

// ---- console dashboard
const state: Record<string, { price?: number; avg?: number; renders: number }> = {};
const start = Date.now();
const sec = () => ((Date.now() - start) / 1000).toFixed(1);
let lastPrint = 0;

dashboard$.subscribe({
  next: o => {
    const s = (state[o.symbol] ??= { renders: 0 });
    if (o.kind === 'render') { s.price = o.price; s.renders++; }
    if (o.kind === 'avg') s.avg = o.avg;
    if (o.kind === 'alert') console.log(`t=${sec()}s  ALERT ${o.text}`);
    if (Date.now() - lastPrint >= 5000) {              // print a snapshot every 5 s
      lastPrint = Date.now();
      console.log(`t=${sec()}s  ` + Object.entries(state)
        .map(([k, v]) => `${k} price=${v.price} avg5s=${v.avg}`).join(' | '));
    }
  },
  complete: () => {
    const secs = RUN_MS / 1000;
    console.log(`\nCompleted after ${sec()} s. Renders per symbol: ` + Object.entries(state)
      .map(([k, v]) => `${k}=${v.renders} (${(v.renders / secs).toFixed(2)}/s)`).join(', '));
    // Task 6 — prove nothing is left: wait one tick, then list what keeps Node alive
    setImmediate(() => {
      console.log('\nwhy-is-node-running report:');
      whyIsNodeRunning();
    });
  },
});
