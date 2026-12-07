// Exercise 2 — console dashboard + memory check.
// Run:  node --expose-gc --import tsx ecommerce/dashboard.ts         (5 minutes)
//       RUN_SECONDS=30 node --import tsx ecommerce/dashboard.ts      (short run)
import { Observable, combineLatest, timer, Subject } from 'rxjs';
import { share, takeUntil, scan, startWith, filter } from 'rxjs/operators';
import { writeFileSync, mkdirSync } from 'node:fs';
import { eventStream } from './generator.ts';
import {
  eventsPerSecond, revenueLast, activeSessions, topTerms, funnel, botDetector, searchAsYouType, fakeApi,
} from './pipeline.ts';

const RUN_SECONDS = Number(process.env.RUN_SECONDS ?? 300);
const ABANDON_MS = Number(process.env.ABANDON_MS ?? 30 * 60_000);   // idle time before a session is abandoned
const HEAP_FILE = process.env.HEAP_FILE ?? 'heap.csv';
const stop$ = timer(RUN_SECONDS * 1000);

const events$ = eventStream({ eventsPerSecond: 500 }).pipe(share(), takeUntil(stop$));

// simulated user typing in the search box (one key every 120 ms, then a pause)
const WORDS = ['sh', 'jac', 'pho', 'la', 'wat'];
const keystrokes$ = new Observable<string>(sub => {
  let w = 0, i = 0;
  const id = setInterval(() => {
    const word = WORDS[w]; i++;
    if (i <= word.length) sub.next(word.slice(0, i));
    else if (i > word.length + 10) { i = 0; w = (w + 1) % WORDS.length; }
  }, 120);
  return () => clearInterval(id);
}).pipe(takeUntil(stop$));

// ---- funnel statistics
const funnelStats$ = funnel(events$, ABANDON_MS).pipe(
  scan((s, r) => {
    if (r.status === 'started') s.started++;
    if (r.status === 'abandoned') s.abandoned++;
    if (r.status === 'purchased') {
      s.purchased++;
      if (r.clickToCartMs != null) { s.c2c += r.clickToCartMs; s.nc2c++; }
      if (r.cartToPurchaseMs != null) { s.c2p += r.cartToPurchaseMs; s.nc2p++; }
    }
    return s;
  }, { started: 0, purchased: 0, abandoned: 0, c2c: 0, nc2c: 0, c2p: 0, nc2p: 0 }),
  startWith({ started: 0, purchased: 0, abandoned: 0, c2c: 0, nc2c: 0, c2p: 0, nc2p: 0 }),
);

const botAlerts: string[] = [];
botDetector(events$).pipe(takeUntil(stop$)).subscribe(a => {
  const line = `t=${Math.round(process.uptime())}s BOT ALERT user=${a.userId} events in 5 s=${a.count}`;
  botAlerts.push(line);
  console.log('🚨 ' + line);
});

let lastSearch = '';
searchAsYouType(keystrokes$, fakeApi).pipe(takeUntil(stop$)).subscribe(r => { lastSearch = `"${r.q}" -> [${r.results.join(', ')}]`; });

const dashboard$ = combineLatest({
  eps: eventsPerSecond(events$),
  revenue: revenueLast(events$),
  active: activeSessions(events$),
  top: topTerms(events$).pipe(startWith([] as [string, number][])),
  funnel: funnelStats$,
});

let latest: any;
// takeUntil on every subscription: the interval() ticks inside the KPIs would otherwise run forever
dashboard$.pipe(takeUntil(stop$)).subscribe(d => { latest = d; });

// print every 5 s
const printer = setInterval(() => {
  if (!latest) return;
  const f = latest.funnel;
  console.log(`\n=== t=${Math.round(process.uptime())}s ===`);
  console.log(`events/s=${latest.eps}  revenue(5 min)=${latest.revenue}  active sessions(30 s)=${latest.active}`);
  console.log(`top10 (1 min): ${latest.top.map(([t, c]: [string, number]) => `${t}:${c}`).join(' ')}`);
  console.log(`funnel: started=${f.started} purchased=${f.purchased} abandoned=${f.abandoned} ` +
    `conversion=${(100 * f.purchased / Math.max(1, f.started)).toFixed(1)}% ` +
    `avg click→cart=${(f.c2c / Math.max(1, f.nc2c) / 1000).toFixed(1)}s avg cart→purchase=${(f.c2p / Math.max(1, f.nc2p) / 1000).toFixed(1)}s`);
  console.log(`search-as-you-type: ${lastSearch}`);
}, 5000);

// ---- memory check: heapUsed every 10 s
const heap: string[] = ['t_s,heapUsed_MB,heapUsed_afterGC_MB'];
const sample = () => {
  const raw = process.memoryUsage().heapUsed / 1e6;
  (globalThis as any).gc?.();
  const afterGc = process.memoryUsage().heapUsed / 1e6;
  heap.push(`${Math.round(process.uptime())},${raw.toFixed(2)},${afterGc.toFixed(2)}`);
};
const sampler = setInterval(sample, 10_000);

stop$.subscribe(() => {
  sample();
  clearInterval(printer); clearInterval(sampler);
  mkdirSync('ecommerce/outputs', { recursive: true });
  writeFileSync(`ecommerce/outputs/${HEAP_FILE}`, heap.join('\n') + '\n');
  console.log(`\nDONE. heap samples written to ecommerce/outputs/${HEAP_FILE}`);
  console.log(heap.join('\n'));
});
