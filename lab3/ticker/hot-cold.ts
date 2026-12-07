// Task 5 — hot vs cold: count the setIntervals created with 3 subscribers, without and with share().
// Run: npx tsx ticker/hot-cold.ts
import { Observable, merge, Subscription } from 'rxjs';
import { share } from 'rxjs/operators';

interface Tick { symbol: string; price: number; ts: number }

// count every setInterval created by the program
let created = 0, cleared = 0;
const realSet = globalThis.setInterval, realClear = globalThis.clearInterval;
(globalThis as any).setInterval = (...a: Parameters<typeof setInterval>) => { created++; return realSet(...a); };
(globalThis as any).clearInterval = (id: any) => { cleared++; return realClear(id); };

function priceFeed(symbol: string, start: number): Observable<Tick> {
  return new Observable<Tick>(sub => {
    let price = start;
    const id = setInterval(() => {
      price = +(price * (1 + (Math.random() - 0.5) * 0.01)).toFixed(2);
      sub.next({ symbol, price, ts: Date.now() });
    }, 50 + Math.random() * 150);
    return () => clearInterval(id);
  });
}

function experiment(withShare: boolean) {
  created = cleared = 0;
  const raw$ = merge(priceFeed('AAPL', 190), priceFeed('MSFT', 420), priceFeed('TSLA', 250));
  const feed$ = withShare ? raw$.pipe(share()) : raw$;
  const subs: Subscription[] = [];
  const firstPrice: string[] = [];
  for (let i = 0; i < 3; i++) {                        // 3 subscribers
    let seen = false;
    subs.push(feed$.subscribe(t => {
      if (!seen && t.symbol === 'AAPL') { seen = true; firstPrice.push(`sub${i + 1}:${t.price}`); }
    }));
  }
  const atSubscribe = created;
  return new Promise<void>(resolve => setTimeout(() => {
    subs.forEach(s => s.unsubscribe());
    console.log(`${withShare ? 'WITH share()   ' : 'WITHOUT share()'}: setIntervals created=${atSubscribe}, ` +
      `cleared after unsubscribe=${cleared}, first AAPL price seen by each subscriber: ${firstPrice.join(' ')}`);
    resolve();
  }, 1000));
}

await experiment(false);
await experiment(true);
