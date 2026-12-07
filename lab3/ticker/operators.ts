// Stock ticker operators (tasks 2 and 3), kept separate so they can be marble-tested.
import { OperatorFunction } from 'rxjs';
import { bufferTime, filter, map, scan } from 'rxjs/operators';

export interface Tick { symbol: string; price: number; ts: number }
export interface Alert { symbol: string; price: number; refPrice: number; refTs: number; ts: number; changePct: number }

/**
 * Task 2 — moving average over a SLIDING window: buffers of `windowMs`, a new one every `everyMs`.
 * bufferTime(5000, 1000) -> every second, the average of the last 5 seconds.
 */
export const movingAverage = (windowMs = 5000, everyMs = 1000): OperatorFunction<Tick, number> => src =>
  src.pipe(
    bufferTime(windowMs, everyMs),
    filter(buf => buf.length > 0),
    map(buf => +(buf.reduce((s, t) => s + t.price, 0) / buf.length).toFixed(2)),
  );

/**
 * Task 3 — spike alert: price changed by more than `threshold` relative to the price `lookbackMs` earlier.
 * Design: scan with a small time-pruned buffer of ticks (one per symbol, since this runs inside groupBy).
 *  - keep only the ticks of the last `lookbackMs` + the newest tick that is just older than that
 *    -> that tick IS "the price 60 s earlier" (the price in force at now - 60 s)
 *  - memory is bounded by the number of ticks in 60 s
 *  - an alert is emitted when the symbol ENTERS the spike state, not on every tick while it stays in it
 */
export const spikeAlert = (lookbackMs = 60_000, threshold = 0.02): OperatorFunction<Tick, Alert> => src =>
  src.pipe(
    scan((st, t) => {
      st.buf.push(t);
      // drop the oldest tick while the second-oldest is already at least lookbackMs old
      while (st.buf.length > 1 && st.buf[1].ts <= t.ts - lookbackMs) st.buf.shift();
      const ref = st.buf[0];
      const hasRef = ref.ts <= t.ts - lookbackMs;                 // we really have a price 60 s back
      const change = hasRef ? (t.price - ref.price) / ref.price : 0;
      const spiking = Math.abs(change) > threshold;
      st.alert = spiking && !st.spiking
        ? { symbol: t.symbol, price: t.price, refPrice: ref.price, refTs: ref.ts, ts: t.ts, changePct: +(change * 100).toFixed(2) }
        : null;
      st.spiking = spiking;
      return st;
    }, { buf: [] as Tick[], spiking: false, alert: null as Alert | null }),
    map(st => st.alert),
    filter((a): a is Alert => a !== null),
  );
