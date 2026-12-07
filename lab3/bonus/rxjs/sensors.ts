// Bonus — Option B: sensor aggregation in RxJS.
// 1,000 sensors x 10 Hz = 10,000 events/s. Per sensor: 10 s tumbling window min/max/avg,
// alert when avg > the sensor's threshold. Then the rate is raised to find where it falls behind.
// Run: npx tsx bonus/rxjs/sensors.ts            RATES=10000,50000 SECONDS=11 npx tsx bonus/rxjs/sensors.ts
import { Observable, timer, lastValueFrom } from 'rxjs';
import { windowTime, mergeMap, reduce, map, tap, takeUntil, toArray } from 'rxjs/operators';

const N = 1000;                                                     // sensors
const WINDOW_MS = 10_000;
const RATES = (process.env.RATES ?? '10000,50000,100000,200000,400000,800000').split(',').map(Number);
const SECONDS = Number(process.env.SECONDS ?? 11);
const base = Array.from({ length: N }, () => 20 + Math.random() * 40);       // normal level 20..60
const threshold = Array.from({ length: N }, (_, i) => 50 + (i % 10));        // configured threshold 50..59

interface Reading { sensor: number; value: number; due: number }    // due = when it should have been produced

// Producer: emits every event that is due according to `rate` (catches up if the loop was late).
function sensors(rate: number): Observable<Reading> {
  return new Observable<Reading>(sub => {
    const start = performance.now();
    let emitted = 0;
    const id = setInterval(() => {
      const due = Math.floor((performance.now() - start) * rate / 1000);
      while (emitted < due) {
        const s = emitted % N;
        sub.next({ sensor: s, value: base[s] + (Math.random() - 0.5) * 10, due: start + emitted * 1000 / rate });
        emitted++;
      }
    }, 10);
    return () => clearInterval(id);
  });
}

interface WindowStats { count: number; min: Float64Array; max: Float64Array; sum: Float64Array; n: Uint32Array }
const newStats = (): WindowStats => ({
  count: 0, min: new Float64Array(N).fill(Infinity), max: new Float64Array(N).fill(-Infinity),
  sum: new Float64Array(N), n: new Uint32Array(N),
});

async function run(rate: number) {
  let processed = 0, maxLag = 0, lastLag = 0;
  const cpu0 = process.cpuUsage(), t0 = performance.now();
  const windows = await lastValueFrom(sensors(rate).pipe(
    tap(r => { processed++; lastLag = performance.now() - r.due; if (lastLag > maxLag) maxLag = lastLag; }),
    windowTime(WINDOW_MS),                                           // 10 s tumbling windows
    mergeMap(w => w.pipe(reduce((st: WindowStats | null, r) => {
      st ??= newStats();
      const s = r.sensor;
      st.count++; st.n[s]++; st.sum[s] += r.value;
      if (r.value < st.min[s]) st.min[s] = r.value;
      if (r.value > st.max[s]) st.max[s] = r.value;
      return st;
    }, null))),
    map(st => {
      if (!st) return { events: 0, alerts: 0, example: '' };
      let alerts = 0, example = '';
      for (let s = 0; s < N; s++) {
        if (!st.n[s]) continue;
        const avg = st.sum[s] / st.n[s];
        if (avg > threshold[s]) {
          alerts++;
          example ||= `sensor ${s}: min=${st.min[s].toFixed(1)} max=${st.max[s].toFixed(1)} avg=${avg.toFixed(1)} > ${threshold[s]}`;
        }
      }
      return { events: st.count, alerts, example };
    }),
    takeUntil(timer(SECONDS * 1000)),
    toArray(),
  ));
  const wall = (performance.now() - t0) / 1000;
  const cpu = process.cpuUsage(cpu0);
  const first = windows[0];
  return {
    rate, achieved: Math.round(processed / wall), cpuPct: Math.round(100 * (cpu.user + cpu.system) / 1e6 / wall),
    maxLagMs: Math.round(maxLag), lastLagMs: Math.round(lastLag),
    window1: first ? `${first.events} events, ${first.alerts} sensors alerting (e.g. ${first.example})` : 'none',
  };
}

console.log(`RxJS sensors: ${N} sensors, ${WINDOW_MS / 1000} s tumbling windows, ${SECONDS} s per rate`);
for (const rate of RATES) {
  const r = await run(rate);
  console.log(`target=${r.rate}/s achieved=${r.achieved}/s cpu=${r.cpuPct}% maxLag=${r.maxLagMs}ms lastLag=${r.lastLagMs}ms | window1: ${r.window1}`);
}
