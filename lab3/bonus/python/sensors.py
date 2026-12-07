"""
Bonus — Option B: sensor aggregation in Python (asyncio + aiostream).
1,000 sensors x 10 Hz = 10,000 events/s. Per sensor: 10 s tumbling window min/max/avg,
alert when avg > the sensor's threshold. Then the rate is raised to find where it falls behind.
Run: python3 bonus/python/sensors.py         RATES=10000,50000 SECONDS=11 python3 bonus/python/sensors.py
"""
import asyncio
import os
import random
import time

from aiostream import pipable_operator, pipe, stream, streamcontext

N = 1000
WINDOW_S = 10.0
RATES = [int(x) for x in os.environ.get("RATES", "10000,50000,100000,200000,400000,800000").split(",")]
SECONDS = float(os.environ.get("SECONDS", "11"))
base = [20 + random.random() * 40 for _ in range(N)]          # normal level 20..60
threshold = [50 + (i % 10) for i in range(N)]                  # configured threshold 50..59


async def sensors(rate, seconds):
    """Producer: yields every event that is due according to `rate` (catches up if the loop was late)."""
    start = time.perf_counter()
    emitted = 0
    while time.perf_counter() - start < seconds:
        due = int((time.perf_counter() - start) * rate)
        while emitted < due:
            s = emitted % N
            yield s, base[s] + (random.random() - 0.5) * 10, start + emitted / rate
            emitted += 1
        await asyncio.sleep(0.01)


@pipable_operator
async def tumbling_stats(source, window_s, meter):
    """10 s tumbling window per sensor -> one dict of stats per window."""
    def new():
        return {"count": 0, "min": [float("inf")] * N, "max": [float("-inf")] * N, "sum": [0.0] * N, "n": [0] * N}
    st, window_end = new(), time.perf_counter() + window_s
    async with streamcontext(source) as streamer:
        async for s, v, due in streamer:
            now = time.perf_counter()
            meter["processed"] += 1
            meter["last_lag"] = now - due
            meter["max_lag"] = max(meter["max_lag"], now - due)
            if now >= window_end:
                yield st
                st, window_end = new(), window_end + window_s
            st["count"] += 1; st["n"][s] += 1; st["sum"][s] += v
            if v < st["min"][s]: st["min"][s] = v
            if v > st["max"][s]: st["max"][s] = v
    yield st


def alerts(st):
    out = []
    for s in range(N):
        if st["n"][s]:
            avg = st["sum"][s] / st["n"][s]
            if avg > threshold[s]:
                out.append(f"sensor {s}: min={st['min'][s]:.1f} max={st['max'][s]:.1f} avg={avg:.1f} > {threshold[s]}")
    return {"events": st["count"], "alerts": len(out), "example": out[0] if out else ""}


async def run(rate):
    meter = {"processed": 0, "max_lag": 0.0, "last_lag": 0.0}
    cpu0, t0 = time.process_time(), time.perf_counter()
    xs = stream.iterate(sensors(rate, SECONDS)) | tumbling_stats.pipe(WINDOW_S, meter) | pipe.map(alerts)
    windows = await stream.list(xs)
    wall = time.perf_counter() - t0
    first = windows[0] if windows else None
    w1 = f"{first['events']} events, {first['alerts']} sensors alerting (e.g. {first['example']})" if first else "none"
    print(f"target={rate}/s achieved={round(meter['processed'] / wall)}/s "
          f"cpu={round(100 * (time.process_time() - cpu0) / wall)}% "
          f"maxLag={round(meter['max_lag'] * 1000)}ms lastLag={round(meter['last_lag'] * 1000)}ms | window1: {w1}", flush=True)


async def main():
    print(f"Python sensors: {N} sensors, {WINDOW_S:.0f} s tumbling windows, {SECONDS:.0f} s per rate", flush=True)
    for rate in RATES:
        await run(rate)

asyncio.run(main())
