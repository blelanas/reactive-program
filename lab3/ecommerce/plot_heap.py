"""Plot outputs/heap.csv (+ heap-abandon60s.csv if present) -> outputs/heap.png"""
import csv, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

def load(path):
    rows = list(csv.DictReader(open(path)))
    return [int(r["t_s"]) for r in rows], [float(r["heapUsed_MB"]) for r in rows], [float(r["heapUsed_afterGC_MB"]) for r in rows]

plt.figure(figsize=(9, 4.5))
t, raw, gc = load("outputs/heap.csv")
plt.plot(t, raw, color="#9ab", marker=".", label="heapUsed, raw sample (abandon = 30 min)")
plt.plot(t, gc, color="#1f77b4", marker="o", label="heapUsed after GC (abandon = 30 min)")
if os.path.exists("outputs/heap-abandon60s.csv"):
    t2, _, gc2 = load("outputs/heap-abandon60s.csv")
    plt.plot(t2, gc2, color="#d62728", marker="s", label="heapUsed after GC (abandon = 60 s)")
plt.ylim(0, 40); plt.xlabel("time (s)"); plt.ylabel("MB")
plt.title("E-commerce pipeline heap, 5 min at ~510 events/s (sample every 10 s)\nlast point = after everything is unsubscribed")
plt.grid(alpha=.3); plt.legend(loc="lower right"); plt.tight_layout(); plt.savefig("outputs/heap.png", dpi=130)
