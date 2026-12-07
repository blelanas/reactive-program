# Bonus results

autocannon -c <connections> -d 20 http://localhost:3000/ ; /cpu hit every 1000 ms in B1/B2

| Scenario | connections | req/s | p50 (ms) | p99 (ms) | max (ms) | errors | RSS (MB) | threads | max loop lag (ms) | /cpu avg (ms) |
|---|---|---|---|---|---|---|---|---|---|---|
| A: throughput (no /cpu) | 10000 | 27225 | 251 | 1951 | 12026 | 3609 | 293 | 11 | 513 | - |
| B0: baseline (no /cpu) | 200 | 3887 | 50 | 63 | 130 | 0 | 87.6 | 11 | 10 | - |
| B1: /cpu inline (blocking) | 200 | 3422 | 51 | 182 | 214 | 0 | 88.5 | 11 | 135 | 127 |
| B2: /cpu in worker pool | 200 | 3878 | 50 | 61 | 148 | 0 | 111.4 | 13 | 8 | 130 |
