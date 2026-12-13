# E1 scale-out: median of 3 runs per setting

| tasks | workload | max req/s | bookings/s | p50 ms | p95 ms | p99 ms | errors % | speedup | efficiency % | runs | double-booked | lost |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | conc | 502.9 | 0.0 | 94 | 220 | 280 | 0.0 | 1.0 | 100.0 | 3 | 0 | 0 |
| 2 | conc | 873.6 | 0.0 | 27 | 96 | 190 | 0.0 | 1.74 | 86.9 | 3 | 0 | 0 |
| 4 | conc | 1725.1 | 0.0 | 32 | 120 | 170 | 0.0 | 3.43 | 85.8 | 3 | 0 | 0 |
| 8 | conc | 2765.9 | 0.0 | 7 | 38 | 56 | 0.0 | 5.5 | 68.7 | 3 | 0 | 0 |
| 1 | spread | 325.4 | 28.4 | 230 | 420 | 500 | 0.0 | 1.0 | 100.0 | 3 | 0 | 0 |
| 2 | spread | 724.2 | 52.1 | 73 | 340 | 400 | 0.0 | 2.23 | 111.3 | 3 | 0 | 0 |
| 4 | spread | 1163.9 | 95.3 | 8 | 85 | 150 | 0.0 | 3.58 | 89.4 | 3 | 0 | 0 |
| 8 | spread | 2266.0 | 186.6 | 33 | 340 | 880 | 0.0 | 6.96 | 87.0 | 3 | 0 | 0 |

Max sustainable throughput = the best step with p95 ≤ 500 ms and errors ≤ 1%. Efficiency = throughput(N) / (N × throughput(1)).
