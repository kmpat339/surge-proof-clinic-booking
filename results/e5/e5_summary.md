# E5 failure mid-rush: median of runs per fault

| fault | runs | req/s before | failed | errors % | retried | ALB stops (s) | restored (s) | 95% back (s) | p95 before | p95 peak | Redis back (s) | double-booked | lost |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| F1 | 1 | 862.4 | 0.0 | 0.0 | 0.0 | 43.4 | 73.7 | 73.0 | 21.0 | 6976.0 | – | 0 | 0 |
| F1h | 1 | 851.8 | 15.0 | 0.0 | 2455.0 | 43.1 | 76.3 | 92.0 | 32.5 | 20639.8 | – | 0 | 0 |
| F1h-10s | 1 | 853.4 | 0.0 | 0.0 | 1579.0 | 23.9 | 53.0 | 53.0 | 21.8 | 20569.2 | – | 0 | 0 |
| F2 | 1 | 862.9 | 0.0 | 0.0 | 0.0 | 4.7 | 125.0 | 47.0 | 21.0 | 4507.2 | – | 0 | 0 |
| F3 | 1 | 860.0 | 0.0 | 0.0 | 0.0 | 4.9 | 110.7 | 46.0 | 29.0 | 7813.8 | – | 0 | 0 |
| F4 | 1 | 862.5 | 0.0 | 0.0 | 0.0 | – | – | 0.0 | 21.5 | 49.0 | 96.7 | 0 | 0 |
| F4-cache | 1 | 866.0 | 0.0 | 0.0 | 0.0 | – | – | 22.0 | 7.0 | 6080.2 | 69.3 | 0 | 0 |

Times are seconds after the fault. Failed = no answer, 5xx or timeout in the failure window (fault until capacity restored). Double-booked and lost are the worst run and must be 0.
