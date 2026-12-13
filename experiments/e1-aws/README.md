# E1: Scale-out

How does booking throughput grow from 1 to 2, 4 and 8 booking servers, and where does it stop growing in proportion?

Owner: Divyam Patel.

## What was compared

| | Spread | Concentrated |
|---|---|---|
| Who books what | patients pick slots across many clinics and both appointment types | every patient goes after `clinic-1` `covid-vaccine` (50 slots) |
| Seed | max(500, 250 × servers) clinics × 2 types × 50 slots (50k to 200k open slots) | 10 clinics × 2 types × 50 slots |
| What it stresses | the booking servers, with load spread over many DynamoDB partitions | one hot clinic: most holds are answered "slot taken" |

Each workload ran on 1, 2, 4 and 8 booking servers, 3 times each: 24 runs.

## Setup

- **System:** booking servers on ECS Fargate (0.25 vCPU, 512 MB each) behind the ALB, autoscaling off, slot-list cache off (`CACHE_TTL_MS=0`, the default), DynamoDB on-demand with conditional-write holds. us-east-1, Learner Lab.
- **Load:** the shared Locust suite, run inside AWS (`./setup.sh loadtest`) on one Fargate task with 4 vCPU and 8 GB (`loadgen_cpu=4096`), so the load generator was never the limit (Locust printed no CPU warnings in any run). Each patient lists open slots, holds one, then confirms or releases, with 0.5 to 1.5 s of think time, so one patient is about 1 request/s.
- **Step test:** start at 50 × servers patients and add 50 × servers every 60 s (1 server: 50, 100, 150...; 8 servers: 400, 800, 1,200...). The test stops at the first step with p95 > 500 ms or errors > 1%. **Max sustainable throughput** is the best step that met both.
- **Each run:** reseed the table, step test, then the check ([`src/check`](../../src/check)), which reads every patient's history and looks up every confirmed booking in DynamoDB (extra winners, double-bookings, lost bookings).
- **Metrics:** booking CPU (ECS) and DynamoDB throttles and failed conditional writes from CloudWatch, for the max step and the step after it (`e1_metrics.py`).
- We report the median of the 3 runs per setting.

## Run it

Needs a deployed stack (`./setup.sh deploy --set loadgen_cpu=4096 --set loadgen_memory=8192`), Go, jq and the AWS CLI.

```bash
experiments/e1-aws/e1_all.sh               # all 24 runs, resumes where it stopped, then the analysis
experiments/e1-aws/e1_run.sh 4 spread      # one run: seed, step test, check
python3 experiments/e1-aws/e1_analysis.py  # tables and figures from results/local/E1-*
python3 experiments/e1-aws/e1_metrics.py   # CloudWatch CPU and DynamoDB numbers per run
```

`e1_all.sh` runs in rounds (run 1 of every setting, then run 2, then run 3), skips runs that already have a `check.json`, retries a broken run up to 3 times, and waits for new credentials when the Learner Lab session ends. Unattended: `nohup systemd-inhibit --what=sleep:idle:handle-lid-switch experiments/e1-aws/e1_all.sh > results/local/e1_all.log 2>&1 &`.

## Files in `results/e1/`

| File | What it holds |
|---|---|
| `e1_runs.csv` | one row per run: servers, workload, max sustainable req/s, patients at that step, p50/p95/p99, errors, confirmed bookings/s, double-booked slots, lost bookings |
| `e1_summary.csv`, `e1_summary.md` | the median run per setting, with min and max of the 3 runs, speedup and scaling efficiency |
| `e1_metrics.csv`, `e1_metrics_summary.csv` | CloudWatch per run and median per setting: booking CPU (average and maximum) at the max step and the step after it, DynamoDB read and write throttles, failed conditional writes |
| `e1_fig1_throughput.png` | max sustainable throughput vs servers (median, min-max band, ideal linear line) |
| `e1_fig2_efficiency.png` | scaling efficiency vs servers |
| `e1_fig3_latency.png` | p95 per step vs throughput, one line per server count (spread) |

## Results in short

Median of 3 runs. Efficiency = throughput(N) / (N × throughput(1)); 100% = perfectly linear.

| Servers | Spread req/s | Speedup | Efficiency | Concentrated req/s | Speedup | Efficiency |
|---|---|---|---|---|---|---|
| 1 | 325 | 1.00× | 100% | 503 | 1.00× | 100% |
| 2 | 724 | 2.23× | 111% | 874 | 1.74× | 87% |
| 4 | 1,164 | 3.58× | 89% | 1,725 | 3.43× | 86% |
| 8 | 2,266 | 6.96× | 87% | 2,766 | 5.50× | 69% |

Booking CPU at the max step and DynamoDB throttles (median of 3 runs, CloudWatch):

| Servers | Spread CPU avg / max | Concentrated CPU avg / max | DynamoDB throttles (all runs) |
|---|---|---|---|
| 1 | 99.8% / 99.9% | 99.8% / 100% | 0 |
| 2 | 94.6% / 100% | 93.0% / 100% | 0 |
| 4 | 94.1% / 100% | 91.6% / 100% | 0 |
| 8 | 90.1% / 100% | 92.0% / 100% | 0 |

### Key points

- **Spread scales almost linearly:** 8 servers carried 7.0× the load of 1, at 87% efficiency. The 2-server point is above 100% because the 1-server baseline is low (its 3 runs were 199, 325 and 367 req/s).
- **Concentrated scales worse:** 5.5× at 8 servers (69%). It starts higher (503 req/s on 1 server) because most of its holds fail fast with "slot taken", which is cheaper than a real booking.
- **The booking servers were the limit, not DynamoDB:** at every max step the servers ran at 90 to 100% CPU, and DynamoDB throttled 0 requests in all 24 runs, including the concentrated ones with up to 132,000 failed conditional writes per run.
- **Past the max, throughput collapses instead of levelling off:** e.g. 8 servers concentrated went from 2,766 req/s at 2,800 patients to about 1,770 req/s with p95 over 7 s at 3,200, as queued requests time out and are retried.
- **Correctness held at every scale:** 0 double-booked slots and 0 lost bookings in all 24 runs (up to 49,064 confirmed bookings in one run).
