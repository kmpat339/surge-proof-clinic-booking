# E2: Double-booking under contention

When many patients try to hold the same slot at the same moment, which hold approach gives each slot to exactly one person, and what does that correctness cost in throughput and latency?

Owner: Khush Patel. Full analysis: [report.md](report.md).

## What was compared

The booking service picks how a hold works with one setting, `HOLD_MODE`, so everything else stays identical:

| Approach | How a hold works | Shared between servers? |
|---|---|---|
| `naive` | read the slot from DynamoDB, then write "held" with no check | no |
| `lock` | the same read and write, inside a per-slot Go mutex in each server | no, each server has its own locks |
| `conditional` (the real design) | one DynamoDB write: "set held, only if still open" | yes, DynamoDB checks and writes in one step |

## Setup

- **System:** booking servers on ECS Fargate (0.25 vCPU, 512 MB) behind the ALB, autoscaling off, DynamoDB on-demand. Region us-east-1, Learner Lab.
- **Load:** the shared Locust suite, run inside AWS (`./setup.sh loadtest`), concentrated workload (everyone on `clinic-1` `covid-vaccine`), `SKIP_BROWSE=1` (patients go straight to a hold, no slot list first), no think time. A patient who wins a hold confirms it.
- **Three tests:**
  - **Rush, 200 patients** (72 runs): 3 approaches × 1 or 4 servers × 1, 10, 100, 1,000 slots × 3 repeats. 200 patients arrive within ~0.2 s and keep clicking for 10 s.
  - **Rush, 1,000 patients** (9 runs): 3 approaches × 4 servers × 1 slot × 3 repeats.
  - **Step test** (conditional, 4 servers): add patients until p95 > 500 ms or errors > 1%. Once with 10 more patients a minute (1 and 1,000 slots), once with 1 more a minute (1 slot).
- **Each run:** seed a fresh table with exactly N open slots, rush, then check. The check ([`src/check`](../../src/check)) reads every patient's history line and counts extra winners, double-bookings and lost bookings (terms defined under [Results](#terms-used-below)). For lost bookings it looks up every confirmed booking in DynamoDB.

## Run it

Needs a deployed stack (`./setup.sh deploy`), Go, jq and the AWS CLI. Keep the laptop awake (`caffeinate`).

```bash
scripts/e2-run-all.sh rush naive 1          # one approach + server count: 4 slot counts × 3 repeats
scripts/e2-run-all.sh rush lock 4
PEAK=1000 SLOT_COUNTS=1 scripts/e2-run-all.sh rush conditional 4   # the 1,000-patient rush
scripts/e2-run-all.sh step                  # step test, 1 and 1,000 slots
scripts/e2-run-all.sh metrics               # CloudWatch numbers for runs that don't have them yet
python3 experiments/e2/rush_rates.py        # hold rate and latency during the rush only
```

Rerunning a command skips the runs already in `results/e2/summary.csv`.

## Files in `results/e2/`

| File | What it holds |
|---|---|
| `summary.csv` | one row per rush run: approach, servers, slots, repeat, patients (`peak`), patients told "you have the hold" (`hold_ok`), `slots_double_held`, `extra_winners`, `double_booked_slots`, `lost_bookings`, check exit code, Locust's whole-run hold numbers, run window, run folder |
| `rush_rates.csv` | holds/s and p50/p95/p99 during the 10 s rush only (from each run's history log) |
| `metrics.csv` | per run, from CloudWatch: DynamoDB failed conditional writes, write units, write throttles, booking CPU (1-minute average and max) |
| `step.csv`, `step-fine.csv` | step tests: the largest load that met p95 ≤ 500 ms and errors ≤ 1% |
| `prometheus/` | the whole session's Prometheus data, 5 s resolution: requests per server, hold latency, CPU per server, booking outcomes |
| `grafana/` | dashboard screenshots per group (latency, requests per server, CPU per server, booking outcomes) |

## Results in short

### Terms used below

- **Hold:** a patient picks a slot and it is reserved for them for 5 minutes.
- **Confirm:** the patient turns the hold into a booking.
- **Extra winner:** a patient told "you have the hold" while another patient's hold on the same slot was still active. Every slot should have exactly 1 winner, so anything above 0 is a correctness failure.
- **Double-booking:** two patients both told "booked" for the same slot. The worst failure: two people show up for one appointment.
- **Lost booking:** a patient told "booked" whose booking is no longer in the database, because another patient's write overwrote it. That patient shows up and has no appointment.
- **Throttled:** DynamoDB refused a write because one partition got more writes per second than it allows (about 1,000). All slots of a clinic share one partition, because the clinic is the partition key. The write never happens, so it cannot cause a double-booking. The patient gets an error and can retry.

### Extra winners

Median of 3 runs, 200 patients. 0 = correct.

**1 server**

| Approach | 1 slot | 10 slots | 100 slots | 1,000 slots |
|---|---|---|---|---|
| naive | 63 | 103 | 99 | 21 |
| lock | 0 | 0 | 0 | 0 |
| conditional | 0 | 0 | 0 | 0 |

**4 servers**

| Approach | 1 slot | 10 slots | 100 slots | 1,000 slots |
|---|---|---|---|---|
| naive | 8 | 37 | 57 | 25 |
| lock | 0 | 10 | 42 | 18 |
| conditional | 0 | 0 | 0 | 0 |

How to read it: naive, 1 server, 1 slot = 63 means one patient rightfully got the slot, and 63 more were also told they had it.

### Runs with real double-bookings or lost bookings

Out of 3 runs per setting, 200 patients. Each double-booking causes exactly one lost booking (the overwritten one), so the two counts were always equal. In the affected runs, 1 to 10 slots were double-booked.

| Approach | Servers | 1 slot | 10 slots | 100 slots | 1,000 slots |
|---|---|---|---|---|---|
| naive | 1 | 1 | 0 | 3 | 0 |
| naive | 4 | 0 | 3 | 3 | 1 |
| lock | 4 | 0 | 0 | 3 | 3 |
| lock | 1 | 0 | 0 | 0 | 0 |
| conditional | 1 | 0 | 0 | 0 | 0 |
| conditional | 4 | 0 | 0 | 0 | 0 |

### Key points

- **Conditional** had 0 extra winners, 0 double-bookings and 0 lost bookings in all 27 of its rush runs (1 and 4 servers, 200 and 1,000 patients).
- **Naive** had extra winners in every run, and real double-bookings with lost bookings in 11 of its 24 runs with 200 patients.
- **Lock** was correct on 1 server (0 extra winners in all 12 runs) and failed on 4: extra winners in 10 of 12 runs and double-bookings in 6. Each server's lock only covers the requests that reach that server.
- **One popular clinic tops out at ~1,000 holds/s.** With 4 servers, conditional hit DynamoDB's per-partition write limit (all slots share the partition key `clinic-1`, and the cap was the same at 1, 10 and 100 slots): between 0.7% and 26% of hold attempts were throttled. The fine step test flattened at ~1,000 holds/s from 6 patients on. Correctness held, because a throttled write is never applied.
- **1,000 patients** (4 servers, 1 slot): conditional still had 0 extra winners, naive had 5 to 19.

Limitations, the step test, CPU and the full tables are in [report.md](report.md).
