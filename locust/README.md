# Locust suite

One load-test suite for every experiment (E1-E6). It drives the booking API the way patients do, writes one history line per request for the correctness checks, and saves each run in its own folder.

## Run a test

```bash
locust/run.sh --host alb --name E1-4tasks-spread --shape step -e THINK_MIN=0 -e THINK_MAX=0
```

**From inside AWS** (the numbers the report should use: no laptop network in them), the same options go to the wizard, and the results land in the same `results/local/` folder:

```bash
./setup.sh loadtest --name E1-4tasks-spread --shape step -e THINK_MIN=0 -e THINK_MAX=0
```

`--host alb` uses the deployed stack's ALB (`infra/terraform` output); any URL works, e.g. `--host http://localhost:8080`. It uses the local `locust` (2.47.0, `pip install -r locust/requirements.txt`) or, without one, the same version in Docker.

Every run goes to `results/local/<name>-<UTC>/` (gitignored):

| File | What |
|---|---|
| `run.json` | the exact settings, host and git commit of the run |
| `locust_stats.csv`, `locust_stats_history.csv`, `locust_failures.csv`, `report.html` | Locust's numbers: per route and over time |
| `history/history-<host>-<pid>.jsonl` | one line per operation (below), one file per Locust process |
| `stages.csv` | UTC and epoch-ms time of every change in the target user count; lines up with `faults.csv` and CloudWatch |
| `steps.csv`, `summary.json` | step shape only: each step's throughput, p50/p95/p99, error rate, and the **max sustainable** step |
| `locust.log` | the console output |

## What a user does

| Class | Flow |
|---|---|
| `Patient` (default) | The proposal's mix: **70% browse, 15% hold, 10% confirm, 5% release** (`MIX`). Without a hold it browses or holds (70:15); with a hold it confirms or releases (10:5). A hold lost to a 409 sends it back to browsing. After a booking it becomes a new patient (one patient, one hold at a time) |
| `Browser` | Browse only: read load on the slot lists (E3) |

`--class "Patient Browser"` runs both. **Requests the way real clients send them:** every hold gets a fresh `Idempotency-Key`; a timeout, connection error or 5xx is retried **with the same key** after an exponential backoff with jitter (`MAX_RETRIES`, `BACKOFF_BASE`, `BACKOFF_MAX`). 404, 409 (`slot_taken`, `patient_has_hold`) and 410 (`hold_expired`) are normal answers in a rush, so Locust counts them as successes; **Locust's error rate means the system failed** (5xx, timeouts, no response), which is what the 1% stop rule is about.

## Shapes

| `--shape` | For | Settings (env, with `-e`) |
|---|---|---|
| `step` | E1, E6 max throughput | `STEP_START=10 STEP_ADD=10 STEP_SECONDS=60 STEP_MAX=500`. After each step it records the last ~10 s and **stops when p95 > `SLO_P95_MS` (500) or errors > `SLO_ERROR_PCT` (1)**, the proposal's stop rule (`STOP_ON_SLO=0` keeps going) |
| `spike` | E4 flash crowd, E5 failure mid-rush | `SPIKE_BASE=20 SPIKE_PEAK=300 SPIKE_AT=30 SPIKE_HOLD=60 SPIKE_FADE=60`; the crowd arrives in ~3 s (`SPIKE_RATE`) |
| `ramp` | gradual load | `RAMP_USERS=100 RAMP_SECONDS=120 RAMP_HOLD=180` |
| `none` | anything else | `--users 20 --rate 5 --time 2m` |

## Workload and other settings

| Setting | Default | Meaning |
|---|---|---|
| `--workload` | `spread` | `spread`: random clinic and type. `concentrated`: everyone on `clinic-1` `covid-vaccine` (the 2021 rush); when no slot is open, patients keep clicking ones that were, so contention stays on the store |
| `SEED_CLINICS`, `SEED_SLOTS_PER_TYPE`, `SEED_TYPES` | from the last `./setup.sh seed` | the slot table's size; `run.sh` reads it from `.clinic/seed.json`, so it always matches. Without a seed: 3, 8, `covid-vaccine,flu-shot` |
| `HISTORY_LIST_OPEN` | 0 | 1 = history `list` lines also carry the slot IDs returned (`open`); large at high request rates |
| `SKIP_BROWSE` | 0 | 1 = patients never list slots: each hold picks a random seeded slot (E2's "hold requests only", so the list's size doesn't cost server CPU) |
| `THINK_MIN`, `THINK_MAX` | 0.5, 1.5 | seconds between a user's actions; `0 0` for maximum throughput (E1) |
| `REQUEST_TIMEOUT` | 10 | seconds before a request counts as timed out (and is retried) |
| `MIX` | `70,15,10,5` | browse, hold, confirm, release weights |
| `--processes` | 1 | Locust processes on this machine; `-1` = one per core |

## Per experiment

```bash
# E1 scale-out: for each task count (./setup.sh tasks 1|2|4|8), spread and concentrated
locust/run.sh --host alb --name E1-4tasks-spread --shape step --processes -1 -e THINK_MIN=0 -e THINK_MAX=0
locust/run.sh --host alb --name E1-4tasks-conc   --shape step --processes -1 --workload concentrated -e THINK_MIN=0 -e THINK_MAX=0

# E2 double-booking: a rush on few slots (./setup.sh deploy --set hold_mode=naive|lock|conditional)
locust/run.sh --host alb --name E2-naive-4tasks --shape spike --workload concentrated -e SPIKE_PEAK=1000

# E3 cache freshness (Milena): browse-heavy with bookings in the background
locust/run.sh --host alb --name E3-ttl1s --class "Patient Browser" --users 100 --rate 20 --time 5m

# E4 flash crowd (Milena): autoscaling alone vs. with the waiting room
locust/run.sh --host alb --name E4-autoscale --shape spike -e SPIKE_PEAK=600

# E5 failure mid-rush: spike, then a fault ~90 s in (./setup.sh fault kill-tasks 1 --label F1 --delay 90)
locust/run.sh --host alb --name E5-F1 --shape spike -e SPIKE_AT=30 -e SPIKE_HOLD=180
```

## Things to know before an experiment

- **Seed before every run: `./setup.sh seed`.** A fresh deploy's table is empty, and booked slots stay booked: a second run on the same data fights over leftovers. Seeding wipes and refills the table.
- **Seed enough slots.** Bookings use slots up: at 50 confirms/s, 1,000 slots last 20 seconds and the spread workload turns into a concentrated one. Seed for `bookings/s × run length` (e.g. `SEED_CLINICS=500 SEED_SLOTS_PER_TYPE=50` = 50,000 slots).
- **One Locust process tops out around 4-5k req/s** (measured on a laptop against a local container: throughput flattened while latency rose). Use `--processes -1` or the in-region load generator, and check Locust's CPU, so the client is never the bottleneck.
- **Run from inside AWS for real numbers:** `./setup.sh loadtest ...`. From a laptop every request carries ~30 ms of network (measured on AWS: median 32 ms from Boston).

## The history log

One JSON line per logical operation (retries included), in the team's shared format, **`raft/history`** (Nishit's): the Raft load generator writes the same lines, so `raftcheck`, the Porcupine linearizability check (E6) and the DynamoDB check script (E2, E5) read Locust runs too.

```json
{"client":2584710000003,"op":"hold","clinic":"clinic-3","slot":"2026-12-14T09:00","patient":"p-2852...",
 "start":1796938336694826000,"end":1796938336697027000,"outcome":"ok","expires_at":1796938636694000000,
 "attempts":1,"key":"k-25b9...","status":201,"worker":"host-258067"}
```

| Field | Meaning |
|---|---|
| `client` | one simulated user (unique across Locust processes), for Porcupine's per-client order |
| `op` | `list`, `hold`, `confirm`, `release` |
| `start`, `end` | unix nanoseconds, as the client saw them |
| `outcome` | `ok`, `slot_taken`, `patient_has_hold`, `not_found`, `hold_expired`, `unknown` (no definite answer: timeout or 5xx, may or may not have happened), `busy` (429, shed), `error` |
| `expires_at` | the hold receipt's expiry (hold ok, confirm, release), unix ns |
| `attempts` | HTTP attempts (retries + 1) |
| `status`, `worker` | extra: HTTP status and Locust process (Go readers ignore them) |

A slot two patients were both told is booked (`confirm` + `ok`) is a double-booking; a `confirm` `ok` with no booking in the store is a lost booking.

## Extending it

- **Waiting room (E4):** add the join/admission calls in `clinic/api.py` (through `call`, so they get retries and history lines) and call them in `Patient.hold` before the hold.
- **New endpoint:** a function in `clinic/api.py` using `call(...)` with a fixed route name, so Locust shows one row per route.
- Tests: `cd locust && python3 -m unittest discover -s tests`.
