# Extra Raft experiments (E7–E15)

These run on top of the E6 setup (`raft/deploy/terraform`, `raft/scripts/e6`):
the same stack, the same load generator, with no manual steps between runs.
Every run writes JSON/CSV under `/results/<stamp>/` on the load generator and
is synced to the results bucket after each phase.

| Exp | Phase | What it varies | What it shows |
|---|---|---|---|
| E7 | `ratio` | demand : supply 0.5–50, one hot clinic vs 100 clinics; Raft vs DynamoDB (plain and read-before-write) vs Aurora/RDS | where Raft beats managed DBs: rejection-heavy traffic on hot keys; cost per million requests |
| E8 | `coldsurge` | 200 → 20,000 req/s in one second; Raft with/without admission control; a brand-new DynamoDB table vs a pre-warmed one | the first minute of a real rush |
| E9 | `gray` | 11 faults: slow disks, slow/lossy links, one-way and partial partitions, busy CPU, clock jump | p99, elections and a raftcheck verdict per fault |
| E10 | `failover` | election timeout 150 ms–1 s, 50 leader crashes each; then 20 ± 10 ms jitter on every link | failover-time CDF (vs AWS's documented Aurora/RDS failover); false elections |
| E11 | `catchup` | a follower cut off for 10 s, 60 s, 5 min | catch-up time, snapshot vs log replay, leader p99 meanwhile |
| E12 | `batch` | max batch 1–2048 at 1k–40k req/s (`DISK=nvme` / `gp3` labels the deployment) | why batching keeps latency flat |
| E13 | `snapshot` | 0.1 M, 1 M, 3 M slots of state | snapshot pauses grow with state size |
| E14 | `multiraft` | 1 vs 3 Raft groups, one leader per machine | throughput on spread load |
| – | `soak` | 2 h at half load, a follower killed every 15 min | no drift in p99, memory or log size |
| E15 | `cost-model.py` | traffic 0.1–100k req/s, 24/7 vs release windows | when Raft becomes cheaper (uses E7's measured capacity) |
| local | `run-local.ps1` | escrow rebalancer period × demand skew; one node's clock off by ±0.1–5 s | false "sold out" rate; how far hold expiry drifts |

Fairness (the waiting room, E4) is Milena's experiment and is not repeated here.

## Running on AWS

From Windows PowerShell, in the repo root, after `terraform apply` and
`push-images` (see `raft/README.md`). Set `admin_endpoints = true` (the
default), and enable `dynamodb`, plus `aurora` or `rds`, to get the baselines in E7/E8.

```powershell
# 1. A short dry run of the plumbing (about 10 minutes):
$env:QUICK=1; .\raft\scripts\exp\remote-exp.ps1 ratio gray failover; Remove-Item env:QUICK
.\raft\scripts\exp\remote-exp.ps1 -Log           # repeat to follow it

# 2. Session 1 (about 2.5 h): the managed-database comparison
$env:PG_URL = terraform -chdir=raft/deploy/terraform output -raw aurora_url
$env:PG_NAME = "aurora"; $env:PG_COST = "0.146"
.\raft\scripts\exp\remote-exp.ps1 ratio coldsurge

# 3. Session 2 (about 2 h): Raft on its own
Remove-Item env:PG_URL
.\raft\scripts\exp\remote-exp.ps1 gray failover catchup batch snapshot multiraft

# 4. Results and figures (pip install matplotlib for the figures)
.\raft\scripts\exp\remote-exp.ps1 -Fetch
python raft\scripts\exp\analyze.py raft\results\<stamp>
python raft\scripts\exp\cost-model.py --results raft\results\<stamp> --rejected 0.9
```

The bash launcher `remote-exp.sh` takes the same arguments (`--log`, `--fetch`).

A Learner Lab session stops the instances after about 4 hours, which is why
the work is split into two sessions. Results from finished phases are already
in S3 when that happens; instance-store data on the nodes is lost.

Shrink a phase with its variables. They are passed through from your
environment, and the defaults are at the top of each phase in `run-exp.sh`:
`RATIOS="0.5 2 10 50"`, `RATIO_WORKLOADS=concentrated`, `REPS=3`,
`FO_TRIALS=100`, `GRAY_FAULTS="slow-disk-leader:50ms partial-leader"`,
`CU_OUTAGES="10 60"`, `SNAP_STATES="100000 1000000"`, `DISK=nvme`...

## Running locally

The escrow and clock experiments run in-process, on Windows too:

```powershell
.\raft\scripts\exp\run-local.ps1
python raft\scripts\exp\analyze.py raft\results\local
```

The AWS phases also run against a local 3-node cluster on Linux/macOS/WSL.
`local-ctl.sh`'s header has the full command; use `EXP_LOCAL=1 QUICK=1`.

## What to know before reading the numbers

- **Demand : supply.** It is hold attempts in the run divided by slots. Above
  1, most holds must be rejected, and loadgen prints "the dataset is running
  out of open slots". In E7 that is the point, not a mistake.
- **Fresh state.** Raft runs start from a wiped cluster (`stop-raftnode
  --wipe` over SSM). Otherwise every seeded run grows the state machine, and
  snapshots (which pause the applier for about 1 s per 100 MB of state) would
  leak into unrelated runs. E13 measures exactly that effect.
- **Gray faults** are injected inside the nodes (`/admin/fault`): link delay,
  jitter and loss on Raft messages, one-way cuts, an fsync delay, spinning
  goroutines, a wall-clock offset. A lost Raft message is an omission fault,
  which is harsher than packet loss, because TCP would have retransmitted.
- **Fairness of the baselines.** The DynamoDB read-before-write variant is
  DynamoDB's answer to the Raft fast path. Learner Lab RDS/Aurora is
  single-AZ on burstable instances; say so in the report. The managed
  failover times in the E10 figure are AWS's documented ones, not measured
  (no Multi-AZ in Learner Lab).
- **Open loop.** E7–E14 send at fixed rates and measure from the scheduled
  send time, so stalls are not hidden (no coordinated omission).
