# Raft slot store

A replicated slot store for the surge-proof clinic booking system, built from
scratch on Raft. It implements the same `slotstore.Store` interface as the
team's DynamoDB and in-memory stores, so the booking API switches to it with
`STORE_BACKEND=raft`. Experiment E6 compares it with DynamoDB and managed SQL
(Aurora / RDS PostgreSQL).

The goal is a store that beats the managed databases on the workload that
matters in a vaccine surge: thousands of patients racing for the same few
slots, with no double bookings, no overselling, and retries that never book
twice.

## Results so far

From 3 real `raftnode` processes on one 2-vCPU machine (fsync on). The AWS
numbers come from E6; these show the relative effects.

| | requests/s | p99 |
|---|---|---|
| Concentrated (200k slots, 1 clinic), HTTP/JSON | ~21,000 | 11 ms |
| Concentrated, binary protocol | ~41,000 | 5.5 ms |
| Hot slot (everyone wants 1 slot), binary | 90,000-110,000 | 2.5-3 ms |
| Local PostgreSQL 16 (1 node, no replication), concentrated | ~8,700 | 18 ms |
| Local PostgreSQL 16, hot slot | ~9,100 | 22 ms |

| Failure | writes stop for |
|---|---|
| Leader crash, 500 ms election timeout (default) | 0.6-0.8 s |
| Leader crash, 300 ms election timeout | 0.35-0.5 s |
| Planned leader change (transfer, e.g. a deploy) | 0.01-0.02 s |
| AWS documents for Aurora / RDS Multi-AZ failover | up to 30-60 s / 60-120 s |

Correctness: every chaos run (crashes, partitions, message loss, leader
transfers, snapshots) is checked for double bookings, overselling, lost and
phantom bookings, and for linearizability with Porcupine.

## Design

```
booking API --(binary protocol or HTTP)--> leader --AppendEntries--> followers
                                             |
                    fast path: rejections and retries answered from committed state
```

**Raft core** (`core/`), single event loop owning all state:
- Pre-Vote and CheckQuorum: a node cut off from the cluster cannot disrupt it
  when it comes back, and an isolated leader steps down.
- Leader leases: reads and rejections need no network round. Followers refuse
  to vote within an election timeout of hearing from the leader, so the leader
  knows no other leader can exist. ReadIndex is the fallback.
- Pipelined AppendEntries (64 in flight per follower) with conflict hints.
- Group commit: one fsync covers every write that queued up meanwhile; the
  leader writes its disk in parallel with replicating; followers acknowledge
  only durable entries.
- Segmented WAL with CRCs and torn-write recovery; fdatasync on preallocated
  segments (an append never changes the file size, so fdatasync flushes data only).
- Snapshots and log compaction; InstallSnapshot for followers that fall behind.
  Only a prefix of WAL segments is ever deleted (deleting one from the middle
  could bring back entries a later segment truncated).
- Leadership transfer (TimeoutNow): planned restarts hand over in ~10 ms. The
  old leader gives up its lease before the new leader can be elected, for the
  rest of its term.
- Preferred leader: keeps the leader in the clients' AZ.

**Booking state machine** (`booking/`), deterministic on every node:
- The leader stamps each log entry with its clock; holds expire against the
  stamp, so all replicas agree.
- Idempotency records live in the replicated state (15 min): a retry returns
  the first answer, even across leader changes and snapshots.
- Dose pools (N interchangeable doses), one-hold-per-patient (a replicated
  policy, off in E6 to match DynamoDB), receipt fencing.

**Replica** (`replica/`):
- Batching that grows with load (natural batching, no timers).
- Fast path: under the lease, the leader answers holds that committed state
  already decides (taken slot, empty pool, retry) without a log entry. 1,000
  patients racing for one slot cost ONE log entry.
- Admission control: beyond `MAX_PENDING` requests the leader answers `busy`
  (definitely not applied, safe to retry) instead of queueing forever.
- Reads check the lease again after reading, so a read finished under the
  lease even if its goroutine paused or a transfer started.
- Open-slot lists are cached per clinic until the clinic changes or a hold in
  it expires.

**Multi-Raft** (`-groups N`): N independent Raft groups per node over one
TCP connection per pair of nodes (`core.Mux`). Each clinic belongs to one
group (`wire.GroupOf`, an FNV hash), so every operation touches one group, and
the whole store stays linearizable (linearizability is per object). Group g
prefers node g as leader, so the leaders, and the write load, spread over the
machines. One-hold-per-patient is enforced within a group, not across groups.
Measured honestly: on one 2-vCPU machine 3 groups are ~30% *slower* than 1
(three logs, three sets of fsyncs and heartbeats on the same two cores); the
gain needs a machine per leader, which is what E6 on AWS measures (spread
workload, `GROUPS=1` vs `GROUPS=3`).

**Escrow for dose pools** (`booking/escrow.go`, `escrow/`, Multi-Raft only):
a pool whose ID starts with `escrow-` is split into one share per group, and
each patient's hold goes to the group picked by hashing (clinic, pool,
patient). Every group sells from its own share with no coordination, and a
group can never sell more than its share, so the pool cannot be oversold. When
a share runs dry, a rebalancer (on whichever node leads group 0) moves doses
with three idempotent log commands: debit at the source (doses go "in
transit"), credit at the target (once per transfer ID), settle at the source.
A transfer interrupted by a crash is finished by the next pass. The trade-off:
a patient can be told "sold out" by their group while another group still has
doses, until the next rebalance (~20 ms locally). The pool still sells out
completely, with no overselling, but it is not linearizable as one counter, so
the chaos/linearizability checks do not use escrow pools. Pools without the
prefix live in their clinic's group as before.

**Client** (`client/`): finds the leader, follows redirects, retries unknown
outcomes with the same idempotency key, full-jitter backoff. It uses the
binary protocol (multiplexed TCP, request IDs, batched flushes) with every node
that advertises it in `/status`, HTTP otherwise.

## Code map

| Package | What it is |
|---|---|
| `core` | Raft: node, WAL, snapshots, transport, simulated network |
| `booking` | the replicated state machine and its snapshot encoding |
| `replica` | Raft node + state machine: batching, fast path, reads, admission |
| `server` | the node's HTTP API, binary protocol, metrics, admin (fault) endpoints |
| `client` | `slotstore.Store` over the network (used by the booking API) |
| `escrow` | rebalancer moving dose-pool shares between Raft groups |
| `wire` | request/response formats (JSON and binary) |
| `cmd/raftnode` | the node binary |
| `cmd/loadgen` | load generator for E6 (raft, dynamodb, postgres, api targets) |
| `cmd/raftcheck` | correctness check of a run (state + history + linearizability) |
| `loadgen`, `check`, `history`, `linearize`, `chaos` | E6 tooling and correctness tests |
| `deploy/docker` | images and a compose file for the whole stack |
| `deploy/terraform` | E6 on AWS |
| `scripts/e6`, `scripts/exp`, `scripts/local` | experiment and local-cluster scripts |

The PostgreSQL baseline store is `src/slotstore/pgstore`.

## Running it

### Locally on Windows

```powershell
.\raft\scripts\local\start-cluster.ps1 -Clean
.\raft\bin\loadgen.exe seed -target raft -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 -workload demo
$env:STORE_BACKEND="raft"; $env:RAFT_NODES="127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"; go run ./src/api
.\raft\bin\loadgen.exe run -target raft -nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 -workload concentrated -seed-first -workers 32,64 -stage 15s
.\raft\scripts\local\stop-cluster.ps1
```

The `demo` workload seeds the same slots as the API's in-memory store
(`clinic-1`, `2026-12-14T09:00`, ...), so the team's smoke test runs on Raft too.

### With Docker

```bash
docker compose -f raft/deploy/docker/docker-compose.yml up -d --build
docker compose -f raft/deploy/docker/docker-compose.yml run --rm loadgen seed -workload demo
curl "http://localhost:8080/clinics/clinic-1/slots?type=covid-vaccine"
```

### On AWS (E6)

```bash
cd raft/deploy/terraform
cp terraform.tfvars.example terraform.tfvars    # set allowed_cidr; pick baselines
terraform init && terraform apply
../../scripts/e6/push-images.sh                 # build + push (arm64 by default)
../../scripts/e6/ablate.sh --reset              # nodes pull the new images
../../scripts/e6/remote-run.sh steady surge faults
aws s3 sync s3://$(terraform output -raw results_bucket)/ ../../results/
python3 ../../scripts/e6/summarize.py ../../results/<stamp>
terraform destroy                               # stop paying
```

On Windows, the PowerShell scripts do the same: `raft/scripts/e6/push-images.ps1`
and `raft/scripts/e6/remote-run.ps1` (`-Log`, `-Fetch`).

`profile = "learnerlab"` (default) fits AWS Academy Learner Lab: large or
smaller instances, gp3 disks, no IAM creation (it uses `LabInstanceProfile`).
`profile = "ideal"` is the design for our own account: local NVMe for the WAL
(m7gd), bigger Graviton instances, two load generators.

Ablations restart the nodes with one setting changed:

```bash
raft/scripts/e6/ablate.sh FAST_PATH=false
raft/scripts/e6/ablate.sh ELECTION_TIMEOUT=1s HEARTBEAT=100ms
raft/scripts/e6/ablate.sh WAL_PREALLOC=false
raft/scripts/e6/ablate.sh MAX_PENDING=-1
raft/scripts/e6/ablate.sh --reset
```

Client-side ablations are loadgen flags: `-protocol http`, `-one-hold-per-patient`.

### More experiments (E7-E15)

`scripts/exp` runs the follow-up experiments with no manual steps between
runs. They cover the demand:supply sweep against DynamoDB and Aurora/RDS, a
cold surge, gray failures, failover CDFs, catch-up, batching, snapshot pauses,
Multi-Raft and a cost model, plus the local escrow and clock-skew experiments.
See [scripts/exp/README.md](scripts/exp/README.md).

## Node settings

Every flag has an environment variable (shown in `raftnode -h`).

| Variable | Default | Meaning |
|---|---|---|
| `RAFT_ID`, `RAFT_PEERS`, `API_PEERS` | | identity and peers (`n1=host:port,...`) |
| `RAFT_LISTEN`, `API_LISTEN`, `BIN_LISTEN` | `:7100`, `:7000`, API port + 200 | listeners; `BIN_LISTEN=off` disables the binary protocol |
| `DATA_DIR` | `./raft-data` | WAL and snapshots |
| `HEARTBEAT`, `ELECTION_TIMEOUT` | 50ms, 500ms | a crashed leader is replaced after 1-2x the timeout |
| `PREFERRED_LEADER` | none | node that should lead when healthy |
| `GROUPS` | 1 | Raft groups (Multi-Raft); leaders spread over the nodes |
| `FAST_PATH` | true | answer losing holds and retries without consensus |
| `MAX_PENDING` | 10000 | admission control (-1 = off) |
| `MAX_BATCH`, `MAX_INFLIGHT_BATCHES` | 2048, 8 | batching |
| `SNAPSHOT_ENTRIES`, `SNAPSHOT_MB` | 50000, 128 | snapshot frequency (-1 = never) |
| `WAL_SEGMENT_MB`, `WAL_PREALLOC` | 64, true | WAL segments |
| `FSYNC` | true | never turn off in a real run |
| `PREVOTE`, `CHECK_QUORUM` | true | for ablations only |
| `ADMIN_ENDPOINTS` | false | `/admin/crash`, `/isolate`, `/heal`, `/transfer`, `/fault` (gray failures) for experiments |
| `ESCROW_INTERVAL` | 50ms | Multi-Raft: how often the escrow rebalancer runs |

## Tests

```bash
go test -race ./raft/...                                   # everything (~5 min; chaos included)
go test -short ./raft/...                                  # fast: skips chaos
CHAOS_SEEDS=20 go test ./raft/chaos/                       # longer soak
PGSTORE_TEST_URL=postgres://... go test ./src/slotstore/pgstore/
```

On a 2-core machine, `go test -race ./raft/...` runs the chaos package next
to everything else and the linearizability checker can run out of its 2-minute
budget: the verdict is then `Unknown` (could not decide), not a violation. Use
`go test -race -p 1 ./raft/...` there.

## Limits and next steps

- With one group, one leader handles every write. Rejections, retries and
  reads scale with the fast path and caches; successful writes go through one
  log. `GROUPS=3` spreads the writes of many clinics over three leaders, but a
  single hot clinic still lives in one group (except its `escrow-` dose pools).
- Escrow keeps one record per credited transfer forever (they are small and
  rare; a real system would expire them like idempotency records).
- A snapshot pauses applying for its encoding time (~0.1 s for 200k slots).
  Snapshots are infrequent (every 50,000 entries); copy-on-write state would
  remove the pause.
- Membership is fixed (3 nodes). Replacing a machine keeps its IP and data
  disk (EBS) or catches up through InstallSnapshot (instance store).
- The cluster costs money while idle; DynamoDB does not. The release-window
  schedule in Terraform starts it only around announced releases.
