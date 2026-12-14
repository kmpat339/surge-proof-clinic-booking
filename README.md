# Surge-Proof Clinic Appointment Booking

A distributed clinic appointment booking service that stays up during a sign-up rush, never gives the same slot to two people, and doesn't reward the fastest connection.

CS6650 Building Scalable Distributed Systems, Northeastern University, Fall 2026 · Final project by **Khush Patel, Milena Perez-Gerus, Nishit Chaudhary and Divyam Patel**

**[Experiments report](deliverables/3-experiments-report.pdf)** · **[Project management](deliverables/2-project-management.pdf)** · **[Slides](deliverables/5-presentation-slides.pdf)** · **[Piazza post](https://piazza.com/class/mtjky38bxxi60o/post/1207)**

## Final submission

Every graded part is in [`deliverables/`](deliverables), numbered as in the assignment.

| # | Part | Where |
|---|---|---|
| 1 | Code | This repository. [`deliverables/1-code.md`](deliverables/1-code.md) lists every pull request and where each experiment's code is. Each member's work shows in the [commit history](https://github.com/kmpat339/surge-proof-clinic-booking/commits/main), the [merged pull requests](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+is%3Amerged) and under [Team](#team) and [How the project progressed](#how-the-project-progressed) |
| 2 | Project management | [`deliverables/2-project-management.pdf`](deliverables/2-project-management.pdf) |
| 3 | Experiments report | [`deliverables/3-experiments-report.pdf`](deliverables/3-experiments-report.pdf). The code for every experiment is in this repo: see [Experiments](#experiments) |
| 4 | Community engagement | [`deliverables/4-community-engagement.md`](deliverables/4-community-engagement.md): our Piazza post and the 3 projects we compared with |
| 5 | Presentation slides | [`deliverables/5-presentation-slides.pdf`](deliverables/5-presentation-slides.pdf) (and the [`.pptx`](deliverables/5-presentation-slides.pptx) with speaker notes) |

Earlier documents: the [proposal](docs/proposal.pdf), the [full proposal and team charter (HW9)](docs/hw9-proposal-and-team-charter.pdf), and the [Raft store design and experiments](raft/docs/Raft%20store%20design%20and%20experiments.pdf) report (E6-E15).

## Results at a glance

- **Correctness held everywhere.** Across every experiment (scale-out, contention, failures mid-rush, Raft faults), the design never double-booked a slot or lost a confirmed booking.
- **Scaling out works until the servers saturate.** Spread traffic scaled 7.0× on 8 servers (87% efficient); the 0.25 vCPU booking servers were the limit, not DynamoDB (E1).
- **The check has to live in the database.** Only the DynamoDB conditional write kept every slot to one patient across 4 servers; a per-server lock did not (E2).
- **Caching and a waiting room protect the store, at a cost.** A 10 s cache cut DynamoDB reads by 83-94% (E3); a waiting room made booking up to 70× faster for admitted patients, at the cost of a wait (E4).
- **Autoscaling is too slow for a rush; health checks matter.** A frozen server cost 75% of throughput until the ALB noticed it, and a 10 s health check halved the damage (E5).
- **Our own Raft store beats managed databases on a hot clinic.** At 30,000 req/s, Raft answered every request while DynamoDB failed 97% and Aurora 96% (E6), and it stayed correct under 14 injected faults (E9).

## Contents

- [Why we built it](#why-we-built-it)
- [How it works](#how-it-works)
- [Experiments](#experiments): [E1](#e1-scale-out) · [E2](#e2-double-booking-under-contention) · [E3](#e3-cache-freshness) · [E4](#e4-flash-crowd-autoscaling-vs-waiting-room) · [E5](#e5-failure-mid-rush) · [E6](#e6-our-raft-store-vs-dynamodb-and-aurora) · [E7-E15](#raft-follow-up-experiments-e7-e15)
- [Run it](#run-it)
- [Tests and CI](#tests-and-ci)
- [Repo layout](#repo-layout)
- [How the project progressed](#how-the-project-progressed)
- [Team](#team)

## Why we built it

When COVID vaccine eligibility opened in early 2021, booking sites failed across the US: Massachusetts' VaxFinder crashed when about 1 million residents became eligible at once, Minnesota's site peaked at 10,000 hits/sec and had to close to new registrants, and the CDC's $44M VAMS system was reported to crash and randomly cancel appointments. Slots also went to whoever refreshed fastest, and seniors lost out. This project builds a booking system designed for exactly that kind of rush, then measures where it holds and where it breaks.

## How it works

```
Patients (Locust) ──► ALB ──► booking servers (Go, ECS Fargate, 1-8 tasks, autoscaling)
                                 │            │              │
                                 ▼            ▼              ▼
                    slot store:          Redis           SQS waiting room
                    DynamoDB (default)   (slot-list      + admission worker
                    or Raft (3 EC2)       cache)          (admits in random order)
```

| Part | What it does | Code |
|---|---|---|
| Booking API | List open slots, hold, confirm, release. Loosely follows HL7 FHIR Slot/Appointment; all patient data is synthetic | [`src/api`](src/api) |
| Holds | A picked slot is reserved for 5 minutes, one active hold per patient. On DynamoDB a hold is one conditional write ("set held, only if still open"), so two servers can never both win a slot | [`src/slotstore`](src/slotstore) |
| Idempotency keys | A retried request books only once and gets back the original answer | [`src/api`](src/api) |
| Slot stores | One interface, four stores, picked with `STORE_BACKEND`: in-memory, DynamoDB, PostgreSQL (Aurora/RDS baseline) and our own Raft store | [`src/slotstore`](src/slotstore), [`raft/`](raft) |
| Cache | Redis cache-aside for slot lists, with a configurable TTL; falls back to the store if Redis fails | [`src/api`](src/api) |
| Waiting room | Patients join an SQS queue; an admission worker lets them in at a fixed rate, in random order | [`src/admitter`](src/admitter) |
| Infrastructure | Terraform for everything (VPC, ALB, ECS, DynamoDB, Redis, SQS, Prometheus and Grafana, an in-region Locust task), driven by one wizard: `./setup.sh` | [`infra/`](infra) ([README](infra/README.md)) |
| Load tests | One Locust suite for every experiment: step, spike and ramp shapes, spread and concentrated workloads, a history log of every request | [`locust/`](locust) |
| Correctness check | After every run, compares what each patient was told with the table: extra winners, double-bookings, lost bookings | [`src/check`](src/check) |

## Experiments

Each experiment answers one question about a tradeoff. The full write-up of all six is the [experiments report](deliverables/3-experiments-report.pdf); each section below links that experiment's code, detailed README and results.

### E1: Scale-out

**Owner:** Divyam · **Question:** does throughput grow in proportion from 1 to 2, 4 and 8 booking servers, and what runs out first?

Step tests on 1, 2, 4 and 8 servers, spread and concentrated workloads, 3 runs each (24 runs).

- Spread traffic scaled **7.0× on 8 servers (87% efficient)**; one hot clinic scaled 5.5× (69%).
- At every max step the servers ran at 90-100% CPU and DynamoDB throttled **0** requests: the small servers were the limit.
- Past the max, throughput **collapsed** instead of levelling off (2,766 → 1,774 req/s), as queued requests timed out and were retried.
- 0 double-bookings and 0 lost bookings in all 24 runs.

<img src="results/e1/e1_fig1_throughput.png" width="720" alt="E1 throughput vs booking tasks">

[README](experiments/e1-aws/README.md) · [code](experiments/e1-aws) · [results](results/e1)

### E2: Double-booking under contention

**Owner:** Khush · **Question:** which way of placing a hold gives each slot to exactly one patient, and what does that correctness cost?

Naive (read then write), a per-server lock, and a DynamoDB conditional write, on 1 and 4 servers, with 200 or 1,000 patients racing for 1 to 1,000 slots (81 runs).

- **Conditional write: 0 extra winners, 0 double-bookings, 0 lost bookings** in all 27 of its runs.
- Naive had extra winners in every run and real double-bookings in 11 of 24.
- The per-server lock was correct on 1 server but failed on 4: each server's lock only covers its own requests.
- Cost: one popular slot tops out near 1,000 holds/s, DynamoDB's per-partition write limit.

<img src="results/e2/figures/e2-figure.png" width="720" alt="E2 extra winners and holds per second by approach">

[README](experiments/e2/README.md) · [detailed report](experiments/e2/report.md) · [code](experiments/e2) · [results](results/e2)

### E3: Cache freshness

**Owner:** Milena · **Question:** how much does a Redis cache on slot lists cut database reads, and how many failed clicks does the stale data cause?

Cache TTLs of 0 (off), 1 s, 10 s and 60 s, at a normal load and in a rush.

- At **10 s**, DynamoDB reads fell **83%** (normal load) and **94%** (rush), with failed clicks still low.
- At 60 s, reads fell further but failed clicks rose to 9.4% in a rush, and keys expiring together caused a small cache stampede once a minute.
- 10 s was the best tradeoff.

<img src="results/e3/e3_fig1_tradeoff.png" width="720" alt="E3 database reads vs failed clicks by TTL">

[code](experiments/e3-aws) · [prototype](experiments/e3-prototype) · [results](results/e3)

### E4: Flash crowd, autoscaling vs. waiting room

**Owner:** Milena · **Question:** in a 1,500-patient spike, does a waiting room in front of booking beat autoscaling alone?

Run A: autoscaling only. Run B: autoscaling plus an SQS waiting room that admits 20 random patients per second.

- Autoscaling never added a task in time: the spike ended first.
- With the waiting room, admitted patients saw slot lists **about 70× faster** and holds and confirms about 4× faster.
- The cost: a median wait of 30 s, fewer bookings during the spike, and the entry point (`/join`, `/status`) became the bottleneck.

<img src="results/e4/e4_fig1_comparison.png" width="720" alt="E4 autoscaling alone vs with a waiting room">

[code](experiments/e4-aws) · [prototype](experiments/e4-prototype) · [results](results/e4)

### E5: Failure mid-rush

**Owner:** Divyam · **Question:** when servers or Redis fail in the middle of a spike, what do patients notice, how fast does the system recover, and is any booking lost?

Seven faults injected 90 s into an 870-patient spike on 4 servers: stop 1 or 2 servers, freeze 1 server (with 30 s and 10 s health checks), stop 2 with autoscaling on, reboot Redis with the cache off and on.

- **0 double-bookings and 0 lost bookings** in every run (188,338 confirmed bookings).
- **A frozen server is worse than a dead one:** throughput fell about 75% until the ALB noticed it (43 s). A 10 s health check cut that to 24 s and recovery from 92 to 53 s.
- Stopped servers caused no failed requests; autoscaling reacted only after the spike had ended.
- Losing Redis caused a 10 s stall, then the cache fell back to DynamoDB.

<img src="results/e5/e5_fig1_timelines.png" width="720" alt="E5 throughput around each fault">

[README](experiments/e5-aws/README.md) · [code](experiments/e5-aws) · [fault injection](infra/scripts/fault-inject.sh) · [results](results/e5)

### E6: Our Raft store vs. DynamoDB and Aurora

**Owner:** Nishit · **Question:** under a booking surge on one hot clinic, does a Raft store we run ourselves keep answering better than managed databases?

A custom 3-node Raft store (one node per AZ) vs. DynamoDB on-demand and Aurora PostgreSQL, 500 → 30,000 req/s on one clinic.

- At 30,000 req/s, **Raft answered every request** (0 errors, p99 43 ms, 7,664 holds/s).
- **DynamoDB failed 97% and Aurora 96%**, both on one-hot-key limits (per-partition write cap; single writer with row locks).
- Raft batches decisions per disk flush and answers losing requests without a log write.

<img src="raft/results/20261211-170107/fig-e6-surge.png" width="720" alt="E6 surge: answered and failed requests per second, Raft vs DynamoDB vs Aurora">

[Raft README](raft/README.md) · [design and experiments report](raft/docs/Raft%20store%20design%20and%20experiments.pdf) · [code](raft/scripts/e6) · [results](raft/results)

### Raft follow-up experiments (E7-E15)

Nishit ran nine more experiments on the Raft store, on AWS and locally, to test it against the managed databases, under failures, and against its own design choices. Full write-up: [Raft store design and experiments](raft/docs/Raft%20store%20design%20and%20experiments.pdf); how to run them: [raft/scripts/exp/README.md](raft/scripts/exp/README.md).

| # | Question | Result |
|---|---|---|
| E7 | How does each store cope as more patients chase each slot (0.5 to 50 per slot)? | Raft made 3,200-4,000 hold decisions/s at every ratio, and got faster as more requests lost (p99 9.7 → 1.3 ms). DynamoDB failed 45-75% and Aurora 45-72%. |
| E8 | Cold surge: idle to 20,000 req/s in one second | Raft: 0 errors, with or without admission control. A brand-new DynamoDB table failed 95%, Aurora 94%. |
| E9 | 14 gray failures and partial partitions at 3,000 req/s | 0 correctness violations (checked with `raftcheck`) and 0 failed requests. Only CPU starvation on the leader hurt: p99 rose about 20×. |
| E10 | How fast is a crashed leader replaced? | About 1.3× the election timeout: 0.20 s median at 150 ms, vs ~30 s documented for Aurora. 0 false elections under network jitter. |
| E11 | Can a follower that was cut off catch up without slowing the cluster? | 10 s and 60 s outages caught up in 0.21 and 0.33 s with one snapshot; leader p99 didn't move. |
| E12 | Does batching (group commit) matter? | Most of all: batch size 1 tops out near 4,400 req/s; 64 and 2,048 reach 20,000 req/s with 0 errors. |
| E13 | How long do snapshots pause writes? | 0.15 s at 100k slots, 0.35 s at 1M; whole-run p99 barely moves. |
| E14 | Do 3 Raft groups beat 1? | Not at this scale: 1 group already carried 30,000 req/s. 3 groups added latency but removed snapshot spikes. |
| Soak | 30 minutes at 3,000 req/s, a follower killed halfway | 0 failures out of about 5.4 million requests; the log stayed bounded. |
| E15 | When is Raft cheaper? | Cheapest from ~3,200 holds/s running 24/7 (~1,000 in 4-hour booking windows): $0.08 vs $16.95 per million bookings for DynamoDB at 4,000 req/s. |
| Local | Escrow across groups and clock skew | Escrow lets groups sell without coordinating, at the cost of some early "sold out" answers; a 5 s clock jump changed nothing (E9). |

## Run it

Needs an AWS account (we used AWS Academy Learner Lab), Terraform, Docker, Go, jq and the AWS CLI.

```bash
./setup.sh creds                  # paste the Learner Lab session
./setup.sh deploy                 # everything, about 10 minutes; prints the API and Grafana URLs
./setup.sh seed --clinics 500 --slots-per-type 50
./setup.sh loadtest --name try --shape step --workload spread   # Locust inside AWS, results in results/local/
go run ./src/check -table clinic-slots results/local/try-*      # was every slot given to one patient?
./setup.sh destroy                # end of session
```

Each experiment has a one-command script:

| Experiment | Command |
|---|---|
| E1 | `experiments/e1-aws/e1_all.sh` |
| E2 | `scripts/e2-run-all.sh` |
| E5 | `experiments/e5-aws/e5_all.sh` |
| E6 | `raft/scripts/e6/run-e6.sh` |
| E7-E15 | `raft/scripts/exp/remote-exp.sh` |

## Tests and CI

37 test files cover the slot stores and the double-booking race, the API and idempotency, the correctness check, the seed, the deploy wizard and the Locust suite; the Raft store adds unit, chaos and linearizability tests (with Porcupine). Every push runs [`.github/workflows/checks.yml`](.github/workflows/checks.yml): Terraform format and validate, `go build`, `go vet` and `go test -race` for the whole module, Docker builds of the monitoring, admission-worker, smoke-test and load-generator images, a Prometheus config check, and the Locust suite's unit tests.

```bash
go test -race ./...                 # booking service, stores, check, seed, and the Raft store with its chaos and linearizability tests
(cd infra/setup && go test ./...)   # deploy wizard (its own Go module)
(cd locust && python3 -m unittest discover -s tests)   # Locust suite
```

## Repo layout

| Folder | What's there |
|---|---|
| `deliverables/` | The graded parts, numbered 1-5 |
| `src/` | Go booking service: API, slot-store interface, DynamoDB, PostgreSQL and in-memory stores, admission worker, seed, the correctness check |
| `raft/` | Raft slot store, its load generator, chaos tests, and E6-E15 scripts and results |
| `infra/` | Terraform, monitoring images, the `./setup.sh` wizard, fault injection |
| `locust/` | The shared load-test suite |
| `experiments/` | Per-experiment scripts, analysis and READMEs (E1-E5) |
| `results/` | Summary tables and figures per experiment (`results/e1` ... `results/e5`) |
| `docs/` | Proposal and team charter |

## How the project progressed

Every change went through a pull request into `main`; the full history is in the [commits](https://github.com/kmpat339/surge-proof-clinic-booking/commits/main) and [pull requests](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr).

| Date | What landed |
|---|---|
| Nov 21-23 | Repo, README and proposal; slot-store interface and the in-memory double-booking race test (#1); cache and waiting-room prototypes for E3/E4 (#2). Proposal and team charter submitted Nov 23. |
| Dec 10 | Booking API (#3), Dockerfile, `/metrics` and graceful shutdown (#4, #6), the whole AWS stack in Terraform with monitoring and the `./setup.sh` wizard (#5), DynamoDB store (#7) |
| Dec 11 | E2 hold modes, seed and smoke test (#8-#10), private monitoring, fault injection and the shared Locust suite (#11), table seeding (#12), deploy and smoke-test fixes (#13, #17), in-region load generator (#14, #15), Redis cache for E3 (#16), the correctness check (#18) |
| Dec 12 | Admission worker for the waiting room (#19), Raft store with experiments E6-E15 (#20, #21) |
| Dec 13 | E4 waiting-room runs (#22), E2 runs and results (#23), E1 and E5 runs and results (#24) |
| Dec 14 | E6 surge figure and the project-management write-up (#25), README and E1 figure for the report (#26, #27), detailed E2 report (#28), slides (#29), experiments report (#30), deliverables (#31) |

## Team

| Member | Built | Experiments | Pull requests |
|---|---|---|---|
| Khush Patel | Booking API, slot-store interface, DynamoDB store, holds, idempotency, the correctness check | E2 | [#1, #3, #7-#10, #17, #18, #23, #28, #29](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3Akmpat339) |
| Divyam Patel | Terraform infrastructure, `./setup.sh` wizard, Locust suite, in-region load generator, fault injection, dashboards | E1, E5 | [#4-#6, #11-#15, #19, #24, #26, #27, #31](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3ADivyam2701) |
| Milena Perez-Gerus | Redis cache, SQS waiting room and admission | E3, E4 | [#2, #16, #22, #30](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3Amimiperezg) |
| Nishit Chaudhary | Raft-replicated slot store, its load generator and chaos tests | E6-E15 | [#20, #21, #25](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3Anishit3) |
