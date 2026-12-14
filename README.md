# Surge-Proof Clinic Appointment Booking

A distributed clinic appointment booking service that stays up during a sign-up rush, never gives the same slot to two people, and doesn't reward the fastest connection.

CS6650 Building Scalable Distributed Systems (Northeastern, Fall 2026) final project, by Khush Patel, Milena Perez-Gerus, Nishit Chaudhary and Divyam Patel.

## Final submission

| # | Part | Where |
|---|---|---|
| 1 | Code | This repository ([`deliverables/1-code.md`](deliverables/1-code.md) lists every pull request and where each experiment's code is). Each member's work shows in the [commit history](https://github.com/kmpat339/surge-proof-clinic-booking/commits/main) and the [merged pull requests](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+is%3Amerged); who built what is under [Team](#team) and [How the project progressed](#how-the-project-progressed) |
| 2 | Project management | [`deliverables/2-project-management.pdf`](deliverables/2-project-management.pdf) |
| 3 | Experiments report | [`deliverables/3-experiments-report.pdf`](deliverables/3-experiments-report.pdf). The code for every experiment is in this repo: [Experiments](#experiments) links each one's scripts and results |
| 4 | Community engagement | [`deliverables/4-community-engagement.md`](deliverables/4-community-engagement.md): our Piazza post and the projects we compared with |
| 5 | Presentation slides | [`deliverables/5-presentation-slides.pdf`](deliverables/5-presentation-slides.pdf) |

Earlier documents: the [proposal](docs/proposal.pdf), the [full proposal and team charter (HW9)](docs/hw9-proposal-and-team-charter.pdf), and the [Raft store design and experiments](raft/docs/Raft%20store%20design%20and%20experiments.pdf) report (E6-E15).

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

- **Booking API** ([`src/api`](src/api)): list open slots, hold, confirm, release. Loosely follows HL7 FHIR Slot/Appointment; all patient data is synthetic.
- **Holds:** a picked slot is reserved for 5 minutes, one active hold per patient. On DynamoDB a hold is one conditional write ("set held, only if still open"), so two servers can never both win a slot.
- **Idempotency keys:** a retried request books only once.
- **Slot-store interface** ([`src/slotstore`](src/slotstore)) with three stores behind it: in-memory, DynamoDB, and our own [Raft store](raft/README.md), picked with `STORE_BACKEND`.
- **Cache:** Redis cache-aside for slot lists, with a configurable TTL.
- **Waiting room:** patients join an SQS queue and an admission worker lets them in at a fixed rate, in random order.
- **Infrastructure:** Terraform for everything (VPC, ALB, ECS, DynamoDB, Redis, SQS, Prometheus and Grafana, an in-region Locust task), driven by one wizard: `./setup.sh` ([infra/README.md](infra/README.md)).
- **Correctness check** ([`src/check`](src/check)): after every run it compares what each patient was told with the table and counts extra winners, double-bookings and lost bookings.

## Experiments

| # | Question | Result | Owner | Details |
|---|---|---|---|---|
| E1 | Scale-out: 1 → 2 → 4 → 8 servers | Spread traffic scaled 7.0× on 8 servers (87% efficient), one hot clinic 5.5× (69%). The 0.25 vCPU servers were the limit; DynamoDB never throttled. 0 double-bookings in 24 runs. | Divyam | [README](experiments/e1-aws/README.md), [results](results/e1) |
| E2 | Double-booking under contention | Only the conditional write kept every slot to one patient on 4 servers (0 extra winners in 27 runs); a per-server lock failed once there was more than one server. One hot slot tops out near 1,000 holds/s. | Khush | [README](experiments/e2/README.md), [results](results/e2) |
| E3 | Cache freshness | A 10 s TTL cut DynamoDB reads by 83 to 94% with few failed clicks; 60 s cut more but failed clicks rose to 9.4% in a rush. | Milena | [results](results/e3) |
| E4 | Flash crowd: autoscaling vs. waiting room | The waiting room made booking 4 to 70× faster for admitted patients, at the cost of a median 30 s wait and fewer bookings during the spike. | Milena | [results](results/e4) |
| E5 | Failure mid-rush | 0 lost or double-booked in 7 fault runs. A frozen server cut throughput 75% until the ALB noticed (43 s; 24 s with a 10 s health check); stopped servers and a Redis reboot cost under a minute and no failed bookings. | Divyam | [README](experiments/e5-aws/README.md), [results](results/e5) |
| E6 | DynamoDB vs. our Raft store | A 500 → 30,000 req/s surge on one hot clinic: Raft answered every request (p99 43 ms) while DynamoDB failed 97% and Aurora 96%. | Nishit | [Raft README](raft/README.md), [results](raft/results) |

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

Each experiment has a one-command script: `experiments/e1-aws/e1_all.sh`, `scripts/e2-run-all.sh`, `experiments/e5-aws/e5_all.sh`, `raft/scripts/e6/run-e6.sh`, and `raft/scripts/exp/remote-exp.sh` for E7-E15.

## Repo layout

| Folder | What's there |
|---|---|
| `src/` | Go booking service: API, slot-store interface, DynamoDB store, seed, the correctness check |
| `raft/` | Raft slot store, its load generator, chaos tests and E6-E15 scripts and results |
| `infra/` | Terraform, monitoring images, the `./setup.sh` wizard, fault injection |
| `locust/` | The shared load-test suite (step, spike, ramp shapes; spread and concentrated workloads) |
| `experiments/` | Per-experiment scripts, analysis and READMEs (E1-E5) |
| `results/` | Summary tables and figures per experiment (`results/e1` ... `results/e5`) |
| `docs/`, `deliverables/` | Proposal, team charter, final report and project management write-up |

## How the project progressed

Every change went through a pull request into `main`; the full history is in the [commits](https://github.com/kmpat339/surge-proof-clinic-booking/commits/main) and [pull requests](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr).

| Date | What landed |
|---|---|
| Nov 21-23 | Repo, README and proposal; slot-store interface and the in-memory double-booking race test (#1); cache and waiting-room prototypes for E3/E4 (#2). Proposal and team charter submitted Nov 23. |
| Dec 10 | Booking API (#3), Dockerfile, `/metrics` and graceful shutdown (#4, #6), the whole AWS stack in Terraform with monitoring and the `./setup.sh` wizard (#5), DynamoDB store (#7) |
| Dec 11 | E2 hold modes, seed and smoke test (#8-#10), private monitoring, fault injection and the shared Locust suite (#11), table seeding (#12), deploy and smoke-test fixes (#13, #17), in-region load generator (#14, #15), Redis cache for E3 (#16), the correctness check (#18) |
| Dec 12 | Admission worker for the waiting room (#19), Raft store with experiments E6-E15 (#20, #21) |
| Dec 13 | E4 waiting-room runs (#22), E2 runs and results (#23), E1 and E5 runs and results (#24), E6 surge figure and the project-management write-up (#25) |

## Team

| Member | Built | Experiments | Pull requests |
|---|---|---|---|
| Khush Patel | Booking API, slot-store interface, DynamoDB store, holds, idempotency, the correctness check | E2 | [#1, #3, #7-#10, #17, #18, #23](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3Akmpat339) |
| Divyam Patel | Terraform infrastructure, `./setup.sh` wizard, Locust suite, in-region load generator, fault injection, dashboards | E1, E5 | [#4-#6, #11-#15, #19](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3ADivyam2701) |
| Milena Perez-Gerus | Redis cache, SQS waiting room and admission | E3, E4 | [#2, #16, #22](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3Amimiperezg) |
| Nishit Chaudhary | Raft-replicated slot store, its load generator and chaos tests | E6-E15 | [#20, #21](https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+author%3Anishit3) |
