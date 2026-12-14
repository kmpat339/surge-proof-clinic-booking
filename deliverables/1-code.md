# 1. Code

**Repository:** https://github.com/kmpat339/surge-proof-clinic-booking (public)

- Project introduction, why we built it, results and how to run it: [README](../README.md)
- Commit history: https://github.com/kmpat339/surge-proof-clinic-booking/commits/main
- Merged pull requests: https://github.com/kmpat339/surge-proof-clinic-booking/pulls?q=is%3Apr+is%3Amerged
- Contributors: https://github.com/kmpat339/surge-proof-clinic-booking/graphs/contributors

A ZIP of the repository doesn't include the Git history, so the pull requests are listed below. Every change reached `main` through one of them.

## Pull requests by date

| Date | PR | Author | What it added |
|---|---|---|---|
| Nov 22 | #1 | Khush | Slot-store interface and the in-memory double-booking race test |
| Nov 23 | #2 | Milena | Cache and waiting-room prototypes (E3, E4) |
| Dec 10 | #3 | Khush | Booking API on the in-memory store |
| Dec 10 | #4, #6 | Divyam | Dockerfile, `/metrics` and graceful shutdown |
| Dec 10 | #5 | Divyam | AWS infrastructure in Terraform, monitoring, `./setup.sh` deploy wizard |
| Dec 10 | #7 | Khush | DynamoDB slot store |
| Dec 11 | #8, #9, #10 | Khush | E2 hold modes, seed script, smoke test, request log |
| Dec 11 | #11 | Divyam | Private monitoring, fault injection fix, shared Locust suite |
| Dec 11 | #12, #13 | Divyam | Table seeding, deploy verification fixes |
| Dec 11 | #14, #15 | Divyam | In-region Locust load generator |
| Dec 11 | #16 | Milena | Redis cache-aside for slot lists (E3) |
| Dec 11 | #17, #18 | Khush | Smoke-test fix; the correctness check script |
| Dec 12 | #19 | Divyam | Admission worker infrastructure for the waiting room (E4) |
| Dec 12 | #20, #21 | Nishit | Raft slot store and experiments E6-E15 |
| Dec 13 | #22 | Milena | Waiting room and its Locust tests (E4) |
| Dec 13 | #23 | Khush | E2 run-all script, AWS results and README |
| Dec 13 | #24 | Divyam | E1 and E5 run scripts, results and READMEs; project README |
| Dec 14 | #25 | Nishit | E6 surge figure, project-management write-up |
| Dec 14 | #26, #27 | Divyam | README final-submission section; E1 figure for the report |
| Dec 14 | #28 | Khush | Detailed E2 report and figures |

## Who built what

| Member | Built | Experiments | Merged PRs |
|---|---|---|---|
| Khush Patel | Booking API, slot-store interface, DynamoDB store, holds, idempotency, correctness check | E2 | #1, #3, #7-#10, #17, #18, #23, #28 |
| Divyam Patel | Terraform infrastructure, `./setup.sh` wizard, Locust suite, in-region load generator, fault injection, dashboards | E1, E5 | #4-#6, #11-#15, #19, #24, #26, #27 |
| Milena Perez-Gerus | Redis cache, SQS waiting room and admission | E3, E4 | #2, #16, #22 |
| Nishit Chaudhary | Raft-replicated slot store, its load generator and chaos tests | E6-E15 | #20, #21, #25 |

## Where the code for each experiment is

| Experiment | Code | Results |
|---|---|---|
| E1 Scale-out | [`experiments/e1-aws/`](../experiments/e1-aws) | [`results/e1/`](../results/e1) |
| E2 Double-booking | [`experiments/e2/`](../experiments/e2), [`scripts/e2-run-all.sh`](../scripts/e2-run-all.sh) | [`results/e2/`](../results/e2) |
| E3 Cache freshness | [`experiments/e3-aws/`](../experiments/e3-aws), [`experiments/e3-prototype/`](../experiments/e3-prototype) | [`results/e3/`](../results/e3) |
| E4 Flash crowd | [`experiments/e4-aws/`](../experiments/e4-aws), [`experiments/e4-prototype/`](../experiments/e4-prototype) | [`results/e4/`](../results/e4) |
| E5 Failure mid-rush | [`experiments/e5-aws/`](../experiments/e5-aws), [`infra/scripts/fault-inject.sh`](../infra/scripts/fault-inject.sh) | [`results/e5/`](../results/e5) |
| E6-E15 Raft store | [`raft/scripts/e6/`](../raft/scripts/e6), [`raft/scripts/exp/`](../raft/scripts/exp) | [`raft/results/`](../raft/results) |

Shared by every experiment: the load-test suite in [`locust/`](../locust), the infrastructure and `./setup.sh` wizard in [`infra/`](../infra), and the correctness check in [`src/check/`](../src/check).
