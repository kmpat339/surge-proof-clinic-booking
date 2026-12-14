# E2: Double-booking under contention (detailed report)

Owner: Khush Patel. Part of the CS6650 final project "Surge-Proof Clinic Appointment Booking".

This is the full version of the E2 section in the team's experiments report. That section gives the answer in half a page. This report keeps the same order (purpose, setup, results, analysis, limitations) and adds every table, all three tests, the evidence behind each claim, and what I would change. How to rerun E2 is in the [README](README.md).

## Contents

1. [Summary](#1-summary)
2. [Purpose and tradeoff](#2-purpose-and-tradeoff)
3. [What I built for E2](#3-what-i-built-for-e2)
4. [Setup](#4-setup)
5. [Results](#5-results)
6. [Analysis](#6-analysis)
7. [Expected vs. actual](#7-expected-vs-actual)
8. [How E2 connects to the rest of the project](#8-how-e2-connects-to-the-rest-of-the-project)
9. [Limitations](#9-limitations)
10. [What I would change](#10-what-i-would-change)
11. [Files](#11-files)

## 1. Summary

When many patients click the same appointment slot at the same moment, only one of them should get it. E2 compared three ways of reserving ("holding") a slot on the same AWS system. It measured which ones give each slot to exactly one patient, and what that costs.

Three terms are needed to read the summary. An **extra winner** is a patient told "you have the slot" while someone else already held it. A **double-booking** is two patients both told "booked" for one slot. An **idempotency key** is a random ID the client sends with each click, so a retried click is recognized and never books twice.

- **The conditional write is the only approach that was always correct.** It had 0 extra winners, 0 double-bookings and 0 lost bookings in all 27 of its rush runs. That covers 1 and 4 servers, and crowds of 200 and 1,000 patients.
- **Naive is wrong everywhere.** It had extra winners in all 24 of its 200-patient runs, and real double-bookings in 11 of them. Each double-booking also erased the first patient's booking.
- **A lock inside each server is correct only while there is one server.** It was perfect on 1 server (12 of 12 runs). On 4 servers it had extra winners in 10 of 12 runs and double-bookings in 6.
- **Correctness costs a write on every attempt.** On 4 servers the conditional write leveled off near 1,000 holds per second. DynamoDB refused (throttled) a median of 7 to 19% of attempts. The cap was the same with 1, 10 and 100 slots, so it is not a limit per slot. It matches DynamoDB's documented limit of about 1,000 writes per second per partition, and all slots of a clinic share one partition key.
- **A throttled write never happens, so it cannot double-book.** The patient gets an error and can retry safely with the same idempotency key.

## 2. Purpose and tradeoff

### The problem

When COVID vaccine eligibility opened in 2021, booking sites across the US crashed, and some gave the same appointment to more than one person. Our service must never do that, even when many servers handle requests at the same moment. E2 tests that promise at the exact moment it is hardest, when a crowd fights over the same few slots.

A booking happens in two steps.

- **Hold.** The patient picks a slot and it is reserved for them for 5 minutes.
- **Confirm.** The patient turns the hold into a booking.

The danger is in the hold. Two patients can both be told "you have the slot" if the system checks "is it open?" and writes "held" as two separate steps, and the other patient's write lands in between. This is a race condition, a bug where the result depends on the timing of two requests. The safe pattern is an atomic check-and-set, where the check and the write happen as one step that nothing can interrupt. The course calls the unsafe version check-then-act.

### The question

Which way of placing a hold gives each slot to exactly one patient, and what does that correctness cost in throughput and latency as the crowd grows and the number of slots shrinks?

### The tradeoff

The tradeoff is where the check lives.

- **A check inside one server** (a lock in the server's memory) is fast. But it only protects the requests that reach that server. The load balancer spreads patients over all servers, so a second server never sees the first server's lock.
- **A check inside the shared database** protects every server, because they all write to the same table. The price is a database write on every attempt, including the attempts that lose.

E2 measures both sides of that tradeoff, the correctness and the cost.

## 3. What I built for E2

E2 needed three things. The booking service had to run three hold approaches with everything else identical. Every run needed an independent judge. And 84 load tests had to run unattended. I built these pieces. Each was merged through a GitHub pull request (PR), listed by number.

| Piece | What it does | Where |
|---|---|---|
| Slot-store interface | The contract behind the booking API (`ListOpen`, `Hold`, `Confirm`, `Release`). The DynamoDB store, the Redis cache and the Raft store all implement it | [`src/slotstore/store.go`](../../src/slotstore/store.go), PR #1 |
| DynamoDB store | The real design. Every change is one conditional write. | [`src/slotstore/dynamostore/dynamo.go`](../../src/slotstore/dynamostore/dynamo.go), PR #7 |
| Hold modes | One setting, `HOLD_MODE`, swaps only the hold: `conditional`, `naive` or `lock` | [`e2modes.go`](../../src/slotstore/dynamostore/e2modes.go), [`holdmodes.go`](../../src/api/holdmodes.go), PR #8 |
| Booking API | Gin HTTP server with `/holds`, `/holds/confirm`, `/holds/release`, an `Idempotency-Key` header, Prometheus metrics and one JSON log line per request | [`src/api`](../../src/api), PRs #3, #9 |
| Seed | Wipes the table and writes exactly N open slots, so every run starts the same | [`src/seed`](../../src/seed), PRs #8, #10 |
| The check | Reads every patient's history line after a run and counts extra winners, double-bookings and lost bookings | [`src/check`](../../src/check), PR #18 |
| Run-all script | Deploys each approach, then loops seed, rush, check and save for every setting, and collects CloudWatch numbers | [`scripts/e2-run-all.sh`](../../scripts/e2-run-all.sh), PR #23 |
| Hold-only patients | An option in the team's Locust suite (Locust is a Python load-testing tool that simulates users), `SKIP_BROWSE=1`, so patients go straight to a hold without loading the slot list first | `locust/`, PR #23 |
| Analysis | Rush-only rates, the per-step table, and the figures | [`rush_rates.py`](rush_rates.py), [`step_steps.py`](step_steps.py), [`charts.py`](charts.py), [`report_charts.py`](report_charts.py) |

### The three approaches in code

All three use the same DynamoDB table. Only the hold differs. Confirm and Release are the real conditional writes in all three modes, which matters for the results (section 6.4).

**Conditional (the real design).** One `UpdateItem` call with a condition. DynamoDB runs the check and the write as one step on the item.

```go
UpdateExpression:    "SET #st = :held, held_by = :p, hold_until = :until, hold_key = :k",
ConditionExpression: "attribute_exists(clinic_id) AND (#st = :open OR (#st = :held AND hold_until < :now))",
```

If the condition fails, DynamoDB returns `ConditionalCheckFailedException`. Because the call sets `ReturnValuesOnConditionCheckFailure: ALL_OLD`, the error also carries the item as it was. The store then tells "someone else has it" (409) apart from "this is my own retry" (same patient and same idempotency key), which gets the original receipt back.

**Naive.** A strongly consistent read (`GetItem`), a check in Go, then a write with no condition. Between the read and the write, other requests can also read "open", and every one of them is told it won.

```go
// simplified: the real NaiveHold also returns every error
out := s.db.GetItem(...)                                   // step 1: read the slot (always the latest data)
free := st == "open" || (st == "held" && now.After(exp))   // step 2: decide in Go
s.db.UpdateItem(... no ConditionExpression ...)            // step 3: overwrite whatever is there
```

**Lock.** The naive read and write inside a Go mutex (a lock that lets one goroutine in at a time) per slot. The locks live in one server's memory, so two requests for the same slot take turns only if they reach the same server.

```go
l.Lock()
defer l.Unlock()   // released after both the read and the write
return dyn.NaiveHold(ctx, clinicID, slotID, patientID, idempotencyKey)
```

### How each approach fails, in two-patient timelines

The times below are made up to show the order of events.

**Naive, an extra winner.**

| Time | Patient A | Patient B | Slot in the table |
|---|---|---|---|
| 0 ms | reads the slot: open | | open |
| 1 ms | | reads the slot: open | open |
| 4 ms | writes "held by A", told "you have it" | | held by A |
| 5 ms | | writes "held by B" (no check), told "you have it" | held by B |
| 9 ms | confirms: refused, "hold expired" | | held by B |

Patient A was told "you have it" and then "hold expired". B keeps the slot, even though A asked first.

**Naive, a real double-booking and a lost booking.** B reads "open" before A writes, as above. But this time A writes and confirms before B's write lands. B's unchecked write then overwrites A's booking. B confirms too, and both are told "booked". The table shows only B, so A arrives for an appointment that no longer exists.

**Lock on 4 servers.** Patient A reaches server 1 and Patient B reaches server 2 at the same moment. Each server's lock is free, because each server has its own. Both read "open", both write, and the result is the naive race again.

**Conditional.** A and B send the same conditional write. DynamoDB applies writes to one item one at a time, so the first write succeeds and the second fails its condition (the slot is no longer open). B gets 409 "slot taken".

## 4. Setup

### 4.1 Shared setup for all three tests

**System.** Everything ran on AWS in region us-east-1, in AWS Academy Learner Lab (the course's limited AWS account). The team's Terraform scripts deployed it through `./setup.sh`.

- **Booking servers.** Our Go booking service on ECS Fargate (AWS's service that runs containers without managing machines), 0.25 vCPU and 512 MB per server, behind an Application Load Balancer (ALB). Autoscaling was off, so the server count stayed fixed at 1 or 4.
- **Database.** One DynamoDB table in on-demand mode (billed per request, with no capacity set in advance). The partition key is the clinic and the sort key is the slot. DynamoDB uses the partition key to decide which chunk of storage (partition) an item lives in. So on a fresh table, all slots of one clinic live in one partition. Under long, heavy load DynamoDB can split one key's items across more partitions, but our short runs on a freshly seeded table give it little chance to.
- **Load generator.** The team's Locust suite (Locust simulates users and records every request), run as a one-off Fargate task in the same region (2 vCPU, one Locust process per vCPU). It sends requests through the ALB like real patients.
- **Monitoring.** Prometheus scraped every server every 5 seconds (requests, latency, CPU and booking outcomes per server), and Grafana showed it. CloudWatch recorded DynamoDB writes, failed condition checks, throttles and ECS CPU per minute.

**One table, one clinic.** Every run seeded one clinic (`clinic-1`) with N open COVID-vaccine slots, and every patient went after that clinic. This is the 2021 worst case, a single popular clinic.

**How one run works.**

1. **Seed.** Wipe the table and write exactly N open slots.
2. **Wait for a fresh clock minute.** CloudWatch counts per minute, so each run gets its own minutes and its numbers belong to that run alone.
3. **Load test.** Locust runs inside AWS and writes a history log, one JSON line per operation with who asked, for which slot, the answer, and the start and end time.
4. **Check.** The check reads the history log and the table (before the next seed wipes it) and saves its result.
5. **Save.** One row goes into `results/e2/summary.csv`. After each group of runs, the CloudWatch numbers go into `metrics.csv`.

**What patients do.** Each patient goes straight to a hold on a random seeded slot (`SKIP_BROWSE=1`), with no think time. A patient who wins confirms the hold and then becomes a new patient. A patient who loses clicks again. So the requests are holds plus one confirm per winner. Every hold carries a new idempotency key. On a timeout or a 5xx error (a server-side failure), the client retries up to 3 times with the same key, after a backoff.

**Terms used in this report.**

- **Extra winner.** A patient told "you have the hold" while another patient's hold on the same slot was still active. Each slot should have exactly 1 winner, so anything above 0 is a correctness failure.
- **Double-booking.** Two patients both told "booked" for the same slot. Two people show up for one appointment.
- **Lost booking.** A patient told "booked" whose booking is no longer in the table, because another patient's write overwrote it.
- **Write unit.** DynamoDB's unit for one small write. A rejected conditional write still uses one.
- **Throttled.** DynamoDB refused a write because too many writes arrived for one partition. AWS documents the limit as about 1,000 write units per second per partition. The write never happens. Our server returns HTTP 500 and the client retries.
- **p50 / p95 / p99.** The latency that 50%, 95% or 99% of requests stayed under.

### 4.2 How the check counts, and why we trust it

The check ([`src/check/main.go`](../../src/check/main.go)) counts from what patients were told, never from the table alone. Naive overwrites hide every winner except the last one, so the table always looks like it has one owner.

- **Extra winners.** For each slot, it sorts the successful holds by time. A hold stays active until its patient releases it, until it expires, or forever once that patient confirms. A hold that started while a different patient's hold was still active is an extra winner. A patient who legally takes a slot after an expiry or a release is not counted.
- **Double-bookings.** Slots where two or more different patients got "booked".
- **Lost bookings.** Every confirmed booking is looked up in DynamoDB with a strongly consistent read. A patient told "booked" who is not the owner in the table is a lost booking.
- **Exit code.** 0 means no real failure, 1 means a double-booking or lost booking, 2 means the check itself could not run. The run-all script stops on 2, so a broken check never turns into a silent "0".

Several things tell us the counts are right.

- **Unit tests** cover each rule. They test naive-like and conditional-like runs, holds after a release or an expiry (not extra), overlapping holds (extra), retries counted once, double-bookings, lost bookings, and the parallel table lookups.
- **The race reproduces in small tests.** An in-memory test released 100 goroutines at one slot. The naive version (with a 1 ms pause between read and write, standing in for a database round trip) told 100 of 100 they won. The atomic version told 1. A DynamoDB Local test (`TestHoldRaceOneWinner`) shows the conditional write gives exactly 1 winner of 100.
- **The numbers agree with each other.**
  - Conditional's patients told "you have the hold" were exactly 1, 10 and 100 for 1, 10 and 100 slots, in every run.
  - For the conditional write, DynamoDB's own count of failed condition checks agreed with the rejected holds in the history log to within 0.2 to 12% (section 9 covers the gap).
  - Double-bookings equalled lost bookings in every run, as the timeline predicts.

### 4.3 Test 1: rush with 200 patients (the main test)

**Question.** Which approach is correct on 1 and 4 servers, and how does that change from 1 to 1,000 slots?

- **Crowd.** 200 patients arrive within about 0.2 seconds (Locust starts 1,000 per second) and keep clicking for 10 seconds. Then the crowd fades for 1 second.
- **Settings.** 3 approaches × 1 or 4 servers × 1, 10, 100 or 1,000 slots × 3 repeats = 72 runs.
- **Why these slot counts.** The same crowd on fewer slots means more patients per slot. 1 slot is 200 patients for one slot. 1,000 slots means most patients can win.
- **Reported.** The median of each number over the 3 repeats, and every run's value in the full tables.

### 4.4 Test 2: rush with 1,000 patients

**Question.** Does correctness still hold when the crowd is 5 times bigger?

- **Settings.** 3 approaches × 4 servers × 1 slot × 3 repeats = 9 runs. This is the hardest setting from Test 1 with a bigger crowd. 1,000 patients arrive within about 1 second, then the same 10 s rush.

### 4.5 Test 3: step tests

**Question.** How many holds per second can the conditional design take before it slows down or fails?

A step test adds patients in steps of one minute each and stops when p95 passes 500 ms or errors pass 1%. These are the same limits as the team's scale-out experiment (E1). The highest step that stayed inside both limits is the maximum sustainable load. All three step tests used the conditional write on 4 servers.

| Step test | Slots | Start | Added per minute |
|---|---|---|---|
| A | 1 | 10 patients | 10 |
| B | 1,000 | 10 patients | 10 |
| C (finer rerun of A) | 1 | 1 patient | 1 |

Test C exists because Test A stopped at its very first step, which showed only that 10 patients were already too many.

## 5. Results

The rush numbers below come from two sources, and they count different things.

- **"Holds/s in the rush" and rush latency** come from the history log, counting only holds that started during the 10 s rush. Each logical hold counts once, including its retries (`rush_rates.csv`). Locust's own average covers the whole run, including the 2 s before the crowd and the fade, so it is usually lower (median 18%).
- **"Throttled %"** is Locust's count of HTTP 500 answers divided by all HTTP hold attempts, retries included.

### 5.1 Rush, 200 patients: correctness

![E2 figure: extra winners per run, and holds per second on 4 servers](../../results/e2/figures/e2-figure.png)

*Figure 1. Left: extra winners per run. Only the conditional write stayed at 0 on 1 and 4 servers. Right: holds per second during the rush on 4 servers. The conditional write levels off near 1,000 holds/s and DynamoDB throttles part of it. Every point is the median of 3 runs.*

**Extra winners.** Median in bold, then the 3 runs.

| Approach | Servers | 1 slot | 10 slots | 100 slots | 1,000 slots |
|---|---|---|---|---|---|
| naive | 1 | **63** (29, 63, 65) | **103** (38, 146, 103) | **99** (77, 99, 115) | **21** (12, 21, 57) |
| lock | 1 | **0** (0, 0, 0) | **0** (0, 0, 0) | **0** (0, 0, 0) | **0** (0, 0, 0) |
| conditional | 1 | **0** (0, 0, 0) | **0** (0, 0, 0) | **0** (0, 0, 0) | **0** (0, 0, 0) |
| naive | 4 | **8** (11, 8, 1) | **37** (40, 21, 37) | **57** (76, 57, 46) | **25** (31, 24, 25) |
| lock | 4 | **0** (1, 0, 0) | **10** (13, 10, 9) | **42** (29, 52, 42) | **18** (18, 20, 15) |
| conditional | 4 | **0** (0, 0, 0) | **0** (0, 0, 0) | **0** (0, 0, 0) | **0** (0, 0, 0) |

How to read it. Naive, 1 server, 1 slot, 63 means 64 patients were told they had the slot when only one should have been. The check counts the earliest hold as the rightful one and the other 63 as extra.

**Real double-bookings.** Double-booked slots in each of the 3 runs. Lost bookings were exactly the same numbers in every run.

| Approach | Servers | 1 slot | 10 slots | 100 slots | 1,000 slots |
|---|---|---|---|---|---|
| naive | 1 | 1, 0, 0 | 0, 0, 0 | 1, 1, 1 | 0, 0, 0 |
| lock | 1 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |
| conditional | 1 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |
| naive | 4 | 0, 0, 0 | 2, 3, 1 | 10, 6, 6 | 0, 0, 2 |
| lock | 4 | 0, 0, 0 | 0, 0, 0 | 3, 9, 8 | 2, 3, 2 |
| conditional | 4 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |

**Patients told "you have the hold".** Median in bold, then the 3 runs. A correct approach gives exactly one per slot (at 1,000 slots, not every slot gets clicked in 10 s).

| Approach | Servers | 1 slot | 10 slots | 100 slots | 1,000 slots |
|---|---|---|---|---|---|
| naive | 1 | **64** (30, 64, 66) | **113** (48, 156, 113) | **199** (177, 199, 215) | **781** (745, 781, 880) |
| lock | 1 | **1** (1, 1, 1) | **10** (10, 10, 10) | **100** (100, 100, 100) | **740** (745, 740, 736) |
| conditional | 1 | **1** (1, 1, 1) | **10** (10, 10, 10) | **100** (100, 100, 100) | **792** (762, 792, 894) |
| naive | 4 | **9** (12, 9, 2) | **47** (50, 31, 47) | **157** (176, 157, 146) | **884** (884, 880, 886) |
| lock | 4 | **1** (2, 1, 1) | **20** (23, 20, 19) | **142** (129, 152, 142) | **867** (867, 985, 866) |
| conditional | 4 | **1** (1, 1, 1) | **10** (10, 10, 10) | **100** (100, 100, 100) | **882** (963, 869, 882) |

**In short.**

- **Conditional** was correct in all 24 runs.
- **Naive** had extra winners in 24 of 24 runs and real double-bookings in 11 (4 of 12 on 1 server, 7 of 12 on 4 servers). 1 to 10 slots were double-booked in each affected run.
- **Lock** was correct in 12 of 12 runs on 1 server. On 4 servers it had extra winners in 10 of 12 runs and double-bookings in 6 (all at 100 and 1,000 slots).

### 5.2 Rush, 200 patients: cost

Median of 3 runs. Throttled % shows the median, then the range of the 3 runs. DynamoDB writes/s is the run's write units divided by the rush length (about 10 s). Peak server CPU is the highest 15-second CPU reading of each server during the run, as a share of its 0.25 vCPU, median over servers and runs.

| Approach | Servers | Slots | Holds/s in the rush | Rush p50 (ms) | Rush p95 (ms) | Throttled % | DynamoDB writes/s | Write throttles | Peak server CPU |
|---|---|---|---|---|---|---|---|---|---|
| naive | 1 | 1 | 304 | 483 | 1,505 | 0 | 13 | 0 | 90% |
| naive | 1 | 10 | 292 | 494 | 1,895 | 0 | 23 | 0 | 82% |
| naive | 1 | 100 | 281 | 456 | 2,436 | 0 | 40 | 0 | 87% |
| naive | 1 | 1,000 | 127 | 520 | 3,480 | 0 | 153 | 0 | 77% |
| lock | 1 | 1 | 267 | 714 | 854 | 0 | 0 | 0 | 82% |
| lock | 1 | 10 | 457 | 399 | 887 | 0 | 2 | 0 | 80% |
| lock | 1 | 100 | 363 | 382 | 1,347 | 0 | 20 | 0 | 80% |
| lock | 1 | 1,000 | 126 | 546 | 3,283 | 0 | 146 | 0 | 78% |
| conditional | 1 | 1 | 296 | 504 | 1,790 | 0 | 311 | 0 | 88% |
| conditional | 1 | 10 | 272 | 581 | 1,708 | 0 | 291 | 0 | 84% |
| conditional | 1 | 100 | 267 | 577 | 1,405 | 0 | 291 | 0 | 94% |
| conditional | 1 | 1,000 | 151 | 531 | 2,146 | 0 | 245 | 0 | 78% |
| naive | 4 | 1 | 1,240 | 48 | 662 | 0 | 2 | 0 | 69% |
| naive | 4 | 10 | 1,258 | 49 | 720 | 0 | 9 | 0 | 76% |
| naive | 4 | 100 | 1,312 | 66 | 490 | 0 | 31 | 0 | 75% |
| naive | 4 | 1,000 | 188 | 496 | 978 | 0 | 175 | 0 | 25% |
| lock | 4 | 1 | 1,105 | 8 | 715 | 0 | 0 | 0 | 71% |
| lock | 4 | 10 | 1,805 | 85 | 305 | 0 | 4 | 0 | 85% |
| lock | 4 | 100 | 1,764 | 70 | 253 | 0 | 28 | 0 | 76% |
| lock | 4 | 1,000 | 186 | 494 | 1,022 | 0 | 172 | 0 | 25% |
| conditional | 4 | 1 | 1,045 | 64 | 766 | 18.9 (0.7 to 25.6) | 1,046 | 2,836 | 78% |
| conditional | 4 | 10 | 1,017 | 66 | 770 | 6.6 (1.2 to 17.6) | 1,021 | 707 | 75% |
| conditional | 4 | 100 | 1,044 | 80 | 520 | 16.9 (8.7 to 19.5) | 1,059 | 2,167 | 84% |
| conditional | 4 | 1,000 | 190 | 456 | 837 | 0 | 288 | 0 | 23% |

![E2 Figure 2: DynamoDB writes per second during the rush](../../results/e2/figures/e2-writes.png)

*Figure 2. DynamoDB writes per second during the rush. On 4 servers the conditional write sits at the partition limit (about 1,000 writes/s) at 1, 10 and 100 slots, and DynamoDB throttles the rest. On 1 server it stays under the limit, because the 0.25 vCPU server is the bottleneck. Naive and lock reject with a read, so they hardly write at all until most patients win (1,000 slots).*

**What the cost numbers show.**

- **On 1 server, the single 0.25 vCPU server is the bottleneck.** Peak CPU was 77 to 94%. Naive and conditional ran at about 270 to 300 holds/s with p50 around 0.5 s at 1 to 100 slots. Lock was faster at 10 and 100 slots (457 and 363) and slower at 1 slot (section 6.3). Requests wait in line on the server.
- **On 4 servers, naive and lock go faster than conditional** (about 1,250 and up to 1,800 holds/s, against about 1,000), but they are wrong.
- **Only the conditional write is throttled.** Naive and lock had 0 write throttles in all 48 of their runs. Conditional on 4 servers was throttled in all 9 runs at 1 to 100 slots.
- **Almost every conditional write is a rejection.** In those 9 runs, DynamoDB's count of failed condition checks was 98 to 100% of all write units. A rejected attempt still costs a full write.
- **The throttled share varies a lot between repeats** (0.7% to 25.6% at 1 slot). The write rate itself is steady (981 to 1,064 per second), so the variation is in how far past the limit each run was pushed, not in the limit.

### 5.3 Rush, 1,000 patients

4 servers, 1 slot, every run shown.

| Approach | Run | Told "you have the hold" | Extra winners | Double-booked | Holds/s in the rush | Rush p50 (ms) | Rush p95 (ms) | Throttled % | Write throttles |
|---|---|---|---|---|---|---|---|---|---|
| naive | 1 | 6 | 5 | 0 | 940 | 394 | 2,314 | 0.0 | 0 |
| naive | 2 | 8 | 7 | 0 | 880 | 494 | 3,531 | 0.0 | 0 |
| naive | 3 | 20 | 19 | 0 | 934 | 518 | 2,939 | 0.0 | 0 |
| lock | 1 | 2 | 1 | 0 | 1,155 | 412 | 2,560 | 0.0 | 0 |
| lock | 2 | 1 | 0 | 0 | 1,167 | 552 | 2,151 | 0.0 | 0 |
| lock | 3 | 1 | 0 | 0 | 1,170 | 370 | 2,796 | 0.0 | 0 |
| conditional | 1 | 1 | 0 | 0 | 879 | 291 | 3,213 | 0.3 | 305 |
| conditional | 2 | 1 | 0 | 0 | 811 | 522 | 3,225 | 8.0 | 826 |
| conditional | 3 | 1 | 0 | 0 | 906 | 543 | 2,244 | 6.3 | 611 |

**Compared with 200 patients** (same setting, medians).

| Approach | Patients | Holds/s in the rush | Rush p50 (ms) | Rush p95 (ms) | Peak server CPU |
|---|---|---|---|---|---|
| naive | 200 | 1,240 | 48 | 662 | 69% |
| naive | 1,000 | 934 | 494 | 2,939 | 69% |
| lock | 200 | 1,105 | 8 | 715 | 71% |
| lock | 1,000 | 1,167 | 412 | 2,560 | 85% |
| conditional | 200 | 1,045 | 64 | 766 | 78% |
| conditional | 1,000 | 879 | 522 | 3,213 | 74% |

**What it shows.**

- **Conditional stayed correct with 5 times the crowd.** 1 winner, 0 extra winners, 0 double-bookings in all 3 runs.
- **Naive still double-held** (5, 7 and 19 extra winners). Lock on 4 servers had 1 extra winner in 1 of 3 runs.
- **No run had a real double-booking.** The likely reason is that with 1 slot the first winner confirms within milliseconds, and after that naive's read sees "booked" and refuses.
- **Latency rose 8 to 50 times** (p50 from 8 to 64 ms up to 412 to 522 ms). Throughput stayed about the same, so this is queueing. With no think time, each patient's next click waits for its last answer, so the average wait is roughly patients ÷ throughput (Little's law). That gives about 200 ÷ 1,045 ≈ 0.19 s with 200 patients and 1,000 ÷ 879 ≈ 1.1 s with 1,000. Much of the queue was inside the servers. Their own median hold time rose from 5 to 162 ms with 200 patients to 153 to 604 ms with 1,000 (Prometheus).
- **Conditional was throttled less than with 200 patients** (0.3 to 8%). The likely reason is that fewer holds per second reached DynamoDB (about 880 against about 1,045).

### 5.4 Step tests

![E2 Figure 3: step test on one slot](../../results/e2/figures/e2-step.png)

*Figure 3. Step test C: conditional writes on one slot, 4 servers, one more patient every minute. Throughput rises about 190 per patient up to 5 patients, then stays flat near 1,000 requests per second. p95 stays under 40 ms. Errors pass 1% at 10 patients, which ends the test.*

**Test C, 1 slot, +1 patient a minute** (from `step-steps.csv`). Requests are about 99% holds.

| Patients | Requests/s | Errors % | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|---|
| 1 | 190 | 0 | 4 | 5 | 7 |
| 2 | 400 | 0 | 4 | 6 | 12 |
| 3 | 565 | 0 | 4 | 6 | 12 |
| 4 | 773 | 0 | 4 | 7 | 14 |
| 5 | 959 | 0 | 4 | 7 | 20 |
| 6 | 1,005 | 0 | 4 | 11 | 31 |
| 7 | 1,001 | 0.02 | 4 | 18 | 44 |
| 8 | 1,015 | 0.99 | 4 | 9 | 35 |
| 9 | 957 | 0 | 4 | 39 | 60 |
| 10 | 1,020 | 1.59 | 4 | 11 | 37 |

- **One patient with no think time sends about 190 holds per second,** because each hold takes about 5 ms end to end inside the region (p50 4 ms).
- **From 6 patients on, throughput stops rising at about 1,000 requests per second.** More patients add attempts but no throughput. Errors appear at 7 patients (0.02%), reach 0.99% at 8, drop to 0% at 9, and pass 1% at 10.
- **The best step inside both limits was 8 patients at 1,015 requests/s** with 0.99% errors.
- **The servers were also close to full.** CloudWatch's busiest minute shows a server at 99% CPU (`metrics.csv`). So the limit is DynamoDB's, but the servers had little room left too.
- **CloudWatch recorded 3,538 write throttles in this test.** Every error Locust saw was an HTTP 500. Section 9 explains why we read these 500s as throttles.

**Test A, 1 slot, +10 patients a minute.** It stopped at its first step. With 10 patients it ran at 1,018 requests/s with 1.84% errors. This agrees with Test C. Ten patients are already past the limit.

**Test B, 1,000 slots, +10 patients a minute.** All 19 steps from `step-steps.csv`.

| Patients | Requests/s | p50 (ms) | p95 (ms) |
|---|---|---|---|
| 10 | 336 | 18 | 26 |
| 20 | 338 | 42 | 54 |
| 30 | 336 | 65 | 84 |
| 40 | 324 | 87 | 110 |
| 50 | 334 | 110 | 140 |
| 60 | 333 | 130 | 170 |
| 70 | 336 | 150 | 200 |
| 80 | 342 | 170 | 230 |
| 90 | 341 | 170 | 260 |
| 100 | 335 | 200 | 280 |
| 110 | 524 | 130 | 250 |
| 120 | 332 | 220 | 290 |
| 130 | 332 | 220 | 290 |
| 140 | 334 | 220 | 290 |
| 150 | 339 | 270 | 420 |
| 160 | 335 | 300 | 440 |
| 170 | 337 | 280 | 460 |
| 180 | 336 | 300 | 500 |
| 190 | 336 | 310 | 530 |

- **Throughput was flat at about 335 requests/s from 10 to 190 patients,** with 0 errors. Latency grew in step with the number of patients. That is what a fixed ceiling looks like. More patients only wait longer in line.
- **`step.csv` reports 110 patients and 524 requests/s as the maximum.** That comes from one outlier step. Every other step was 324 to 342. The honest reading is about 335 requests/s.
- **The ceiling was not in the booking servers.** Grafana's server-side p95 stayed around 5 ms through this test while Locust saw up to 530 ms. Both Locust processes warned "CPU usage above 90%" in the first minute, with only 10 patients. Section 6.5 explains why this test measured the load generator.

### 5.5 CPU and Grafana evidence

The Grafana screenshots are in [`results/e2/grafana/`](../../results/e2/grafana/), one folder per group of runs.

![Requests per second per server, lock on 4 servers](../../results/e2/grafana/e2-lock-4srv/e2-lock-4srv-b.png)

*Lock on 4 servers, requests per second per server. Each peak is one run. All 4 servers got the same load, so the lock failures are real races between servers, not one server doing all the work. Grafana averages over a longer window than the 10 s rush, so its peaks (about 180 requests/s per server) look lower than the rush rates in the tables.*

![Latency on 1 server, lock](../../results/e2/grafana/e2-lock-1srv/e2-lock-1srv-a.png)

*Lock on 1 server, server-side latency. The first three peaks are the 1-slot runs. The server-side p50 is about 0.75 s and p99 about 1 s. That is time spent inside the server waiting for the slot's lock, which matches the 714 ms p50 Locust saw (section 6.3).*

![CPU per server, conditional on 4 servers](../../results/e2/grafana/e2-cond-4srv/e2-cond-4srv-c.png)

*Conditional on 4 servers, CPU per server in cores (a 0.25 vCPU server nominally tops out at 0.25). Grafana averages over a longer window than the 10 s rush, so its peaks (about 0.1) look lower than the 15-second readings in the table in section 5.2 (75 to 84%).*

![Booking outcomes, conditional on 4 servers](../../results/e2/grafana/e2-cond-4srv/e2-cond-4srv-d.png)

*Conditional on 4 servers, booking operations per second by outcome. Almost everything is "slot taken" (rejected holds). The "error" line (throttled holds) appears in every run at 1 to 100 slots and its height changes from run to run, matching the 0.7% to 25.6% spread in the tables.*

## 6. Analysis

### 6.1 The check must live where all servers meet

The lock results show the course's check-then-act rule across machines. The check and the write that depends on it must be one step. A mutex makes them one step only for requests on the same server. Once the load balancer spreads patients over 4 servers, the only place every request passes through is the database. So the check has to live there, which is what the conditional write does.

### 6.2 Why only the conditional write is throttled, and why the limit is per partition

**Every conditional attempt is a write.** A losing patient still sends an `UpdateItem`, and DynamoDB charges one write unit for the failed condition. Naive and lock reject with a cheap read (`GetItem`) and write only when the slot looks free. In the 200-patient, 1-slot runs on 4 servers, naive and lock used 2 to 24 write units per run, while conditional used about 9,800 to 10,700.

**The limit is not per slot.** If it were, spreading the crowd over 10 or 100 slots would have removed the throttling. It did not. Conditional on 4 servers wrote about 1,020 to 1,060 per second and was throttled at 1, 10 and 100 slots alike (Figure 2). At 100 slots each slot got only about 10 writes per second, far below any per-slot limit.

**It matches DynamoDB's per-partition limit.** AWS documents about 1,000 write units per second per partition, and every slot in E2 shares the partition key `clinic-1`. E2 never changed the partition key, so this explanation comes from AWS's documentation plus the data above, not from a direct test. With a single slot, the item and the partition are the same thing, which is why the team's experiments report first called it a per-item limit.

**Why 1 server never hit it.** One 0.25 vCPU server reached only about 300 holds/s before its CPU ran out. It took 4 servers to push past 1,000 writes per second.

**Throttling is safe.** A throttled write never reaches the table. If a first attempt did succeed and only its answer was lost, the retry with the same idempotency key gets the original receipt back instead of a second hold.

**Almost all of the work is saying no.** In a 1-slot rush on 4 servers, about 10,000 holds were placed and 1 won. That is 99.99% of the database's write capacity spent on rejections. This is the strongest argument for keeping the crowd away from the store (section 8).

### 6.3 The lock makes requests on one server take turns

With 1 slot, the lock lets one request at a time through each server. Each request holds the lock for one DynamoDB read.

- **1 server, 1 slot.** 267 holds/s. That is one request about every 3.7 ms, in line with the 1.9 to 4.1 ms per DynamoDB operation the team measured in its baseline (proposal §6).
- **4 servers, 1 slot.** 1,105 holds/s, which is 276 per server. That is the same rate, once per server.
- **Server-side latency.** With 200 patients in line on 1 server, Little's law predicts a wait of about 200 ÷ 267 ≈ 0.75 s. The server's measured median was 727 to 744 ms (Prometheus).

So the lock turns one hot slot into a line on each server, and its throughput is set mostly by the database read time. Two simplifications apply. A Go mutex does not serve waiters strictly first come, first served, so on 4 servers the median was low (8 ms) while some requests waited much longer. And CPU was not idle (82% on 1 server), since handing the lock over also takes scheduling time. With 10 slots the lock is faster (457 holds/s on 1 server, about 1,800 on 4) because there are 10 locks, so up to 10 requests per server proceed at once.

### 6.4 Smaller findings that the tables show

- **The real Confirm stopped most double holds from becoming double-bookings.** In every mode, Confirm is still the real conditional write ("only if held by this patient"). A patient whose hold was overwritten got "you have the hold" and then "hold expired" at confirm. Often that was the first winner, as in the timeline in section 3. In every naive and lock run, extra winners equaled refused confirms plus double-booked slots, apart from a few holds still unconfirmed when a 1,000-slot run ended. For example, the naive 1-server, 1-slot run with 63 extra winners had 63 refused confirms and 1 booking. A real double-booking needs one specific order (section 3). B reads before A writes, A writes and confirms, and only then does B's write land. That is why double-bookings are much rarer than extra winners.
- **Every double-booking is also a lost booking.** The second patient's write overwrites the first patient's booking. So the two counts were equal in every run.
- **Naive double-held less on 4 servers than on 1 at 1 slot** (median 8 against 63). My likely explanation, not measured, is that the single overloaded server queued requests (p50 about 480 ms against 48 ms on 4 servers). That stretched the gap between each read and its write, so more reads saw "open" before the first write landed.
- **The lock on 4 servers rarely failed at 1 slot** (1 extra winner in 1 of 3 runs) but clearly failed at 10 to 1,000 slots. With one slot, the race lasts only until the first winner writes, a few milliseconds at the start of the rush. With more slots, new races start all through the rush.
- **Extra winners peak at 10 to 100 slots, not at 1.** With 1 slot there is one race. With more slots there are many races, and each slot still gets many clicks. At 1,000 slots most clicks find a free slot, so fewer patients race for the same one.

### 6.5 The drop at 1,000 slots

At 1,000 slots, holds/s fell to about 125 to 190 for every approach. The reasons differ for 1 and 4 servers.

**First, holds/s leaves out confirms.** At 1,000 slots most patients win, and every winner confirms. The runs had 691 to 960 confirms each, roughly 30% of all requests. So part of the drop is real work that the holds/s column does not count.

**On 1 server, the server was still the limit.** Peak CPU was 77 to 78%, and the server handled 149 to 294 requests per second in total, close to its rate at 1 slot (180 to 308). Holds/s fell mostly because confirms took a share of the same capacity.

**On 4 servers, the limit was most likely the load generator.**

- **The servers had room.** Peak CPU was 23 to 25%, and their own median hold time was 4 to 8 ms. Locust saw medians of 456 to 496 ms.
- **DynamoDB had room.** 0 throttles and about 170 to 290 writes per second.
- **4 servers were only about 1.5 times faster than 1** (about 190 against about 130 holds/s), with 4 times the servers.
- **The total matches step test B.** The 4 servers handled about 225 to 366 requests per second in total, close to step B's flat ~335 at 1,000 slots.
- **The load generator does more work per hold at 1,000 slots.** With `SKIP_BROWSE=1`, Locust builds the full list of seeded slot IDs before every hold, to pick one at random. On a laptop that costs about 1.5 ms per hold at 1,000 slots, against 0.16 ms at 100 slots and 0.002 ms at 1 slot. On its own that would cap 2 Locust processes near 1,250 holds per second. Explaining ~335 needs each hold to cost about 3 to 4 times more on the Fargate load generator, together with Locust's own per-request work. That part is an estimate.
- **Step test B logged Locust's CPU warning.** Both Locust processes warned "CPU usage above 90%" in the first minute, with only 10 patients.
- **E1 ran Locust on 4 vCPU** "so the load generator was never the limit". E2 used 2 vCPU.

No rush run logged Locust's CPU warning, so for the rushes this is strong evidence, not proof. Either way, the 4-server throughput at 1,000 slots describes the test setup, not the booking system. The correctness results are unaffected, because the check reads what every patient was told, however fast they were sent.

## 7. Expected vs. actual

The plan for E2 is in the HW9 proposal and team charter (§5.4 for the method, §6 for the expected results). Its prediction table says "double-books". In the proposal's E2 measures, a double-booking means "patients told 'you got it' for a slot, minus one", which is what this report calls an extra winner. The table below shows both counts.

| Approach | Predicted, 1 server | Actual, 1 server | Predicted, 4 servers | Actual, 4 servers |
|---|---|---|---|---|
| naive | double-books | extra winners in 12 of 12 runs, double-bookings in 4 | double-books | extra winners in 12 of 12 runs, double-bookings in 7 |
| lock | 0 double-bookings | 0 in 12 of 12 runs | double-books | extra winners in 10 of 12 runs, double-bookings in 6 |
| conditional | 0 double-bookings | 0 in 12 of 12 runs | 0 double-bookings | 0 in 12 of 12 runs, plus 3 runs with 1,000 patients |

**The correctness predictions all held.** The one surprise was how rarely the lock failed at 1 slot on 4 servers (section 6.4).

**The throughput prediction was half right.** The proposal said "As contention grows from 1,000 slots to 1 slot, we expect the conditional write's throughput to drop and its rejections to climb, as all writes pile onto one DynamoDB item."

- **Rejections did climb.** At 1 slot, about 99.99% of attempts were rejected.
- **Throughput did not drop from 100 slots to 1.** It was flat near 1,000 holds/s at 1, 10 and 100 slots. That fits a limit for the whole clinic's partition, not for one item. The proposal's own source on partitions gave the right number (about 1,000 writes per second per partition). The mistake was applying it to an item.
- **From 1,000 slots to 100, throughput rose** (about 190 to 1,044 holds/s on 4 servers). The 1,000-slot point was limited by the load generator (section 6.5), so this part of the prediction was not really tested.

**The worst case in the proposal happened as described.** "All but one request per slot is rejected, every write hits one DynamoDB item, and patients retrying after timeouts add even more load." The only correction is partition instead of item. Retries did add load. Throttled holds were retried with the same key, and each retry was another write.

**What changed from the plan, and why.**

| Planned | What we did | Why |
|---|---|---|
| A spike of about 1,000 patients within about 10 s | 200 patients within about 0.2 s, plus a separate 1,000-patient rush | A near-instant crowd creates the most simultaneous clicks, which is what E2 is about. The 1,000-patient rush still tests a bigger crowd. |
| Second item kind, a dose counter ("if time") | Not built | Cut with the team to finish the core experiments. Slots alone answer E2's question. |
| One active hold per patient (a DynamoDB transaction) | Cut from the DynamoDB store | Not needed for E2's question. The interface keeps `ErrPatientHasHold`. Nishit's Raft store enforces it, the DynamoDB store does not. |
| Idempotency results stored as separate records | The idempotency key is stored on the slot item itself | A retry is recognized from the slot it was for. That means no second table and no transaction, and a retry can never extend a hold. |
| Report the median run | Report the median of each number, and every run in the full tables | The "median run" differs per metric. Showing every run hides nothing. |
| Hold requests only | Holds plus one confirm per winner | Confirming makes a slot truly taken, which the double-booking and lost-booking counts need. It also means confirms take about 30% of requests at 1,000 slots (section 6.5). |
| A step test that finds the maximum holds/s | Found it for 1 slot (about 1,000 per second). Not for 1,000 slots. | Step B was limited by the load generator at about 335 requests per second. |

## 8. How E2 connects to the rest of the project

The booking API, the Redis cache and the Raft store all sit behind the slot-store interface from section 3, and the waiting room guards the same hold endpoint. So E2's findings carry over.

- **E1 (scale-out, Divyam).** E1 used the conditional write under a normal booking mix and found 0 double-bookings and 0 throttles in all 24 runs. Its servers reached 90 to 100% CPU first, and most of its requests were slot-list reads, so its writes on one clinic most likely stayed under the partition limit. E1 did not record writes per second, so that last part is an estimate. E2 shows what happens once writes do reach the limit.
- **E3 (cache, Milena).** The cache cuts reads of the slot list. It does not cut holds. A stale list sends patients to slots that are already taken, and with the conditional write each of those failed clicks is still a write. A short cache lifetime keeps that cost low.
- **E4 (waiting room, Milena).** In E4 the waiting room admitted 20 patients per second (E4 section of the team's experiments report). Admitted patients still click more than once, so this is not the hold rate. But it keeps the crowd reaching the store far smaller, most likely well below the 1,000 writes per second where E2 saw throttling. That is an inference, not measured in E2.
- **E5 (failures, Divyam).** E5 used the same check after killing servers mid-rush. Clients retry with the same idempotency key, and the same rule that makes E2's throttled retries safe makes E5's retries safe.
- **E6 and E7 (Raft store, Nishit).** Raft is a protocol that lets a small group of servers agree on one ordered log, so Nishit's store stays correct if one server fails. His tests of DynamoDB hit the same wall, about 1,000 writes per second on one clinic. In his 30,000 requests/s surge, DynamoDB failed 97% of requests. His Raft store answers losing requests from memory without writing anything, which removes exactly the cost E2 measured. His E7 also tried a read before the conditional write. It helped only when nearly everyone loses.

## 9. Limitations

- **One clinic, so one partition.** Every run put all slots under `clinic-1`. This measures the hot-clinic worst case, not load spread over many clinics.
- **Small servers.** The 0.25 vCPU servers ran at 70 to 95% CPU in most rushes. Latency includes time waiting in line on the servers. On 1 server, the server was the bottleneck for every approach.
- **The load generator most likely limited the 4-server runs at 1,000 slots** (section 6.5). Those throughput numbers describe the test setup. The correctness results do not depend on it.
- **DynamoDB saw a few more failed checks than the history log.** For the conditional write, DynamoDB's count of failed condition checks was higher than the rejected holds in the history log. The gap was 0.2 to 0.5% on 4 servers with 200 patients, 2 to 7% on 1 server, and 4 to 12% with 1,000 patients. One hypothesis is that requests still in flight when Locust stopped were never recorded, but that does not explain why the gap differs so much between settings. It affects only the rate numbers, never who won.
- **CloudWatch counts per minute.** A 10-second rush is averaged into a whole minute, so CloudWatch CPU numbers understate the rush. The CPU table uses the 5-second Prometheus data instead. The writes-per-second numbers also include the few writes from confirms and the 1-second fade, so they slightly overstate the rush itself.
- **The errors are inferred to be throttles.** Every Locust failure in every run was an HTTP 500, and 500s happened only in runs where CloudWatch recorded write throttles. In 8 of the 9 throttled 200-patient runs the two counts matched almost 1 to 1 (for example 3,662 and 3,662, or 707 and 703). The server's error text was not saved with the results, so this is strong evidence, not proof. In one 200-patient run and in the 1,000-patient runs CloudWatch counted more throttles than 500s (up to 305 against 29). We did not find out why.
- **Three repeats per setting.** Enough to see the pattern, but the throttled share varied a lot between repeats (0.7% to 25.6%).
- **Learner Lab.** One account, one region, and a freshly seeded on-demand table each time. DynamoDB can split a hot partition after long heavy use. Nishit saw about 2,000 decisions per second on a table that had been under load for hours. Our short runs did not get that, which is the realistic case for a sudden vaccine release.

## 10. What I would change

- **Read before the conditional write for hot slots.** Read the slot first, and send the conditional write only if it looks open. The conditional write still decides the winner, so correctness stays the same, but losers cost a read instead of a write. Naive and lock show the write saving. They wrote almost nothing on 1 slot. The cost is an extra read for every winner, and a partition also has a read limit (about 3,000 per second). Nishit's E7 found it helps only when nearly everyone loses.
- **Spread a hot clinic over more partitions.** For example, add a suffix to the partition key per group of slots, so one popular clinic is spread over several partitions. Listing a clinic's slots would then need one query per group.
- **Keep the crowd off the store.** The waiting room (E4) limits how many attempts reach the database. That treats the cause directly.
- **For a truly hot clinic, use a store built for it.** Nishit's Raft store answers losing requests from memory, so rejections cost nothing (E6).
- **Better measurement.** Use a larger load generator (4 vCPU, like E1) and pick slot IDs once instead of per hold. Save the server's error text with each run. Add more repeats for the throttled share. Run with more clinics to measure the spread case.

## 11. Files

| File | What it holds |
|---|---|
| [`results/e2/summary.csv`](../../results/e2/summary.csv) | one row per rush run (81): approach, servers, slots, repeat, patients, the check's counts, Locust's numbers, the run window |
| [`results/e2/rush_rates.csv`](../../results/e2/rush_rates.csv) | holds/s and p50/p95/p99 during the rush only |
| [`results/e2/metrics.csv`](../../results/e2/metrics.csv) | CloudWatch per run: failed condition checks, write units, write throttles, ECS CPU |
| [`results/e2/step.csv`](../../results/e2/step.csv), [`step-fine.csv`](../../results/e2/step-fine.csv) | the best step of each step test |
| [`results/e2/step-steps.csv`](../../results/e2/step-steps.csv) | every step of all three step tests |
| [`results/e2/prometheus/`](../../results/e2/prometheus/) | the session's Prometheus data at 5-second resolution |
| [`results/e2/grafana/`](../../results/e2/grafana/) | dashboard screenshots per group of runs |
| [`results/e2/figures/`](../../results/e2/figures/) | Figures 1 to 3 |

The runs took place on 2026-12-12 and 2026-12-13 (UTC). The run folders with every history log are kept on the laptop that ran E2 (`results/local/`, not in git, because they are large).
