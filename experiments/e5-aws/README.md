# E5: Failure mid-rush

When booking servers or Redis fail in the middle of a rush, how many patients notice, how long until the system is back, and does any booking get lost or given to two people?

Owner: Divyam Patel.

## Faults

Every fault hit 4 booking servers during a spike of 870 patients (about 75% of what 4 servers carry in E1), injected 90 s into the spike.

| Label | Fault | How | What has to notice it |
|---|---|---|---|
| F1 | 1 of 4 servers stops | `aws ecs stop-task` | ECS takes it out of the ALB and starts a replacement |
| F2 | 2 of 4 servers stop at once | `aws ecs stop-task` × 2 | the same, with half the capacity gone |
| F3 | 2 of 4 servers stop, autoscaling on (CPU target 70%, 4 to 8 tasks) | `aws ecs stop-task` × 2 | the same, plus autoscaling |
| F1h | 1 of 4 servers hangs (alive to ECS, answers nothing) | `SIGSTOP` through ECS Exec | only the ALB health check: every 30 s, 2 failures |
| F1h-10s | the same hang | the same | ALB health check every 10 s, 2 failures |
| F4 | Redis reboots, slot-list cache off (the default) | `aws elasticache reboot-cache-cluster` | nothing should: Redis isn't on the booking path |
| F4-cache | Redis reboots, cache on (10 s TTL, the E3 choice) | the same | the cache: on a Redis error it reads DynamoDB |

## Setup

- **System:** as in E1: booking servers on ECS Fargate (0.25 vCPU, 512 MB) behind the ALB, DynamoDB on-demand with conditional-write holds, autoscaling off except in F3. 4 servers at the start of every run.
- **Load:** the shared Locust suite inside AWS (one 4 vCPU task), spread workload over 1,000 clinics (100,000 open slots), spike shape: 20 patients for 30 s, then 870 for 6 minutes, then 20 for 60 s. 0.5 to 1.5 s think time.
- **Fault:** [`infra/scripts/fault-inject.sh`](../../infra/scripts/fault-inject.sh) (`./setup.sh fault`) injects it and logs every step with epoch-ms times to `results/local/faults.csv`: fault start, ALB stopped routing to the victim, replacement launched, capacity restored (as many healthy targets as before), Redis down and back.
- **Each run:** reseed, spike, fault 90 s into the spike, then the check ([`src/check`](../../src/check)): extra winners, double-bookings and lost bookings, looking up every confirmed booking in DynamoDB.
- **Measured** (from each run's history log, t0 = the fault): throughput in the 60 s before, failed requests (no answer, 5xx, timeout) from the fault until capacity was restored, retried operations, recovery = seconds until throughput is back to 95% of before, worst 5 s p95.
- 1 run per fault (the proposal planned 3; see Limitations).

## Run it

Needs a deployed stack, Go, jq, the AWS CLI and the session-manager-plugin (for the hang).

```bash
experiments/e5-aws/e5_all.sh                       # every fault, then the analysis; resumes where it stopped
experiments/e5-aws/e5_run.sh F1 kill-tasks 1       # one run: seed, spike, fault mid-spike, check
python3 experiments/e5-aws/e5_analysis.py          # tables and figures from results/local/E5-* and faults.csv
```

`e5_all.sh` redeploys only when a fault needs other settings (health check interval, autoscaling, cache), sets 4 healthy servers before each run, retries a broken run up to 3 times and waits for new credentials when the Learner Lab session ends. `RUNS=3` for 3 runs per fault.

## Files in `results/e5/`

| File | What it holds |
|---|---|
| `e5_runs.csv` | one row per run: throughput before, failed and retried requests in the failure window, ALB stopped routing / replacement launched / capacity restored / Redis down and back (s after the fault), recovery to 95%, p95 before and worst, double-booked slots, lost bookings |
| `e5_summary.csv`, `e5_summary.md` | the median per fault |
| `e5_fig1_timelines.png` | throughput and failures around each fault, one panel per fault |
| `e5_fig2_recovery.png` | detection, replacement, capacity restored and recovery per fault |
| `e5_fig3_errors.png` | failed requests and error rate in the failure window per fault |

## Results in short

Seconds after the fault. Throughput before the fault was 850 to 860 req/s in every run.

| Fault | ALB stops routing | Capacity restored | Throughput back to 95% | Worst p95 | Failed requests | Retried | Double-booked / lost |
|---|---|---|---|---|---|---|---|
| F1: 1 server stops | 43.4 | 73.7 | 73 | 7.0 s | 0 | 0 | 0 / 0 |
| F2: 2 servers stop | 4.7 | 125.0 | 47 | 4.5 s | 0 | 0 | 0 / 0 |
| F3: 2 stop, autoscaling on | 4.9 | 110.7 | 46 | 7.8 s | 0 | 0 | 0 / 0 |
| F1h: 1 hangs, 30 s check | 43.1 | 76.3 | 92 | 20.6 s | 15 | 2,455 | 0 / 0 |
| F1h-10s: 1 hangs, 10 s check | 23.9 | 53.0 | 53 | 20.6 s | 0 | 1,579 | 0 / 0 |
| F4: Redis reboot, cache off | – | Redis back 96.7 | 0 (no dip) | 49 ms | 0 | 0 | 0 / 0 |
| F4-cache: Redis reboot, cache on | – | Redis back 69.3 | 22 | 6.1 s | 0 | 0 | 0 / 0 |

### Key points

- **No booking was lost or given to two people** in any run: 0 double-booked slots and 0 lost bookings across 7 runs and 188,338 confirmed bookings.
- **A hung server hurts more than a dead one.** When one server froze (F1h), throughput fell from about 850 to about 200 req/s within seconds, even though 3 of 4 servers were fine: every patient's request to the frozen server waited for the 10 s client timeout. It stayed down until the ALB health check noticed (43 s) and recovered at 92 s. A server that stopped (F1, F2, F3) was taken out of the ALB by ECS and lost no requests at all.
- **Faster health checks halve the damage of a hang.** With a 10 s interval (F1h-10s) the ALB noticed in 24 s instead of 43 s, throughput was back in 53 s instead of 92 s, and no request failed (15 did with 30 s).
- **Retries kept patients from seeing errors.** In the hang runs 1,579 to 2,455 operations needed a retry, all with the same idempotency key, and only 15 requests failed for good.
- **Two of four servers gone:** throughput was back within about 47 s, once the first replacement was up (3 servers carry this spike), long before both replacements were healthy (111 to 125 s).
- **Autoscaling didn't help in the moment.** In F3 it added a 5th task about 6 minutes after the fault, after the spike had ended. ECS replacing the stopped tasks did the recovery, as in F2.
- **Redis:** with the cache off (F4) nothing used Redis, so the reboot had no effect at all. With the cache on (F4-cache), throughput fell to about 50 req/s for roughly 10 s as Redis went down, then went back to normal on its own, a minute before Redis returned: the cache falls back to DynamoDB on any Redis error. The stall is most likely the Redis client's connect timeout (go-redis default 5 s; only the read and write timeouts are set to 200 ms), so a shorter `DialTimeout` should remove it. The cache also made normal operation faster: p95 7 ms before the fault, against 21 ms without it.

### What the check flagged, and why it isn't a double hold

The check flagged 2 extra winners in F1h, 1 in F1h-10s and 1 in F4-cache (0 double-bookings, 0 lost). In every case DynamoDB never had two holders at once:

- **F1h (2 slots):** patient A released the slot on the server just before it froze. The release reached DynamoDB but the answer never came back, A's retry on a healthy server got `410 hold_expired` (the slot was already free), and the check kept counting A's hold as live. Patient B's hold 143 s later was a conditional write that only succeeds on an open slot, so A's release had happened.
- **F1h-10s (1 slot):** A's hold went to the frozen server and hung; meanwhile B held and released the slot; A's third attempt then got it. The check dates A's hold from when A sent it, so it overlaps B's, but in DynamoDB A only got the slot after B let go.
- **F4-cache (1 slot, 8 s before the fault):** B's hold started less than a millisecond before A's release answer arrived. The check keeps A's hold live until the answer arrives, but B's conditional write only succeeds on an open slot.

Fixes for later: the release endpoint could answer "already released" instead of `hold_expired` on a retry, and the check could treat requests whose times overlap as concurrent (a hold counts from when its answer came back, a release from when it was sent).

## Limitations

- 1 run per fault instead of 3, so single-run numbers like F2 vs. F3 (125 vs. 111 s) are within run-to-run noise.
- In F1 ECS took 43 s to take the stopped task out of the ALB (5 s in F2 and F3), and the task served normally until then; we did not find out why.
- Capacity restored needs every replacement healthy, which includes image pull and start-up (30 to 120 s), and isn't the same as throughput being back.
- The spike was spread over 1,000 clinics; a fault during a concentrated rush on one clinic was not tested.
