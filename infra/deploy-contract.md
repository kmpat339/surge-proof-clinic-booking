# Deploy contract

What the infrastructure (`infra/`) expects from the booking service, and what it gives the service. If your code follows this page, `./setup.sh deploy` can build and run it with no Terraform changes.

## What the service must do

| | |
|---|---|
| Image | `Dockerfile` at the **repo root**, built from the repo root. Until it exists, `./setup.sh deploy` runs the smoke-test server (`infra/smoke`) as a placeholder |
| Base image and binary | Alpine-based (not distroless), server binary named `booking`. The E5 freeze fault runs `kill -STOP $(pidof booking)` inside the task through ECS Exec |
| Listen on | `0.0.0.0:$PORT` (8080). Not `localhost`, or the ALB can't reach it |
| `GET /health` | `200` while the process can serve requests. Keep it cheap and **don't call DynamoDB or Redis from it**: if Redis blips, the ALB would pull every task at once |
| `GET /metrics` | Prometheus metrics, scraped from every task every 5 s inside the VPC (names below). The public ALB answers `/metrics` with 404 |
| `SIGTERM` | Stop accepting, finish in-flight requests, exit. ECS sends SIGKILL after `booking_stop_timeout` (30 s by default) |
| Logs | One JSON line per request to stdout (request id, clinic, slot, patient, idempotency key, outcome, latency). They land in CloudWatch log group `/ecs/clinic-booking` |
| Architecture | linux/amd64 (`./setup.sh` builds with `--platform linux/amd64`) |

## What the service gets

Environment variables on every task (`terraform -chdir=infra/terraform output booking_environment` shows the live values):

| Variable | Example | Set with | Owner |
|---|---|---|---|
| `PORT` | `8080` | | |
| `AWS_REGION` | `us-east-1` | | |
| `TABLE_NAME` | `clinic-slots` | | Khush |
| `HOLD_MODE` | `conditional` (default), `naive`, `lock` | `./setup.sh deploy --set hold_mode=naive` | Khush (E2) |
| `STORE_BACKEND` | `dynamodb` or `raft` | `--set store_backend=raft` | Khush / Nishit (E6) |
| `CACHE_TTL_MS` | `1000` (only when `cache_ttl_ms` is set) | `./setup.sh deploy --set cache_ttl_ms=1000` | Milena (E3) |
| `REDIS_ADDR` | `clinic-redis.xxxx.cache.amazonaws.com:6379` | | Milena |
| `WAITING_ROOM_ENABLED` | `false` (default) or `true` | `./setup.sh deploy --set waiting_room_enabled=true` | Milena (E4) |
| `WAITING_ROOM_QUEUE_URL` | `https://sqs.us-east-1.amazonaws.com/<acct>/clinic-waiting-room` | | Milena |

AWS credentials come from the task role (LabRole, which has DynamoDB read/write). Don't set keys in the code or the image.

## Metrics the dashboard expects

Prometheus scrapes `/metrics` on each task. The Grafana dashboard (`infra/monitoring/grafana/dashboards/booking.json`) uses these names; a panel shows "No data" until its metric exists.

| Metric | Type | Labels | Owner |
|---|---|---|---|
| `http_requests_total` | counter | `method`, `endpoint` (route pattern, e.g. `POST /holds`, never the raw path), `status` | Khush |
| `http_request_duration_seconds` | histogram | `method`, `endpoint` | Khush |
| `booking_operations_total` | counter | `op` (`hold`, `confirm`, `release`), `outcome`: success is `held` / `booked` / `released`; failures are `slot_taken`, `patient_has_hold`, `hold_expired`, `not_found`, `error` | Khush |
| `cache_requests_total` | counter | `result` (`hit`, `miss`) | Milena |
| `go_*`, `process_*` | | | the Go client's defaults (per-task CPU comes from `process_cpu_seconds_total`) |

Skip `/health` and `/metrics` when counting requests. `infra/smoke/metrics.go` is a working example of the HTTP metrics.

Every series also gets `instance` (task id), `az` and `revision` (task-definition revision) from discovery, so nothing needs to add those itself.

## DynamoDB table

One table, `clinic-slots` (passed as `TABLE_NAME`): partition key `clinic_id` (S), sort key `slot_id` (S), on-demand billing, Contributor Insights on (shows the hot clinic in E1's concentrated workload). Holds, idempotency records and dose counters share it (single-table design).

To add a table, add an entry to the `tables` block at the top of `infra/terraform/main.tf` and pass its name in the `environment` block there.

## Admission worker (E4, Milena)

The waiting room's admission worker runs as **its own ECS service with exactly one task** (one admitter = one admission rate and one random order for everyone in line; no load balancer, private subnets). The infra builds and runs it once the code exists:

| | |
|---|---|
| Code | `src/admitter` (a `main` package), built from the repo root with `infra/admitter/Dockerfile` |
| Binary | `admitter` (alpine image) |
| On/off | `./setup.sh deploy --set waiting_room_enabled=true` runs 1 task and gives the booking service `WAITING_ROOM_ENABLED=true`; `false` (the default) runs 0 tasks and gives `WAITING_ROOM_ENABLED=false`. The service always exists, so E4's with/without runs switch with one setting |
| Env it gets | `REDIS_ADDR`, `WAITING_ROOM_QUEUE_URL`, `AWS_REGION`, `PORT=8080`; `ADMIT_RATE` and `ADMIT_WINDOW_MS` when `admit_rate` / `admit_window_ms` are set; anything else via `admitter_extra_env` |
| AWS access | task role LabRole (SQS receive/delete); Redis reachable (it runs in the booking tasks' security group) |
| Metrics | if it serves `GET /metrics` on `PORT`, Prometheus scrapes it as job `admitter` (e.g. admissions per second, line length). `GET /health` is optional: there is no load balancer health check |
| Logs | stdout → CloudWatch `/ecs/clinic-admitter` |

The booking service reads `WAITING_ROOM_ENABLED` to decide whether a hold needs an admission (the `holds.Use(...)` hook in `newRouter`).

## Task count and autoscaling (E2)

| | |
|---|---|
| Fixed count | `./setup.sh tasks 4` (waits until 4 are healthy) or `./setup.sh deploy --set desired_count=4`. Both save `desired_count`, and every deploy keeps it |
| Autoscaling | off by default. `--set autoscaling_enabled=true` turns it on; then it owns the count and `desired_count` is not applied |

## Adding your own settings

Experiment switches go in `extra_env`, no module changes needed:

```bash
./setup.sh deploy --set extra_env=CACHE_TTL_MS=10000        # E3
./setup.sh settings                                          # or pick it from the menu
```

Read them with a default in code, so the service still starts when they're not set.
