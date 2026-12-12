# Infrastructure

AWS infrastructure for the booking service and every experiment that runs on it. Still to come: the Raft EC2 nodes (E6) and in-region Locust.

```
Internet / Locust ──:80──► ALB (2 public subnets, 2 AZs)
                            │ :8080, health check /health
                            ▼
              booking tasks on Fargate (2 private subnets, no public IP)
               │             │               │                 │
               ▼             ▼               ▼                 ▼
           DynamoDB        Redis         SQS waiting room   ECR, CloudWatch Logs
        (gateway endpoint) (ElastiCache) (via NAT)         (via NAT; image layers via S3 endpoint)
```

Everything for infrastructure and deployment lives in this folder; the only entry point outside it is `./setup.sh` at the repository root.

| Path | What it is |
|---|---|
| `setup/` | The `./setup.sh` wizard (Go, Bubble Tea): deploy, status, settings, experiments, destroy |
| `terraform/` | All AWS resources, one module per part (below) |
| `monitoring/` | Prometheus, Grafana (data sources, dashboards) and the discovery sidecar images |
| `smoke/` | Placeholder booking service, used until the root `Dockerfile` exists |
| `scripts/` | Experiment tools: `set-tasks.sh` (E1), `fault-inject.sh` (E5) |
| `deploy-contract.md` | What the infrastructure expects from the booking service, and what it passes to it |

### Terraform modules

| Module | Creates |
|---|---|
| `network` | VPC `10.30.0.0/16`, public and private subnets in 2 AZs, 1 NAT gateway, DynamoDB and S3 gateway endpoints, security groups (internet → ALB → tasks → Redis) |
| `ecr` | Image repos `clinic-booking`, `clinic-prometheus`, `clinic-grafana`, `clinic-discovery`, `clinic-raft-node`, `clinic-loadgen` (each keeps its last 10 images) |
| `booking_service` | ECS cluster (Container Insights), Fargate service (0.25 vCPU / 512 MB), ALB, target group, log group, optional autoscaling |
| `data` | DynamoDB table `clinic-slots` (`clinic_id` / `slot_id`, see [deploy contract](deploy-contract.md)), on-demand, Contributor Insights |
| `cache` | One ElastiCache Redis 7 node (`cache.t3.micro`), private |
| `waiting_room` | SQS standard queue (1 h retention, long polling) and a dead-letter queue |
| `admitter` | E4's waiting-room admission worker (Milena's `src/admitter`): its own Fargate service, 1 task when `waiting_room_enabled=true`, 0 otherwise; no load balancer |
| `loadgen` | In-region load generator: a Locust task definition (Fargate, run on demand by `./setup.sh loadtest`), its security group and log group, and the results bucket |
| `monitoring` | Prometheus + Grafana as their own Fargate service (one task: discovery, Prometheus, Grafana), private; opened with `./setup.sh grafana` (SSM port-forward) |
| `dashboard` | CloudWatch dashboard `clinic-booking`: ALB, ECS, DynamoDB, SQS, Redis |

## Session workflow

Everything goes through one command at the repository root, `./setup.sh` (a Go wizard in `infra/setup`, needs Go 1.22+):

```bash
./setup.sh            # welcome screen: deploy, status, settings, experiments, credentials, destroy
./setup.sh deploy     # create the stack, or update only what changed
./setup.sh seed       # fill (or reset) the slot table: --clinics N --slots-per-type M [--types a,b]
./setup.sh loadtest --name E1-4tasks --shape step   # a Locust test from inside AWS (below)
./setup.sh status     # what runs, versions, URLs, settings, cost (--secrets shows the Grafana password)
./setup.sh destroy    # end of session: NAT, Redis and the ALB bill by the hour
./setup.sh --help     # every mode and option
```

**Credentials.** Learner Lab keys last about 4 hours. When they are missing or expired, the wizard asks you to paste the "AWS CLI" block from Learner Lab (AWS Details) and saves it as the default profile in `~/.aws/credentials` (mode 600). `./setup.sh creds` replaces them on demand.

**What a deploy shows.** On a terminal, `deploy` and `destroy` open a full-screen view: the steps on the left (✓ done, spinner running, ✗ failed, with durations, and the live status of a long step such as `42/59 done · cache/aws_elasticache_cluster.this`), and on the right the full log: every command run, Docker's build output, and Terraform's own messages (`Creating...`, `Creation complete after 2s`). Questions (apply? destroy?) appear as a dialog; answer `y` or `n`.

Keys: `↑ ↓ pgup pgdn` (or the mouse wheel) scroll the log, `f` follows the newest line again, `o` opens the full log file in `less`, `q` asks before stopping a running step (the command gets an interrupt, so Terraform saves its state) and closes the screen when it's done. The results (URLs, or what was destroyed) and the log's path stay in the terminal after it closes. Without a terminal (CI, a pipe, `NO_COLOR`, `TERM=dumb`) the same steps print as plain lines.

Deploy has eight steps: preflight, Terraform init, image repositories, images, plan, apply, rollout, verify. The plan step lists what Terraform will create, update, replace or delete per module and asks before applying (`--yes` skips the question). Verify checks the API, the smoke test (DynamoDB, Redis, SQS from inside a task), Prometheus targets and Grafana. Every step's full output is in `.clinic/logs/<mode>.log`.

**Updates.** On a running stack, `./setup.sh deploy` rebuilds every image but pushes only those whose code changed (same code gives the same image id), so an unchanged service keeps its tasks: a booking change never restarts Grafana. Booking tasks are replaced **one at a time** (start one new task, wait until the ALB marks it healthy, stop one old task, repeat), so capacity never drops; a version that never gets healthy is rolled back automatically. That takes ~2-3 minutes per task; `--fast` replaces them all together. A first deploy takes about 10 minutes, most of it ElastiCache and the NAT gateway.

**Seeding.** A fresh deploy's DynamoDB table is empty. `./setup.sh seed` runs Khush's `src/seed` against the deployed table (it wipes it first, so it is also the reset between runs) and saves the size in `.clinic/seed.json`, which `locust/run.sh` reads so the load test asks for slots that exist. Deploy notices an empty table and offers to seed it. `./setup.sh status` shows the last seed.

**Load tests from inside AWS.** `./setup.sh loadtest <run.sh options>` runs `locust/run.sh` as a one-off Fargate task in the VPC's public subnets (2 vCPU, one Locust process per vCPU; `loadgen_cpu`/`loadgen_memory` change it). It builds and pushes the `clinic-loadgen` image from `locust/`, starts the task, streams Locust's output into the log pane, and downloads the results into `results/local/<name>-<UTC>/`, the same folder a laptop run writes, by way of the results bucket. `--host` defaults to the ALB, and the slot table's size to the last seed. Stopping the wizard stops the task. The task reaches the ALB from a public IP, so the ALB must allow it: keep `allowed_cidrs` open (the default) for in-region runs. A laptop run adds ~30 ms of network to every request (measured: median 32 ms from Boston); from inside the region the numbers show the system.

**Settings** live in `infra/terraform/clinic.auto.tfvars.json` (gitignored), which Terraform loads by itself. Change them with `./setup.sh settings` (menu) or `./setup.sh deploy --set NAME=VALUE`.

## Monitoring

Grafana and Prometheus are **private**: they have no load balancer and no public address. Open them on your laptop with an SSM port-forward:

```bash
./setup.sh grafana     # Grafana on http://localhost:3000 (user admin, password shown), Prometheus on :9090
                       # Enter (or Ctrl+C) closes the port-forward
```

| | |
|---|---|
| Needs | the AWS session-manager-plugin, once: `curl -fsSL "https://s3.amazonaws.com/session-manager-downloads/plugin/latest/ubuntu_64bit/session-manager-plugin.deb" -o /tmp/smp.deb && sudo dpkg -i /tmp/smp.deb` (macOS: `brew install --cask session-manager-plugin`) |
| How | ECS Exec is on for the monitoring service; the SSM agent in the task carries the port-forward. Nothing is open to the internet, not even to your IP |
| CloudWatch | `terraform -chdir=infra/terraform output -raw dashboard_url` |
| Backup | if Learner Lab blocks SSM sessions: `./setup.sh deploy --set monitoring_public=true` puts Grafana/Prometheus behind the ALB on :3000/:9090, open to this laptop's IP only (`operator_cidrs`) |

- **`/metrics`** on the booking service is for Prometheus inside the VPC; the public ALB answers it with 404.
- **How Prometheus finds tasks:** a `discovery` sidecar polls the ECS API every 10 s and writes the target list Prometheus reads. Cloud Map is blocked in Learner Lab, and scraping through the ALB would mix every task into one series. New, killed and replaced tasks appear within ~15 s, labelled with task id, AZ and code revision.
- **Data:** Prometheus keeps 2 days inside its task. It is lost when the monitoring service is redeployed (a change under `infra/monitoring/`) or destroyed; a booking-only deploy leaves it running. Export what the report needs after each run.
- The Grafana admin password is generated by Terraform (`./setup.sh status --secrets` or `./setup.sh grafana` show it). It is also visible in the ECS task definition; fine for a class project, not for real patient data.

## Settings per experiment

Set them with `./setup.sh deploy --set NAME=VALUE` (saved in the settings file, so `./setup.sh status` always shows the config a run used).

| Experiment | Settings (`--set`) | During the run |
|---|---|---|
| **E1** scale-out | `autoscaling_enabled=false` (default) | `./setup.sh tasks 1`, then 2, 4, 8 |
| **E2** double-booking | `hold_mode=naive` (or `lock`, `conditional`), `desired_count=1` or `4` | |
| **E3** cache freshness | `extra_env=CACHE_TTL_MS=1000` etc. | |
| **E4** flash crowd | `autoscaling_enabled=true`, optionally `autoscaling_metric=requests` `autoscaling_target=1500`; with the waiting room: `waiting_room_enabled=true`, `admit_rate=…`, `admit_window_ms=…` | `./setup.sh loadtest --shape spike …` |
| **E5** failure mid-rush | `health_check_interval=10` vs 30; `booking_stop_timeout=2` for a crash-like stop | `./setup.sh tasks 4`, then `./setup.sh fault` |
| **E6** DynamoDB vs Raft | `store_backend=raft` (phase 2) | |

### E5 fault modes

`./setup.sh fault` asks which fault; the same arguments also work directly:

```bash
infra/scripts/fault-inject.sh kill-tasks 1 --label F1                  # stop 1 of 4
infra/scripts/fault-inject.sh kill-tasks 2 --label F2                  # stop 2 at once
infra/scripts/fault-inject.sh kill-tasks 2 --label F3 --delay 90       # 90 s into the spike
infra/scripts/fault-inject.sh kill-tasks 1 --mode freeze --label F1h   # hung server
infra/scripts/fault-inject.sh reboot-redis --label F4
```

- `--mode stop` (`aws ecs stop-task`): ECS deregisters the task from the ALB **immediately**, so the health-check settings play no part. This tests losing capacity, not detecting failure.
- `--mode freeze`: freezes the server process (SIGSTOP via ECS Exec). ECS still thinks the task is fine, so only the **ALB health check** can notice. Use this mode to compare 30 s × 2 with 10 s × 2. Needs the [session-manager-plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html) installed locally.

Each run appends timestamped events (`fault_start`, `alb_stopped_routing`, `replacement_launched`, `capacity_restored`) to `results/local/faults.csv`, which lines up with the Locust history log.

## Variables

All in [`terraform/variables.tf`](terraform/variables.tf). The ones experiments change most:

| Variable | Default | Meaning |
|---|---|---|
| `desired_count` | 1 | Booking tasks; every `./setup.sh deploy` applies it while autoscaling is off |
| `hold_mode` | `conditional` | `HOLD_MODE` for E2: `conditional`, `naive`, `lock` |
| `booking_cpu` / `booking_memory` | 256 / 512 | Task size, same as the HW9 baselines |
| `store_backend` | `dynamodb` | `dynamodb` or `raft` |
| `waiting_room_enabled` | false | E4: run the admission worker (1 task) and require admission for holds |
| `admit_rate`, `admit_window_ms` | the worker's defaults | E4: admissions per second, the random-order opening window |
| `cache_ttl_ms` | not set | E3: slot-list cache lifetime in ms, passed as `CACHE_TTL_MS` |
| `extra_env` | `{}` | Extra env vars for the booking container |
| `health_check_interval` / `_unhealthy_threshold` | 30 / 2 | ALB health check (E5) |
| `deregistration_delay` | 30 | Seconds the ALB keeps draining a removed task |
| `booking_stop_timeout` | 30 | SIGTERM → SIGKILL gap when a task stops (2–120) |
| `autoscaling_enabled` | false | Target-tracking autoscaling (E4) |
| `autoscaling_metric` / `_target` | `cpu` / 70 | `cpu` (%) or `requests` (per task per minute) |
| `autoscaling_min` / `_max` | 1 / 8 | |
| `allowed_cidrs` | `0.0.0.0/0` | Who can reach the booking API |
| `monitoring_public` | false | Backup: Grafana/Prometheus behind the ALB instead of the private port-forward |

## Learner Lab notes

- Everything runs as `LabRole`; no IAM resources are created.
- Only `us-east-1` and `us-west-2` are allowed.
- Credentials expire with the lab session; scripts stop with a clear message when they have.
- ECS Exec (freeze mode) needs `LabRole` to allow SSM messages. If `execute-command` is denied, use `--mode stop` and note it in the report.

## Cost while deployed (us-east-1, approximate)

| Item | Per hour |
|---|---|
| NAT gateway | $0.045 + $0.045/GB |
| ALB | ~$0.023 + LCUs |
| ElastiCache `cache.t3.micro` | ~$0.017 |
| Fargate, per 0.25 vCPU / 512 MB task | ~$0.012 |
| DynamoDB, SQS | per request, cents per run |

About $0.15/hour with 1 task (`./setup.sh status` shows the current estimate). `./setup.sh destroy` brings it to zero.
