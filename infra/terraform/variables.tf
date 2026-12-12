# ------------------------------------------------------------ general

# Learner Lab allows us-east-1 and us-west-2 only
variable "aws_region" {
  type    = string
  default = "us-east-1"
}

# Prefix for every resource name (keep it short: ALB and target group names max out at 32 chars)
variable "project" {
  type    = string
  default = "clinic"
}

variable "log_retention_days" {
  type    = number
  default = 3
}

# ------------------------------------------------------------ network

variable "vpc_cidr" {
  type    = string
  default = "10.30.0.0/16"
}

# Who can reach the ALB. Open by default so classmates can load-test it (proposal §7)
variable "allowed_cidrs" {
  type    = list(string)
  default = ["0.0.0.0/0"]
}

# Grafana and Prometheus are private; ./setup.sh grafana opens them with an SSM port-forward.
# Backup if Learner Lab blocks that: true puts them behind the ALB (:3000/:9090) for operator_cidrs
variable "monitoring_public" {
  type    = bool
  default = false
}

# Who can open Grafana/Prometheus through the ALB when monitoring_public is on.
# ./setup.sh deploy fills in your current public IP when the settings don't set it
variable "operator_cidrs" {
  type    = list(string)
  default = []
}

# ------------------------------------------------------------ booking service

# Set by ./setup.sh deploy (images.auto.tfvars.json) after it pushes a new image
variable "booking_image_tag" {
  type    = string
  default = "latest"
}

variable "container_port" {
  type    = number
  default = 8080
}

# Same size as the baseline runs in HW9 §6, so E1 numbers compare
variable "booking_cpu" {
  type    = number
  default = 256
}

variable "booking_memory" {
  type    = number
  default = 512
}

# Booking tasks (E1, E2). ECS ignores later changes to it so autoscaling can own the count;
# ./setup.sh deploy applies it on every deploy while autoscaling is off
variable "desired_count" {
  type    = number
  default = 1

  validation {
    condition     = var.desired_count >= 1
    error_message = "desired_count must be at least 1."
  }
}

# How the booking service writes a hold (E2), passed as HOLD_MODE:
# conditional = DynamoDB conditional write (the real design); naive and lock exist only for E2
variable "hold_mode" {
  type    = string
  default = "conditional"

  validation {
    condition     = contains(["conditional", "naive", "lock"], var.hold_mode)
    error_message = "hold_mode must be \"conditional\", \"naive\" or \"lock\"."
  }
}

# Which slot store the service uses: "dynamodb" or "raft" (E6)
variable "store_backend" {
  type    = string
  default = "dynamodb"

  validation {
    condition     = contains(["dynamodb", "raft"], var.store_backend)
    error_message = "store_backend must be \"dynamodb\" or \"raft\"."
  }
}

# E3 (Milena): how long a cached slot list lives, in ms, passed as CACHE_TTL_MS.
# Empty = not set (the service's own default); 0 = no cache.
variable "cache_ttl_ms" {
  type    = string
  default = ""
}

# Extra env vars for the booking container, e.g. { CACHE_TTL_MS = "1000" } (E3).
# Merged last, so it can also override a default.
variable "extra_env" {
  type    = map(string)
  default = {}
}

# Extra tasks allowed during a rolling update, as a percent of the task count.
# ./setup.sh deploy sets it to "one extra task" (one-at-a-time update); 200 = all at once
variable "deployment_max_percent" {
  type    = number
  default = 200

  validation {
    condition     = var.deployment_max_percent > 100 && var.deployment_max_percent <= 200
    error_message = "deployment_max_percent must be 101-200 (with min healthy at 100%, ECS needs room for at least one extra task)."
  }
}

# Seconds ECS waits after SIGTERM before SIGKILL when a task is stopped (Fargate: 2-120).
# E5: 30 = graceful stop; 2 = close to a crash
variable "booking_stop_timeout" {
  type    = number
  default = 30
}

# ECS Exec into booking tasks. fault-inject.sh --mode freeze uses it to hang the server
# so the ALB health check (not ECS) has to notice: the only way E5 can compare 30s x 2 vs 10s x 2
variable "enable_execute_command" {
  type    = bool
  default = true
}

# ------------------------------------------------------------ ALB health checks (E5 compares 30s x 2 vs 10s x 2)

variable "health_check_path" {
  type    = string
  default = "/health"
}

variable "health_check_interval" {
  type    = number
  default = 30
}

variable "health_check_timeout" {
  type    = number
  default = 5
}

variable "health_check_healthy_threshold" {
  type    = number
  default = 2
}

variable "health_check_unhealthy_threshold" {
  type    = number
  default = 2
}

# Seconds the ALB keeps sending in-flight requests to a target being removed
variable "deregistration_delay" {
  type    = number
  default = 30
}

# ------------------------------------------------------------ autoscaling (off for E1/E2/E5, on for E4)

variable "autoscaling_enabled" {
  type    = bool
  default = false
}

# "cpu" = average CPU %, "requests" = ALB requests per task per minute
variable "autoscaling_metric" {
  type    = string
  default = "cpu"

  validation {
    condition     = contains(["cpu", "requests"], var.autoscaling_metric)
    error_message = "autoscaling_metric must be \"cpu\" or \"requests\"."
  }
}

# 70 for "cpu" (percent). For "requests", requests per task per minute, e.g. 30000
variable "autoscaling_target" {
  type    = number
  default = 70
}

variable "autoscaling_min" {
  type    = number
  default = 1
}

variable "autoscaling_max" {
  type    = number
  default = 8
}

variable "scale_out_cooldown" {
  type    = number
  default = 60
}

variable "scale_in_cooldown" {
  type    = number
  default = 300
}

# Per-task CPU and memory in CloudWatch (E1 "CPU per task"); costs a few cents a day
variable "container_insights" {
  type    = bool
  default = true
}

# ------------------------------------------------------------ monitoring (Prometheus + Grafana on Fargate)

# Set by ./setup.sh deploy (images.auto.tfvars.json), like booking_image_tag
variable "prometheus_image_tag" {
  type    = string
  default = "latest"
}

variable "grafana_image_tag" {
  type    = string
  default = "latest"
}

variable "discovery_image_tag" {
  type    = string
  default = "latest"
}

# ------------------------------------------------------------ waiting room (E4, Milena)

# true = the admission worker runs (1 task) and the booking service gets
# WAITING_ROOM_ENABLED=true; false = no waiting room (E4's autoscaling-only runs)
variable "waiting_room_enabled" {
  type    = bool
  default = false
}

# Set by ./setup.sh deploy (images.auto.tfvars.json) once src/admitter exists
variable "admitter_image_tag" {
  type    = string
  default = "none"
}

# Patients admitted per second, passed as ADMIT_RATE (empty = the worker's default)
variable "admit_rate" {
  type    = string
  default = ""
}

# The opening window in ms, in which everyone who joins is admitted in random order,
# passed as ADMIT_WINDOW_MS (empty = the worker's default)
variable "admit_window_ms" {
  type    = string
  default = ""
}

# Any other env vars for the admission worker
variable "admitter_extra_env" {
  type    = map(string)
  default = {}
}

# ------------------------------------------------------------ in-region load generator

# Size of one Locust task (./setup.sh loadtest). One Locust process per vCPU sends roughly
# 4-5k requests/s, so 2 vCPU covers the booking service at 8 tasks
variable "loadgen_cpu" {
  type    = number
  default = 2048
}

variable "loadgen_memory" {
  type    = number
  default = 4096
}

# ------------------------------------------------------------ data

# Top partition keys in CloudWatch: shows the hot clinic in E1's concentrated workload
variable "dynamodb_contributor_insights" {
  type    = bool
  default = true
}

# ------------------------------------------------------------ cache

variable "redis_node_type" {
  type    = string
  default = "cache.t3.micro"
}

variable "redis_engine_version" {
  type    = string
  default = "7.1"
}

# ------------------------------------------------------------ waiting room

# A ticket is worthless after the rush, so keep messages 1 hour, not SQS's default 4 days
variable "waiting_room_retention_seconds" {
  type    = number
  default = 3600
}

variable "waiting_room_visibility_timeout" {
  type    = number
  default = 30
}

# Receives before a message moves to the dead-letter queue
variable "waiting_room_max_receives" {
  type    = number
  default = 5
}
