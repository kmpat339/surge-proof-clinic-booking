# ---------------------------------------------------------------- general

variable "name" {
  description = "Prefix for every resource (keeps this stack apart from the team's infra/terraform)."
  type        = string
  default     = "surge-raft"
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "profile" {
  description = <<-EOT
    "learnerlab": fits AWS Academy Learner Lab (large-or-smaller instances, gp3
    disks, no IAM creation: uses LabRole/LabInstanceProfile, at most 9 instances).
    "ideal": the design we would run in our own account (local NVMe for the WAL,
    bigger Graviton instances, two load generators, IAM created here).
  EOT
  type        = string
  default     = "learnerlab"
  validation {
    condition     = contains(["learnerlab", "ideal"], var.profile)
    error_message = "profile must be \"learnerlab\" or \"ideal\"."
  }
}

variable "azs" {
  description = "Three availability zones, one Raft node in each (Raft and DynamoDB/Aurora all replicate across 3 AZs, which keeps E6 fair). Empty = the region's first three."
  type        = list(string)
  default     = []
}

variable "allowed_cidr" {
  description = "Your IP range, allowed to reach the booking API (8080), Grafana (3000) and the nodes' HTTP API (7000). e.g. \"203.0.113.7/32\"."
  type        = string
}

variable "key_name" {
  description = "EC2 key pair for SSH (optional; SSM Session Manager works without one)."
  type        = string
  default     = null
}

# ---------------------------------------------------------------- Raft cluster

variable "arch" {
  description = "arm64 (Graviton, ~20% cheaper per hour) or x86_64. Images must be built for it (docker buildx --platform)."
  type        = string
  default     = "arm64"
}

variable "raft_instance_type" {
  description = "Override the profile's Raft node type (learnerlab: c7g.large; ideal: m7gd.xlarge with NVMe)."
  type        = string
  default     = null
}

variable "wal_on_instance_store" {
  description = "Put the WAL on local NVMe (instance store) instead of EBS gp3. Needs an instance type with NVMe (m7gd, c7gd, i4i...). Data on it is lost on stop: durability then comes from replication across AZs. Default: true for ideal, false for learnerlab."
  type        = bool
  default     = null
}

variable "data_volume_gb" {
  description = "gp3 data volume per Raft node when the WAL is on EBS (Learner Lab allows up to 100 GB)."
  type        = number
  default     = 50
}

variable "election_timeout" {
  type    = string
  default = "500ms"
}

variable "heartbeat" {
  type    = string
  default = "50ms"
}

variable "preferred_leader" {
  description = "Node that should lead (put it in the load generators' AZ). Empty = no preference."
  type        = string
  default     = "n1"
}

variable "admin_endpoints" {
  description = "Enable the nodes' /admin fault-injection endpoints (needed for E6 R1-R3)."
  type        = bool
  default     = true
}

variable "api_on_raft_nodes" {
  description = "Run the booking API (STORE_BACKEND=raft) on each Raft node: no extra instances, no extra network hop. false = no booking API in this stack (loadgen then drives the Raft nodes directly, which is what E6's store-vs-store runs do anyway)."
  type        = bool
  default     = true
}

# ---------------------------------------------------------------- images

variable "image_tag" {
  description = "Tag of the raft-node, booking-api and loadgen images in this stack's ECR repositories (push them with raft/scripts/e6/push-images.sh)."
  type        = string
  default     = "latest"
}

# ---------------------------------------------------------------- load generators and monitoring

variable "loadgen_count" {
  description = "Load generator instances (null = profile default: 1 learnerlab, 2 ideal)."
  type        = number
  default     = null
}

variable "loadgen_instance_type" {
  type    = string
  default = null
}

variable "monitoring" {
  description = "Prometheus + Grafana on a small instance, scraping every node."
  type        = bool
  default     = true
}

# ---------------------------------------------------------------- baselines

variable "dynamodb" {
  description = "Create the DynamoDB on-demand table for the E6 baseline (same key schema as the team's store)."
  type        = bool
  default     = true
}

variable "dynamodb_warm_write_units" {
  description = "Pre-warm the DynamoDB table to this many writes/s (0 = cold). E6 runs both: a cold on-demand table throttles a sudden surge."
  type        = number
  default     = 0
}

variable "aurora" {
  description = "Create an Aurora PostgreSQL cluster (writer + reader in another AZ) for the managed-SQL baseline."
  type        = bool
  default     = false
}

variable "aurora_instance_class" {
  description = "null = profile default (learnerlab db.t4g.medium; ideal db.r7g.large). \"db.serverless\" = Aurora Serverless v2."
  type        = string
  default     = null
}

variable "aurora_serverless_min_acu" {
  type    = number
  default = 0.5
}

variable "aurora_serverless_max_acu" {
  type    = number
  default = 16
}

variable "rds" {
  description = "Create an RDS PostgreSQL instance (the classic managed-SQL baseline); Multi-AZ in the ideal profile, single-AZ in Learner Lab, which refuses Multi-AZ."
  type        = bool
  default     = false
}

variable "rds_instance_class" {
  type    = string
  default = null
}

# ---------------------------------------------------------------- IAM (Learner Lab cannot create it)

variable "create_iam" {
  description = "Create the instance role here. Learner Lab forbids it: leave false and use instance_profile_name."
  type        = bool
  default     = null
}

variable "instance_profile_name" {
  description = "Existing instance profile when create_iam is false."
  type        = string
  default     = "LabInstanceProfile"
}

variable "scheduler_role_arn" {
  description = "Role EventBridge Scheduler uses to start/stop the instances (Learner Lab: the LabRole ARN). Needed only with schedule = true."
  type        = string
  default     = null
}

# ---------------------------------------------------------------- release windows

variable "schedule" {
  description = "Run the cluster only around announced vaccine-release windows: start and stop the instances on a schedule (the main lever against pay-per-request stores' zero idle cost)."
  type        = bool
  default     = false
}

variable "window_start_cron" {
  description = "EventBridge cron for starting the instances (UTC), e.g. one hour before a release."
  type        = string
  default     = "cron(0 13 ? * MON *)"
}

variable "window_stop_cron" {
  type    = string
  default = "cron(0 18 ? * MON *)"
}

# ---------------------------------------------------------------- prices (for the cost output)

variable "hourly_prices" {
  description = "On-demand USD/hour by instance type (us-east-1), for the estimated-cost output. Check them in the AWS Pricing Calculator before quoting."
  type        = map(number)
  default = {
    "c7g.large"     = 0.0725
    "c7g.xlarge"    = 0.145
    "m7g.large"     = 0.0816
    "m7gd.large"    = 0.1068
    "m7gd.xlarge"   = 0.2136
    "c7gn.large"    = 0.1248
    "t4g.small"     = 0.0168
    "t4g.medium"    = 0.0336
    "c7i.large"     = 0.08925
    "i4i.large"     = 0.172
    "db.t4g.medium" = 0.073
    "db.r7g.large"  = 0.276
    "db.m7g.large"  = 0.168
  }
}
