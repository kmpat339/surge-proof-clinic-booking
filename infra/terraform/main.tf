# Surge-proof clinic booking: phase 1 infrastructure.
#
#   Internet / Locust -> ALB :80 (public subnets)
#                     -> booking tasks :8080 (ECS Fargate, private subnets)
#                          -> DynamoDB          (gateway endpoint, slot store)
#                          -> Redis             (ElastiCache, slot-list cache)
#                          -> SQS               (waiting room, via NAT)
#                          -> ECR / CloudWatch  (via NAT; image layers via the S3 endpoint)

# Learner Lab: every task and service runs as the lab's pre-made role
data "aws_iam_role" "lab_role" {
  name = "LabRole"
}

locals {
  # The slot store's DynamoDB table (Khush's spec): partitioned by clinic, one item per
  # slot. Holds, idempotency records and dose counters share it (single-table design).
  # Its name reaches the service as TABLE_NAME. Add a table here if the design needs one.
  tables = {
    slots = { hash_key = "clinic_id", range_key = "slot_id", contributor_insights = true }
  }
}

module "network" {
  source            = "./modules/network"
  name              = var.project
  region            = var.aws_region
  vpc_cidr          = var.vpc_cidr
  allowed_cidrs     = var.allowed_cidrs
  operator_cidrs    = var.operator_cidrs
  monitoring_public = var.monitoring_public
  container_port    = var.container_port
}

module "ecr" {
  source = "./modules/ecr"
  repositories = [
    "${var.project}-booking",
    "${var.project}-prometheus",
    "${var.project}-grafana",
    "${var.project}-discovery",
    "${var.project}-raft-node",
    "${var.project}-loadgen",
    "${var.project}-admitter",
  ]
}

module "data" {
  source               = "./modules/data"
  name                 = var.project
  tables               = local.tables
  contributor_insights = var.dynamodb_contributor_insights
}

module "cache" {
  source             = "./modules/cache"
  name               = var.project
  subnet_ids         = module.network.private_subnet_ids
  security_group_ids = [module.network.redis_security_group_id]
  node_type          = var.redis_node_type
  engine_version     = var.redis_engine_version
}

module "waiting_room" {
  source                     = "./modules/waiting_room"
  name                       = var.project
  message_retention_seconds  = var.waiting_room_retention_seconds
  visibility_timeout_seconds = var.waiting_room_visibility_timeout
  max_receive_count          = var.waiting_room_max_receives
}

module "booking_service" {
  source = "./modules/booking_service"
  name   = var.project
  region = var.aws_region

  vpc_id                    = module.network.vpc_id
  public_subnet_ids         = module.network.public_subnet_ids
  private_subnet_ids        = module.network.private_subnet_ids
  alb_security_group_id     = module.network.alb_security_group_id
  service_security_group_id = module.network.booking_security_group_id

  image                  = "${module.ecr.repository_urls["${var.project}-booking"]}:${var.booking_image_tag}"
  cpu                    = var.booking_cpu
  memory                 = var.booking_memory
  container_port         = var.container_port
  desired_count          = var.desired_count
  deployment_max_percent = var.deployment_max_percent
  stop_timeout           = var.booking_stop_timeout
  enable_execute_command = var.enable_execute_command
  role_arn               = data.aws_iam_role.lab_role.arn
  log_retention_days     = var.log_retention_days
  container_insights     = var.container_insights

  # The service contract (infra/deploy-contract.md). extra_env goes last so it can override.
  environment = merge(
    {
      PORT                   = tostring(var.container_port)
      AWS_REGION             = var.aws_region
      TABLE_NAME             = module.data.table_names["slots"]
      HOLD_MODE              = var.hold_mode
      STORE_BACKEND          = var.store_backend
      REDIS_ADDR             = module.cache.address
      WAITING_ROOM_QUEUE_URL = module.waiting_room.queue_url
      # E4: holds need an admission from the waiting room (the admitter service runs)
      WAITING_ROOM_ENABLED = tostring(var.waiting_room_enabled)
    },
    # E3: the slot-list cache lifetime, only when set (the service keeps its own default otherwise)
    var.cache_ttl_ms == "" ? {} : { CACHE_TTL_MS = var.cache_ttl_ms },
    var.extra_env,
  )

  health_check_path                = var.health_check_path
  health_check_interval            = var.health_check_interval
  health_check_timeout             = var.health_check_timeout
  health_check_healthy_threshold   = var.health_check_healthy_threshold
  health_check_unhealthy_threshold = var.health_check_unhealthy_threshold
  deregistration_delay             = var.deregistration_delay

  autoscaling_enabled = var.autoscaling_enabled
  autoscaling_metric  = var.autoscaling_metric
  autoscaling_target  = var.autoscaling_target
  autoscaling_min     = var.autoscaling_min
  autoscaling_max     = var.autoscaling_max
  scale_out_cooldown  = var.scale_out_cooldown
  scale_in_cooldown   = var.scale_in_cooldown
}

module "monitoring" {
  source = "./modules/monitoring"
  name   = var.project
  region = var.aws_region

  cluster_id         = module.booking_service.cluster_id
  cluster_name       = module.booking_service.cluster_name
  vpc_id             = module.network.vpc_id
  private_subnet_ids = module.network.private_subnet_ids
  security_group_id  = module.network.monitoring_security_group_id
  alb_arn            = module.booking_service.alb_arn
  public             = var.monitoring_public
  role_arn           = data.aws_iam_role.lab_role.arn
  log_retention_days = var.log_retention_days

  booking_service_name = module.booking_service.service_name
  booking_port         = var.container_port
  # also scraped: the admission worker (E4), when it runs
  extra_targets = ["admitter=${module.admitter.service_name}:8080"]

  prometheus_image = "${module.ecr.repository_urls["${var.project}-prometheus"]}:${var.prometheus_image_tag}"
  grafana_image    = "${module.ecr.repository_urls["${var.project}-grafana"]}:${var.grafana_image_tag}"
  discovery_image  = "${module.ecr.repository_urls["${var.project}-discovery"]}:${var.discovery_image_tag}"
}

# E4: the waiting room's admission worker, one task (0 when the waiting room is off)
module "admitter" {
  source             = "./modules/admitter"
  name               = var.project
  region             = var.aws_region
  cluster_id         = module.booking_service.cluster_id
  private_subnet_ids = module.network.private_subnet_ids
  security_group_ids = [module.network.booking_security_group_id]
  image              = "${module.ecr.repository_urls["${var.project}-admitter"]}:${var.admitter_image_tag}"
  role_arn           = data.aws_iam_role.lab_role.arn
  log_retention_days = var.log_retention_days
  enabled            = var.waiting_room_enabled

  environment = merge(
    {
      PORT                   = "8080"
      AWS_REGION             = var.aws_region
      REDIS_ADDR             = module.cache.address
      WAITING_ROOM_QUEUE_URL = module.waiting_room.queue_url
    },
    var.admit_rate == "" ? {} : { ADMIT_RATE = var.admit_rate },
    var.admit_window_ms == "" ? {} : { ADMIT_WINDOW_MS = var.admit_window_ms },
    var.admitter_extra_env,
  )
}

module "loadgen" {
  source             = "./modules/loadgen"
  name               = var.project
  region             = var.aws_region
  vpc_id             = module.network.vpc_id
  image              = "${module.ecr.repository_urls["${var.project}-loadgen"]}:latest"
  role_arn           = data.aws_iam_role.lab_role.arn
  log_retention_days = var.log_retention_days
  cpu                = var.loadgen_cpu
  memory             = var.loadgen_memory
}

module "dashboard" {
  source = "./modules/dashboard"
  name   = var.project
  region = var.aws_region

  alb_arn_suffix          = module.booking_service.alb_arn_suffix
  target_group_arn_suffix = module.booking_service.target_group_arn_suffix
  cluster_name            = module.booking_service.cluster_name
  service_name            = module.booking_service.service_name
  container_insights      = var.container_insights
  table_names             = module.data.table_names
  redis_cluster_id        = module.cache.cluster_id
  queue_name              = module.waiting_room.queue_name
  dlq_name                = module.waiting_room.dlq_name
}
