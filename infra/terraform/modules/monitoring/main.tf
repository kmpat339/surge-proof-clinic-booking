# Prometheus + Grafana as their own Fargate service: never inside the booking tasks, so
# monitoring takes no CPU from them (E1) and survives when they are killed (E5).
#
#   one task, three containers sharing a scratch volume:
#     discovery   ECS API -> /sd/booking.json (Cloud Map is blocked in Learner Lab)
#     prometheus  reads /sd, scrapes every booking task directly, UI on :9090
#     grafana     dashboards from the image, data from Prometheus and CloudWatch, UI on :3000
#
# Private: no load balancer, no public address. Open it from a laptop with
# ./setup.sh grafana, an SSM port-forward (ECS Exec) to localhost:3000 and :9090.
# Backup if Learner Lab blocks that: public = true puts it behind the booking ALB on
# :3000/:9090 for operator_cidrs only.
# Prometheus data lives in the task: a redeploy or destroy starts it empty.

# Generated once and kept in state; read it with: terraform output -raw grafana_admin_password
resource "random_password" "grafana" {
  length  = 20
  special = false
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/ecs/${var.name}-monitoring"
  retention_in_days = var.log_retention_days
}

# ---- ALB listeners and target groups (only with public = true)

resource "aws_lb_target_group" "grafana" {
  count                = var.public ? 1 : 0
  name                 = "${var.name}-grafana-tg"
  port                 = 3000
  protocol             = "HTTP"
  vpc_id               = var.vpc_id
  target_type          = "ip"
  deregistration_delay = 5

  health_check {
    path    = "/api/health"
    matcher = "200"
  }
}

resource "aws_lb_target_group" "prometheus" {
  count                = var.public ? 1 : 0
  name                 = "${var.name}-prom-tg"
  port                 = 9090
  protocol             = "HTTP"
  vpc_id               = var.vpc_id
  target_type          = "ip"
  deregistration_delay = 5

  health_check {
    path    = "/-/healthy"
    matcher = "200"
  }
}

resource "aws_lb_listener" "grafana" {
  count             = var.public ? 1 : 0
  load_balancer_arn = var.alb_arn
  port              = 3000
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.grafana[0].arn
  }
}

resource "aws_lb_listener" "prometheus" {
  count             = var.public ? 1 : 0
  load_balancer_arn = var.alb_arn
  port              = 9090
  protocol          = "HTTP"

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.prometheus[0].arn
  }
}

# ---- task

locals {
  log_options = {
    "awslogs-group"  = aws_cloudwatch_log_group.this.name
    "awslogs-region" = var.region
  }

  grafana_env = {
    AWS_REGION                                = var.region
    GF_SECURITY_ADMIN_PASSWORD                = random_password.grafana.result
    GF_USERS_ALLOW_SIGN_UP                    = "false"
    GF_ANALYTICS_REPORTING_ENABLED            = "false"
    GF_ANALYTICS_CHECK_FOR_UPDATES            = "false"
    GF_NEWS_NEWS_FEED_ENABLED                 = "false"
    GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH = "/etc/grafana/dashboards/booking.json"
  }
}

resource "aws_ecs_task_definition" "this" {
  family                   = "${var.name}-monitoring"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = var.cpu
  memory                   = var.memory
  execution_role_arn       = var.role_arn
  task_role_arn            = var.role_arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  # Scratch space shared by discovery (writes) and Prometheus (reads)
  volume {
    name = "sd"
  }

  container_definitions = jsonencode([
    {
      name      = "discovery"
      image     = var.discovery_image
      essential = true
      environment = [
        { name = "CLUSTER", value = var.cluster_name },
        { name = "TARGETS", value = join(",", concat(["booking=${var.booking_service_name}:${var.booking_port}"], var.extra_targets)) },
        { name = "OUTPUT_DIR", value = "/sd" },
        { name = "INTERVAL", value = "10s" },
      ]
      mountPoints      = [{ sourceVolume = "sd", containerPath = "/sd", readOnly = false }]
      logConfiguration = { logDriver = "awslogs", options = merge(local.log_options, { "awslogs-stream-prefix" = "discovery" }) }
    },
    {
      name         = "prometheus"
      image        = var.prometheus_image
      essential    = true
      portMappings = [{ containerPort = 9090, protocol = "tcp" }]
      mountPoints  = [{ sourceVolume = "sd", containerPath = "/sd", readOnly = true }]
      # start after discovery, so the first target list is usually already there
      dependsOn        = [{ containerName = "discovery", condition = "START" }]
      logConfiguration = { logDriver = "awslogs", options = merge(local.log_options, { "awslogs-stream-prefix" = "prometheus" }) }
    },
    {
      name             = "grafana"
      image            = var.grafana_image
      essential        = true
      portMappings     = [{ containerPort = 3000, protocol = "tcp" }]
      environment      = [for k in sort(keys(local.grafana_env)) : { name = k, value = local.grafana_env[k] }]
      logConfiguration = { logDriver = "awslogs", options = merge(local.log_options, { "awslogs-stream-prefix" = "grafana" }) }
    },
  ])
}

resource "aws_ecs_service" "this" {
  name            = "${var.name}-monitoring"
  cluster         = var.cluster_id
  task_definition = aws_ecs_task_definition.this.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [var.security_group_id]
    assign_public_ip = false
  }

  # ECS Exec: the SSM agent in the task carries the ./setup.sh grafana port-forward
  enable_execute_command = true

  dynamic "load_balancer" {
    for_each = var.public ? { grafana = [aws_lb_target_group.grafana[0].arn, 3000], prometheus = [aws_lb_target_group.prometheus[0].arn, 9090] } : {}
    content {
      target_group_arn = load_balancer.value[0]
      container_name   = load_balancer.key
      container_port   = load_balancer.value[1]
    }
  }

  # Grafana runs its database migrations on first start (only matters behind a load balancer)
  health_check_grace_period_seconds = var.public ? 60 : null

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  depends_on = [aws_lb_listener.grafana, aws_lb_listener.prometheus]
}
