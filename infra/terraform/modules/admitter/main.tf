# The waiting room's admission worker (E4): reads tickets from the SQS waiting-room queue
# and admits patients in random order at a fixed rate, recording each admission in Redis,
# where the booking service checks it before a hold.
#
# Exactly one task, on purpose: one admitter means one admission rate and one random
# order for everyone in the line. A copy inside each booking task would multiply the rate
# by the task count and change it whenever autoscaling adds tasks.
#
# The service always exists; enabled = false sets it to 0 tasks, so E4's runs with and
# without the waiting room switch with one setting and no rebuild.

resource "aws_cloudwatch_log_group" "this" {
  name              = "/ecs/${var.name}-admitter"
  retention_in_days = var.log_retention_days
}

resource "aws_ecs_task_definition" "this" {
  family                   = "${var.name}-admitter"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = var.cpu
  memory                   = var.memory
  execution_role_arn       = var.role_arn
  task_role_arn            = var.role_arn # LabRole: reads and deletes SQS messages

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  container_definitions = jsonencode([{
    name        = "admitter"
    image       = var.image
    essential   = true
    environment = [for k in sort(keys(var.environment)) : { name = k, value = var.environment[k] }]
    # /metrics and /health on PORT if the worker serves them (Prometheus scrapes it like
    # the booking tasks); no load balancer, nothing reaches it from outside the VPC
    portMappings = [{ containerPort = var.port, protocol = "tcp" }]
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.this.name
        "awslogs-region"        = var.region
        "awslogs-stream-prefix" = "admitter"
      }
    }
  }])
}

resource "aws_ecs_service" "this" {
  name            = "${var.name}-admitter"
  cluster         = var.cluster_id
  task_definition = aws_ecs_task_definition.this.arn
  desired_count   = var.enabled ? 1 : 0
  launch_type     = "FARGATE"

  # private subnets; the booking tasks' security group already reaches Redis and the
  # AWS APIs, and lets Prometheus scrape :PORT
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = var.security_group_ids
    assign_public_ip = false
  }

  # a redeploy stops the old admitter before starting the new one: never two at once,
  # which would double the admission rate for a moment
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100
}
