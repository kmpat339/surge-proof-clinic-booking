# Stateless booking servers on Fargate. All shared state lives in the slot store, so any
# task can serve any request and tasks can be added (E1) or killed (E5) freely.

resource "aws_ecs_cluster" "this" {
  name = "${var.name}-cluster"

  setting {
    name  = "containerInsights"
    value = var.container_insights ? "enabled" : "disabled"
  }
}

resource "aws_cloudwatch_log_group" "this" {
  name              = "/ecs/${var.name}-booking"
  retention_in_days = var.log_retention_days
}

resource "aws_ecs_task_definition" "this" {
  family                   = "${var.name}-booking"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = var.cpu
  memory                   = var.memory
  execution_role_arn       = var.role_arn
  task_role_arn            = var.role_arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64" # ./setup.sh builds linux/amd64
  }

  container_definitions = jsonencode([{
    name        = "booking"
    image       = var.image
    essential   = true
    stopTimeout = var.stop_timeout

    # A small init process runs as PID 1, so the server is an ordinary process that
    # fault-inject.sh can freeze (SIGSTOP) through ECS Exec; PID 1 would ignore it
    linuxParameters = { initProcessEnabled = true }

    portMappings = [{
      containerPort = var.container_port
      protocol      = "tcp"
    }]

    environment = [for k in sort(keys(var.environment)) : { name = k, value = var.environment[k] }]

    # No container health check: the ALB's check is the one E5 measures, and the image
    # may not ship a shell or wget
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        "awslogs-group"         = aws_cloudwatch_log_group.this.name
        "awslogs-region"        = var.region
        "awslogs-stream-prefix" = "booking"
      }
    }
  }])
}

resource "aws_ecs_service" "this" {
  name            = "${var.name}-booking"
  cluster         = aws_ecs_cluster.this.id
  task_definition = aws_ecs_task_definition.this.arn
  desired_count   = var.desired_count
  launch_type     = "FARGATE"

  # ECS Exec: lets fault-inject.sh freeze the server inside one task (E5 hang fault)
  enable_execute_command = var.enable_execute_command

  # Tasks land in both private subnets (both AZs); no public IPs
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [var.service_security_group_id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.this.arn
    container_name   = "booking"
    container_port   = var.container_port
  }

  # New tasks get this long before failing ALB checks count against them
  health_check_grace_period_seconds = 30

  # Rolling deploy never drops below the current count. ./setup.sh sets the max to
  # "one extra task", so tasks are replaced one at a time. A broken image rolls back
  # instead of replacing healthy tasks forever
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = var.deployment_max_percent
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  # After the first apply the count belongs to set-tasks.sh (E1) or autoscaling (E4)
  lifecycle {
    ignore_changes = [desired_count]
  }

  depends_on = [aws_lb_listener.http]
}
