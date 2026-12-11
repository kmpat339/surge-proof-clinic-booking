# Who can talk to whom. Rules are separate resources so later modules (Prometheus,
# Raft nodes in phase 2) can add their own rules to these groups.
#
#   internet --80--> alb --container_port--> booking --6379--> redis

resource "aws_security_group" "alb" {
  name        = "${var.name}-alb"
  description = "Booking API load balancer"
  vpc_id      = aws_vpc.this.id

  tags = { Name = "${var.name}-alb" }
}

resource "aws_vpc_security_group_ingress_rule" "alb_http" {
  for_each          = toset(var.allowed_cidrs)
  security_group_id = aws_security_group.alb.id
  cidr_ipv4         = each.value
  from_port         = 80
  to_port           = 80
  ip_protocol       = "tcp"
  description       = "HTTP to the booking API"
}

resource "aws_vpc_security_group_egress_rule" "alb_to_booking" {
  security_group_id            = aws_security_group.alb.id
  referenced_security_group_id = aws_security_group.booking.id
  from_port                    = var.container_port
  to_port                      = var.container_port
  ip_protocol                  = "tcp"
  description                  = "Forward to booking tasks and health-check them"
}

resource "aws_security_group" "booking" {
  name        = "${var.name}-booking"
  description = "Booking service tasks"
  vpc_id      = aws_vpc.this.id

  tags = { Name = "${var.name}-booking" }
}

resource "aws_vpc_security_group_ingress_rule" "booking_from_alb" {
  security_group_id            = aws_security_group.booking.id
  referenced_security_group_id = aws_security_group.alb.id
  from_port                    = var.container_port
  to_port                      = var.container_port
  ip_protocol                  = "tcp"
  description                  = "Requests and health checks from the ALB only"
}

# AWS APIs (through the NAT and gateway endpoints) and Redis
resource "aws_vpc_security_group_egress_rule" "booking_all" {
  security_group_id = aws_security_group.booking.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
  description       = "AWS APIs, Redis, Raft nodes"
}

resource "aws_security_group" "redis" {
  name        = "${var.name}-redis"
  description = "ElastiCache Redis, booking tasks only"
  vpc_id      = aws_vpc.this.id

  tags = { Name = "${var.name}-redis" }
}

resource "aws_vpc_security_group_ingress_rule" "redis_from_booking" {
  security_group_id            = aws_security_group.redis.id
  referenced_security_group_id = aws_security_group.booking.id
  from_port                    = 6379
  to_port                      = 6379
  ip_protocol                  = "tcp"
  description                  = "Redis from booking tasks"
}

# ---- monitoring (Prometheus + Grafana on Fargate)
#
#   private (default): laptop --SSM port-forward--> monitoring --container_port--> booking (/metrics)
#   monitoring_public: operator_cidrs --3000/9090--> alb --3000/9090--> monitoring

locals {
  monitoring_ports = { grafana = 3000, prometheus = 9090 }
  # one rule per (port, operator CIDR)
  operator_rules = var.monitoring_public ? { for pair in setproduct(keys(local.monitoring_ports), var.operator_cidrs) :
    "${pair[0]}-${pair[1]}" => { port = local.monitoring_ports[pair[0]], cidr = pair[1], name = pair[0] }
  } : {}
}

resource "aws_security_group" "monitoring" {
  name        = "${var.name}-monitoring"
  description = "Prometheus and Grafana task"
  vpc_id      = aws_vpc.this.id

  tags = { Name = "${var.name}-monitoring" }
}

# Grafana and Prometheus UIs: only the operator's IPs, never the whole internet
resource "aws_vpc_security_group_ingress_rule" "alb_monitoring" {
  for_each          = local.operator_rules
  security_group_id = aws_security_group.alb.id
  cidr_ipv4         = each.value.cidr
  from_port         = each.value.port
  to_port           = each.value.port
  ip_protocol       = "tcp"
  description       = "${each.value.name} UI from an operator IP"
}

resource "aws_vpc_security_group_egress_rule" "alb_to_monitoring" {
  for_each                     = var.monitoring_public ? local.monitoring_ports : {}
  security_group_id            = aws_security_group.alb.id
  referenced_security_group_id = aws_security_group.monitoring.id
  from_port                    = each.value
  to_port                      = each.value
  ip_protocol                  = "tcp"
  description                  = "Forward to ${each.key}"
}

resource "aws_vpc_security_group_ingress_rule" "monitoring_from_alb" {
  for_each                     = var.monitoring_public ? local.monitoring_ports : {}
  security_group_id            = aws_security_group.monitoring.id
  referenced_security_group_id = aws_security_group.alb.id
  from_port                    = each.value
  to_port                      = each.value
  ip_protocol                  = "tcp"
  description                  = "${each.key} from the ALB"
}

# ECS API (discovery), CloudWatch (Grafana), SSM (port-forward), ECR, and scraping the booking tasks
resource "aws_vpc_security_group_egress_rule" "monitoring_all" {
  security_group_id = aws_security_group.monitoring.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
  description       = "AWS APIs and scraping"
}

# Prometheus scrapes /metrics on every booking task directly
resource "aws_vpc_security_group_ingress_rule" "booking_from_monitoring" {
  security_group_id            = aws_security_group.booking.id
  referenced_security_group_id = aws_security_group.monitoring.id
  from_port                    = var.container_port
  to_port                      = var.container_port
  ip_protocol                  = "tcp"
  description                  = "Prometheus scrapes /metrics"
}
