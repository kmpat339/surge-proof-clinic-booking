# One VPC with a public subnet in each of three AZs. Public subnets (no NAT
# gateway, which costs $0.045/h plus data) keep a lab budget for compute;
# security groups allow only the VPC and the caller's IP in.

variable "name" { type = string }
variable "azs" { type = list(string) }
variable "allowed_cidr" { type = string }
variable "region" { type = string }

locals {
  cidr = "10.42.0.0/16"
}

resource "aws_vpc" "this" {
  cidr_block           = local.cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = var.name }
}

resource "aws_internet_gateway" "this" {
  vpc_id = aws_vpc.this.id
  tags   = { Name = var.name }
}

resource "aws_subnet" "public" {
  count                   = length(var.azs)
  vpc_id                  = aws_vpc.this.id
  availability_zone       = var.azs[count.index]
  cidr_block              = cidrsubnet(local.cidr, 4, count.index) # 10.42.0.0/20, 10.42.16.0/20, ...
  map_public_ip_on_launch = true
  tags                    = { Name = "${var.name}-${var.azs[count.index]}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.this.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.this.id
  }
  tags = { Name = var.name }
}

resource "aws_route_table_association" "public" {
  count          = length(aws_subnet.public)
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

# DynamoDB and S3 traffic stays inside AWS (free gateway endpoints), so the
# DynamoDB baseline pays no data-transfer charge either.
resource "aws_vpc_endpoint" "gateway" {
  for_each          = toset(["dynamodb", "s3"])
  vpc_id            = aws_vpc.this.id
  service_name      = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id]
  tags              = { Name = "${var.name}-${each.key}" }
}

# Everything in the stack shares one group: any member may reach any other on
# any port (Raft 7100, API 7000, binary 7200, booking 8080, metrics, Postgres).
resource "aws_security_group" "stack" {
  name        = "${var.name}-stack"
  description = "Raft nodes, booking API, load generators, monitoring and baselines"
  vpc_id      = aws_vpc.this.id
  tags        = { Name = "${var.name}-stack" }
}

resource "aws_vpc_security_group_ingress_rule" "self" {
  security_group_id            = aws_security_group.stack.id
  referenced_security_group_id = aws_security_group.stack.id
  ip_protocol                  = "-1"
  description                  = "members of the stack talk to each other"
}

resource "aws_vpc_security_group_ingress_rule" "operator" {
  for_each          = { api = 8080, grafana = 3000, raft_api = 7000, ssh = 22 }
  security_group_id = aws_security_group.stack.id
  cidr_ipv4         = var.allowed_cidr
  from_port         = each.value
  to_port           = each.value
  ip_protocol       = "tcp"
  description       = "operator: ${each.key}"
}

resource "aws_vpc_security_group_egress_rule" "all" {
  security_group_id = aws_security_group.stack.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "-1"
  description       = "pull images, reach AWS APIs"
}

output "vpc_id" { value = aws_vpc.this.id }
output "subnet_ids" { value = aws_subnet.public[*].id }
output "subnet_cidrs" { value = aws_subnet.public[*].cidr_block }
output "security_group_id" { value = aws_security_group.stack.id }
