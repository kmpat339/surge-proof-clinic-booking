# The managed databases Raft is compared with in E6, in the same VPC and AZs:
#   - DynamoDB on-demand (optionally pre-warmed: a cold table throttles surges)
#   - Aurora PostgreSQL (writer + a reader in another AZ; 6 copies over 3 AZs)
#   - RDS PostgreSQL Multi-AZ
# All three replicate across AZs, like the 3-AZ Raft cluster.

variable "name" { type = string }
variable "subnet_ids" { type = list(string) }
variable "security_group_id" { type = string }
variable "dynamodb" { type = bool }
variable "warm_write_units" { type = number }
variable "aurora" { type = bool }
variable "aurora_class" { type = string }
variable "aurora_min_acu" { type = number }
variable "aurora_max_acu" { type = number }
variable "aurora_io_optimized" { type = bool }
variable "rds" { type = bool }
variable "rds_class" { type = string }
variable "rds_multi_az" {
  type    = bool
  default = true
}

# ---------------------------------------------------------------- DynamoDB

resource "aws_dynamodb_table" "slots" {
  count        = var.dynamodb ? 1 : 0
  name         = "${var.name}-slots"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "clinic_id" # same key schema as the team's table (src/slotstore/dynamostore)
  range_key    = "slot_id"

  attribute {
    name = "clinic_id"
    type = "S"
  }
  attribute {
    name = "slot_id"
    type = "S"
  }
}

# Pre-warming (warm throughput) is set with the AWS CLI: the aws provider 5.x
# has no warm_throughput block (it arrived in 6.x). Runs where terraform runs.
data "aws_region" "here" {}

resource "terraform_data" "warm" {
  count            = var.dynamodb && var.warm_write_units > 0 ? 1 : 0
  triggers_replace = [aws_dynamodb_table.slots[0].name, var.warm_write_units]
  provisioner "local-exec" {
    command = "aws dynamodb update-table --region ${data.aws_region.here.name} --table-name ${aws_dynamodb_table.slots[0].name} --warm-throughput WriteUnitsPerSecond=${var.warm_write_units},ReadUnitsPerSecond=${max(12000, var.warm_write_units * 3)}"
  }
}

# ---------------------------------------------------------------- Postgres (Aurora / RDS)

resource "random_password" "db" {
  count   = var.aurora || var.rds ? 1 : 0
  length  = 24
  special = false
}

resource "aws_db_subnet_group" "db" {
  count      = var.aurora || var.rds ? 1 : 0
  name       = "${var.name}-db"
  subnet_ids = var.subnet_ids
}

# The newest 16.x each engine offers in this region (a pinned minor version
# disappears when AWS retires it).
data "aws_rds_engine_version" "aurora" {
  count   = var.aurora ? 1 : 0
  engine  = "aurora-postgresql"
  version = "16"
  latest  = true
}

data "aws_rds_engine_version" "postgres" {
  count   = var.rds ? 1 : 0
  engine  = "postgres"
  version = "16"
  latest  = true
}

resource "aws_rds_cluster" "aurora" {
  count                  = var.aurora ? 1 : 0
  cluster_identifier     = "${var.name}-aurora"
  engine                 = "aurora-postgresql"
  engine_version         = data.aws_rds_engine_version.aurora[0].version_actual
  database_name          = "booking"
  master_username        = "booking"
  master_password        = random_password.db[0].result
  db_subnet_group_name   = aws_db_subnet_group.db[0].name
  vpc_security_group_ids = [var.security_group_id]
  storage_type           = var.aurora_io_optimized ? "aurora-iopt1" : null
  skip_final_snapshot    = true
  apply_immediately      = true

  dynamic "serverlessv2_scaling_configuration" {
    for_each = var.aurora_class == "db.serverless" ? [1] : []
    content {
      min_capacity = var.aurora_min_acu
      max_capacity = var.aurora_max_acu
    }
  }
}

resource "aws_rds_cluster_instance" "aurora" {
  count               = var.aurora ? 2 : 0 # writer + one reader in another AZ (failover target)
  identifier          = "${var.name}-aurora-${count.index + 1}"
  cluster_identifier  = aws_rds_cluster.aurora[0].id
  instance_class      = var.aurora_class
  engine              = aws_rds_cluster.aurora[0].engine
  engine_version      = aws_rds_cluster.aurora[0].engine_version
  publicly_accessible = false
  apply_immediately   = true
}

resource "aws_db_instance" "rds" {
  count                  = var.rds ? 1 : 0
  identifier             = "${var.name}-rds"
  engine                 = "postgres"
  engine_version         = data.aws_rds_engine_version.postgres[0].version_actual
  instance_class         = var.rds_class
  allocated_storage      = 50
  storage_type           = "gp3"
  db_name                = "booking"
  username               = "booking"
  password               = random_password.db[0].result
  multi_az               = var.rds_multi_az
  db_subnet_group_name   = aws_db_subnet_group.db[0].name
  vpc_security_group_ids = [var.security_group_id]
  publicly_accessible    = false
  skip_final_snapshot    = true
  apply_immediately      = true
}

output "dynamodb_table" { value = var.dynamodb ? aws_dynamodb_table.slots[0].name : "" }

output "aurora_url" {
  value     = var.aurora ? "postgres://booking:${random_password.db[0].result}@${aws_rds_cluster.aurora[0].endpoint}:5432/booking?sslmode=require" : ""
  sensitive = true
}

output "rds_url" {
  value     = var.rds ? "postgres://booking:${random_password.db[0].result}@${aws_db_instance.rds[0].address}:5432/booking?sslmode=require" : ""
  sensitive = true
}
