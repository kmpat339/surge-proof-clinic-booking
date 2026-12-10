# Redis for the slot-list cache (cache-aside, Milena). One node on purpose: the
# booking write path never depends on it, and E5's F4 reboots it to show reads fall
# back to DynamoDB while bookings stay correct.

resource "aws_elasticache_subnet_group" "this" {
  name       = "${var.name}-redis"
  subnet_ids = var.subnet_ids
}

resource "aws_elasticache_cluster" "this" {
  cluster_id           = "${var.name}-redis"
  engine               = "redis"
  engine_version       = var.engine_version
  node_type            = var.node_type
  num_cache_nodes      = 1
  parameter_group_name = "default.redis${split(".", var.engine_version)[0]}"
  port                 = 6379

  subnet_group_name  = aws_elasticache_subnet_group.this.name
  security_group_ids = var.security_group_ids

  # A cache: nothing to back up, and changes apply now rather than in a maintenance window
  snapshot_retention_limit = 0
  apply_immediately        = true
}
