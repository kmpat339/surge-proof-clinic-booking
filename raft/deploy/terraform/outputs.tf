output "raft_nodes" {
  description = "RAFT_NODES: the Raft nodes' API addresses (for loadgen and the booking API)."
  value       = module.raft.raft_nodes
}

output "raft_node_ips" {
  value = { private = module.raft.private_ips, public = module.raft.public_ips }
}

output "booking_api" {
  description = "Booking API endpoints (STORE_BACKEND=raft) on the nodes."
  value       = module.raft.api_endpoints
}

output "loadgen" {
  value = { instance_ids = module.loadgen.instance_ids, public_ips = module.loadgen.public_ips }
}

output "grafana" {
  value = var.monitoring ? module.monitoring[0].grafana_url : ""
}

output "dynamodb_table" {
  value = module.baselines.dynamodb_table
}

output "aurora_url" {
  value     = module.baselines.aurora_url
  sensitive = true
}

output "rds_url" {
  value     = module.baselines.rds_url
  sensitive = true
}

output "ecr" {
  description = "Push the images here (raft/scripts/e6/push-images.sh)."
  value       = { for k, r in aws_ecr_repository.repo : k => r.repository_url }
}

output "results_bucket" {
  value = terraform_data.results_bucket.output.bucket
}

output "estimated_cost_per_hour" {
  description = "On-demand compute only (EC2 + database instances), from var.hourly_prices. Excludes EBS, data transfer and DynamoDB requests."
  value = {
    raft_nodes = 3 * lookup(var.hourly_prices, local.raft_type, 0)
    loadgen    = local.loadgen_count * lookup(var.hourly_prices, local.loadgen_type, 0)
    monitoring = var.monitoring ? lookup(var.hourly_prices, local.p.monitor_type, 0) : 0
    aurora     = var.aurora && local.aurora_class != "db.serverless" ? 2 * lookup(var.hourly_prices, local.aurora_class, 0) : 0
    rds        = var.rds ? (local.p.rds_multi_az ? 2 : 1) * lookup(var.hourly_prices, local.rds_class, 0) : 0 # Multi-AZ bills a standby
  }
}

output "raft_hourly_cost" {
  description = "What the Raft store itself costs per hour (the number for E6's cost per million bookings: loadgen -cost-hourly)."
  value       = 3 * lookup(var.hourly_prices, local.raft_type, 0)
}
