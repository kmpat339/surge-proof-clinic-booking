output "region" {
  value = var.aws_region
}

output "alb_url" {
  description = "Base URL of the booking API"
  value       = "http://${module.booking_service.alb_dns_name}"
}

output "cluster_name" {
  value = module.booking_service.cluster_name
}

output "service_name" {
  value = module.booking_service.service_name
}

output "target_group_arn" {
  description = "Used by set-tasks.sh and fault-inject.sh to read target health"
  value       = module.booking_service.target_group_arn
}

output "log_group" {
  value = module.booking_service.log_group_name
}

output "autoscaling_enabled" {
  value = var.autoscaling_enabled
}

output "booking_repository_url" {
  value = module.ecr.repository_urls["${var.project}-booking"]
}

output "raft_node_repository_url" {
  value = module.ecr.repository_urls["${var.project}-raft-node"]
}

output "loadgen_repository_url" {
  value = module.ecr.repository_urls["${var.project}-loadgen"]
}

output "table_name" {
  description = "The slot store's table (TABLE_NAME)"
  value       = module.data.table_names["slots"]
}

output "table_names" {
  value = module.data.table_names
}

output "redis_cluster_id" {
  value = module.cache.cluster_id
}

output "redis_address" {
  description = "host:port, reachable only from the booking tasks"
  value       = module.cache.address
}

output "waiting_room_queue_url" {
  value = module.waiting_room.queue_url
}

output "monitoring_public" {
  description = "false: Grafana/Prometheus are private, open them with ./setup.sh grafana"
  value       = var.monitoring_public
}

output "grafana_url" {
  description = "Only with monitoring_public; otherwise ./setup.sh grafana opens http://localhost:3000"
  value       = var.monitoring_public ? "http://${module.booking_service.alb_dns_name}:3000" : ""
}

output "prometheus_url" {
  value = var.monitoring_public ? "http://${module.booking_service.alb_dns_name}:9090" : ""
}

output "grafana_admin_password" {
  value     = module.monitoring.grafana_admin_password
  sensitive = true
}

output "admitter_service_name" {
  value = module.admitter.service_name
}

output "waiting_room_enabled" {
  value = var.waiting_room_enabled
}

output "monitoring_service_name" {
  value = module.monitoring.service_name
}

output "operator_cidrs" {
  description = "IPs that can open Grafana and Prometheus"
  value       = var.operator_cidrs
}

output "loadgen_task_family" {
  description = "Used by ./setup.sh loadtest"
  value       = module.loadgen.task_family
}

output "loadgen_security_group_id" {
  value = module.loadgen.security_group_id
}

output "loadgen_log_group" {
  value = module.loadgen.log_group_name
}

output "loadgen_bucket" {
  description = "Where in-region runs upload their results"
  value       = module.loadgen.bucket
}

output "public_subnet_ids" {
  value = module.network.public_subnet_ids
}

output "dashboard_url" {
  value = module.dashboard.url
}

output "booking_environment" {
  description = "Env vars every booking task gets (the service contract)"
  value       = module.booking_service.environment
}
