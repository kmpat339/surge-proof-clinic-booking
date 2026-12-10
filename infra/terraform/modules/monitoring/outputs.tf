output "service_name" {
  value = aws_ecs_service.this.name
}

output "log_group_name" {
  value = aws_cloudwatch_log_group.this.name
}

output "grafana_admin_password" {
  value     = random_password.grafana.result
  sensitive = true
}
