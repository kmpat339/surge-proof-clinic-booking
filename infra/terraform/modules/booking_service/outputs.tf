output "alb_dns_name" {
  value = aws_lb.this.dns_name
}

output "alb_arn_suffix" {
  description = "CloudWatch LoadBalancer dimension"
  value       = aws_lb.this.arn_suffix
}

output "target_group_arn" {
  value = aws_lb_target_group.this.arn
}

output "target_group_arn_suffix" {
  description = "CloudWatch TargetGroup dimension"
  value       = aws_lb_target_group.this.arn_suffix
}

output "cluster_name" {
  value = aws_ecs_cluster.this.name
}

output "service_name" {
  value = aws_ecs_service.this.name
}

output "log_group_name" {
  value = aws_cloudwatch_log_group.this.name
}

output "environment" {
  value = var.environment
}

output "alb_arn" {
  description = "Other services add their own listeners to this ALB (monitoring)"
  value       = aws_lb.this.arn
}

output "cluster_id" {
  value = aws_ecs_cluster.this.id
}
