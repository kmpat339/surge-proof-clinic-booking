variable "name" {
  type        = string
  description = "Name prefix"
}

variable "region" {
  type = string
}

variable "cluster_id" {
  type = string
}

variable "cluster_name" {
  type        = string
  description = "Cluster the discovery sidecar searches"
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "security_group_id" {
  type = string
}

variable "public" {
  type        = bool
  description = "Backup access: put Grafana/Prometheus behind the booking ALB (:3000/:9090) instead of the SSM port-forward"
}

variable "alb_arn" {
  type        = string
  description = "ALB that gets the :3000 (Grafana) and :9090 (Prometheus) listeners"
}

variable "role_arn" {
  type        = string
  description = "Task and execution role (LabRole); needs ecs:ListTasks/DescribeTasks and CloudWatch read"
}

variable "log_retention_days" {
  type = number
}

variable "booking_service_name" {
  type        = string
  description = "ECS service whose tasks Prometheus scrapes"
}

variable "extra_targets" {
  type        = list(string)
  default     = []
  description = "More services to scrape, job=service:port (e.g. the admission worker)"
}

variable "booking_port" {
  type        = number
  description = "Port the booking tasks serve /metrics on"
}

variable "prometheus_image" {
  type = string
}

variable "grafana_image" {
  type = string
}

variable "discovery_image" {
  type = string
}

variable "cpu" {
  type    = number
  default = 512
}

variable "memory" {
  type    = number
  default = 1024
}
