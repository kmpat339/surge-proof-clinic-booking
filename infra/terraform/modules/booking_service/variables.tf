variable "name" {
  type        = string
  description = "Name prefix"
}

variable "region" {
  type        = string
  description = "AWS region (awslogs driver)"
}

# ---- network

variable "vpc_id" {
  type = string
}

variable "public_subnet_ids" {
  type        = list(string)
  description = "Subnets for the ALB"
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Subnets for the tasks"
}

variable "alb_security_group_id" {
  type = string
}

variable "service_security_group_id" {
  type = string
}

# ---- task

variable "image" {
  type        = string
  description = "Full image reference (repo:tag)"
}

variable "cpu" {
  type        = number
  description = "Task CPU units (256 = 0.25 vCPU)"
}

variable "memory" {
  type        = number
  description = "Task memory (MiB)"
}

variable "container_port" {
  type = number
}

variable "environment" {
  type        = map(string)
  description = "Container env vars"
}

variable "stop_timeout" {
  type        = number
  description = "Seconds between SIGTERM and SIGKILL when a task stops (2-120)"

  validation {
    condition     = var.stop_timeout >= 2 && var.stop_timeout <= 120
    error_message = "Fargate allows a stop timeout of 2-120 seconds."
  }
}

variable "enable_execute_command" {
  type        = bool
  description = "Allow ECS Exec into tasks (fault injection)"
}

variable "role_arn" {
  type        = string
  description = "Task and execution role (LabRole)"
}

variable "log_retention_days" {
  type = number
}

variable "container_insights" {
  type = bool
}

# ---- service

variable "desired_count" {
  type        = number
  description = "Task count on first deploy"
}

variable "deployment_max_percent" {
  type        = number
  description = "Max running tasks during a deploy, as a percent of the task count"
}

# ---- ALB health checks

variable "health_check_path" {
  type = string
}

variable "health_check_interval" {
  type = number
}

variable "health_check_timeout" {
  type = number
}

variable "health_check_healthy_threshold" {
  type = number
}

variable "health_check_unhealthy_threshold" {
  type = number
}

variable "deregistration_delay" {
  type = number
}

# ---- autoscaling

variable "autoscaling_enabled" {
  type = bool
}

variable "autoscaling_metric" {
  type        = string
  description = "\"cpu\" or \"requests\""
}

variable "autoscaling_target" {
  type = number
}

variable "autoscaling_min" {
  type = number
}

variable "autoscaling_max" {
  type = number
}

variable "scale_out_cooldown" {
  type = number
}

variable "scale_in_cooldown" {
  type = number
}
