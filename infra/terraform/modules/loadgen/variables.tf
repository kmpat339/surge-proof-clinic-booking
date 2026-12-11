variable "name" {
  type        = string
  description = "Name prefix"
}

variable "region" {
  type = string
}

variable "vpc_id" {
  type = string
}

variable "image" {
  type        = string
  description = "Load generator image (locust/Dockerfile), e.g. <repo>:latest"
}

variable "role_arn" {
  type        = string
  description = "Task and execution role (LabRole)"
}

variable "log_retention_days" {
  type = number
}

# Fargate size of one load generator task. Locust runs one process per vCPU
# (--processes -1); one process sends roughly 4-5k requests/s.
variable "cpu" {
  type    = number
  default = 2048
}

variable "memory" {
  type    = number
  default = 4096
}
