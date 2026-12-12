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

variable "private_subnet_ids" {
  type = list(string)
}

variable "security_group_ids" {
  type        = list(string)
  description = "Needs Redis (6379) and outbound to SQS; the booking tasks' group has both"
}

variable "image" {
  type        = string
  description = "Full image reference (repo:tag)"
}

variable "role_arn" {
  type        = string
  description = "Task and execution role (LabRole)"
}

variable "environment" {
  type        = map(string)
  description = "Container env vars"
}

variable "enabled" {
  type        = bool
  description = "true = 1 task (waiting room on), false = 0 tasks"
}

variable "port" {
  type    = number
  default = 8080
}

variable "cpu" {
  type    = number
  default = 256
}

variable "memory" {
  type    = number
  default = 512
}

variable "log_retention_days" {
  type = number
}
