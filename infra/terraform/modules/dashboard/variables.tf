variable "name" {
  type = string
}

variable "region" {
  type = string
}

variable "alb_arn_suffix" {
  type = string
}

variable "target_group_arn_suffix" {
  type = string
}

variable "cluster_name" {
  type = string
}

variable "service_name" {
  type = string
}

variable "container_insights" {
  type        = bool
  description = "Add the running-task panel (needs Container Insights)"
}

variable "table_names" {
  type        = map(string)
  description = "Table key => table name; must include \"slots\""
}

variable "redis_cluster_id" {
  type = string
}

variable "queue_name" {
  type = string
}

variable "dlq_name" {
  type = string
}
