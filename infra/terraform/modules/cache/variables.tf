variable "name" {
  type        = string
  description = "Name prefix"
}

variable "subnet_ids" {
  type        = list(string)
  description = "Private subnets for the cache node"
}

variable "security_group_ids" {
  type        = list(string)
  description = "Security groups (booking tasks only)"
}

variable "node_type" {
  type        = string
  description = "Cache node size"
}

variable "engine_version" {
  type        = string
  description = "Redis version, e.g. 7.1"
}
