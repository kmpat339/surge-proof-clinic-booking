variable "name" {
  type        = string
  description = "Name prefix"
}

variable "region" {
  type        = string
  description = "AWS region (for the gateway endpoint service names)"
}

variable "vpc_cidr" {
  type        = string
  description = "VPC address range (/16; subnets are /24s carved from it)"
}

variable "allowed_cidrs" {
  type        = list(string)
  description = "CIDRs allowed to reach the ALB on port 80"
}

variable "container_port" {
  type        = number
  description = "Port the booking tasks listen on"
}

variable "monitoring_public" {
  type        = bool
  description = "Open the ALB to Grafana/Prometheus (backup access); false = private"
}

variable "operator_cidrs" {
  type        = list(string)
  description = "CIDRs allowed to reach Grafana (3000) and Prometheus (9090) through the ALB"
}
