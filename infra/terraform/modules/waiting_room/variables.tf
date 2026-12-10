variable "name" {
  type        = string
  description = "Name prefix"
}

variable "message_retention_seconds" {
  type        = number
  description = "How long an unadmitted ticket stays in the queue"
}

variable "visibility_timeout_seconds" {
  type        = number
  description = "Seconds a received ticket is hidden before it can be received again"
}

variable "max_receive_count" {
  type        = number
  description = "Receives before a ticket moves to the dead-letter queue"
}
