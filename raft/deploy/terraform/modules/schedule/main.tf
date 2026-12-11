# Release windows: EventBridge Scheduler starts the stack's instances before
# an announced vaccine release and stops them after. Between windows the
# Raft cluster costs only its EBS volumes, which answers DynamoDB's "zero
# idle cost" advantage. (Needs the WAL on EBS: see raft_cluster.)

variable "name" { type = string }
variable "instance_ids" { type = list(string) }
variable "role_arn" { type = string }
variable "start_cron" { type = string }
variable "stop_cron" { type = string }

resource "aws_scheduler_schedule" "window" {
  for_each = {
    start = { cron = var.start_cron, api = "startInstances" }
    stop  = { cron = var.stop_cron, api = "stopInstances" }
  }
  name                = "${var.name}-${each.key}"
  schedule_expression = each.value.cron

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = "arn:aws:scheduler:::aws-sdk:ec2:${each.value.api}"
    role_arn = var.role_arn
    input    = jsonencode({ InstanceIds = var.instance_ids })
  }
}
