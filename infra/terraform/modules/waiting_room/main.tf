# SQS queue behind the waiting room (Milena, E4). Standard, not FIFO: FIFO caps
# throughput (~300 msg/s per API action without high-throughput mode), a flash crowd is
# far above that, and admission order is randomized by us anyway.

resource "aws_sqs_queue" "dlq" {
  name                      = "${var.name}-waiting-room-dlq"
  message_retention_seconds = 86400 # 1 day, long enough to inspect after a run
}

resource "aws_sqs_queue" "this" {
  name                       = "${var.name}-waiting-room"
  message_retention_seconds  = var.message_retention_seconds
  visibility_timeout_seconds = var.visibility_timeout_seconds
  receive_wait_time_seconds  = 20 # long polling: fewer empty receives

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = var.max_receive_count
  })
}
