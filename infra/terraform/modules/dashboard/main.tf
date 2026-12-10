# One CloudWatch dashboard for every experiment run: ALB (what clients see), ECS (the
# servers), DynamoDB (the slot store), SQS (waiting room) and Redis (cache).
# Widgets have no x/y, so CloudWatch lays them out in order, three per row.

locals {
  alb  = ["LoadBalancer", var.alb_arn_suffix]
  tg   = ["TargetGroup", var.target_group_arn_suffix, "LoadBalancer", var.alb_arn_suffix]
  ecs  = ["ClusterName", var.cluster_name, "ServiceName", var.service_name]
  node = ["CacheClusterId", var.redis_cluster_id, "CacheNodeId", "0001"]

  # Build one line per table for a DynamoDB metric
  per_table = { for metric in [
    "ConsumedWriteCapacityUnits", "ConsumedReadCapacityUnits", "ConditionalCheckFailedRequests",
    "TransactionConflict", "WriteThrottleEvents", "ReadThrottleEvents",
    ] : metric => [for key, table in var.table_names : ["AWS/DynamoDB", metric, "TableName", table, { stat = "Sum", label = key }]]
  }

  text = <<-EOT
    ## ${var.name} booking: experiment dashboard
    **E1** throughput vs tasks: ALB requests, ECS CPU, DynamoDB capacity, throttles and the hot key (Contributor Insights on the slots table).
    **E2** each conditional-check failure is a double-booking DynamoDB prevented.
    **E4** waiting-room depth and oldest-ticket age; task count while autoscaling reacts.
    **E5** healthy hosts drop and recover; 5xx and p99 spike in the failure window. Redis panel for F4.
    ALB metrics are 1-minute; use Locust's history CSV for finer timing.
  EOT

  widgets = concat(
    [
      { type = "text", width = 24, height = 3, properties = { markdown = local.text } },

      # ---- ALB: what clients see
      { type = "metric", width = 8, height = 6, properties = {
        title = "ALB requests and errors (per minute)", region = var.region, view = "timeSeries", period = 60
        metrics = [
          concat(["AWS/ApplicationELB", "RequestCount"], local.alb, [{ stat = "Sum", label = "requests" }]),
          concat(["AWS/ApplicationELB", "HTTPCode_Target_4XX_Count"], local.alb, [{ stat = "Sum", label = "4xx (incl. 409 slot taken)" }]),
          concat(["AWS/ApplicationELB", "HTTPCode_Target_5XX_Count"], local.alb, [{ stat = "Sum", label = "5xx from tasks" }]),
          concat(["AWS/ApplicationELB", "HTTPCode_ELB_5XX_Count"], local.alb, [{ stat = "Sum", label = "5xx from ALB (no healthy task)" }]),
        ]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title = "ALB target response time (s)", region = var.region, view = "timeSeries", period = 60
        metrics = [for p in ["p50", "p95", "p99"] :
          concat(["AWS/ApplicationELB", "TargetResponseTime"], local.alb, [{ stat = p, label = p }])
        ]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title = "Healthy / unhealthy booking tasks", region = var.region, view = "timeSeries", period = 60
        metrics = [
          concat(["AWS/ApplicationELB", "HealthyHostCount"], local.tg, [{ stat = "Minimum", label = "healthy (min)" }]),
          concat(["AWS/ApplicationELB", "UnHealthyHostCount"], local.tg, [{ stat = "Maximum", label = "unhealthy (max)" }]),
        ]
      } },

      # ---- ECS: the booking servers
      { type = "metric", width = 8, height = 6, properties = {
        title = "Booking service CPU and memory (%)", region = var.region, view = "timeSeries", period = 60
        metrics = [
          concat(["AWS/ECS", "CPUUtilization"], local.ecs, [{ stat = "Average", label = "CPU avg" }]),
          concat(["AWS/ECS", "CPUUtilization"], local.ecs, [{ stat = "Maximum", label = "CPU max task" }]),
          concat(["AWS/ECS", "MemoryUtilization"], local.ecs, [{ stat = "Average", label = "memory avg" }]),
        ]
      } },
    ],
    var.container_insights ? [
      { type = "metric", width = 8, height = 6, properties = {
        title = "Booking tasks running / desired", region = var.region, view = "timeSeries", period = 60
        metrics = [
          concat(["ECS/ContainerInsights", "RunningTaskCount"], local.ecs, [{ stat = "Average", label = "running" }]),
          concat(["ECS/ContainerInsights", "DesiredTaskCount"], local.ecs, [{ stat = "Average", label = "desired" }]),
        ]
      } },
    ] : [],
    [
      # ---- DynamoDB: the slot store
      { type = "metric", width = 8, height = 6, properties = {
        title   = "DynamoDB write capacity used (per minute)", region = var.region, view = "timeSeries", period = 60
        metrics = local.per_table["ConsumedWriteCapacityUnits"]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title   = "DynamoDB read capacity used (per minute)", region = var.region, view = "timeSeries", period = 60
        metrics = local.per_table["ConsumedReadCapacityUnits"]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title   = "Conditional-check failures (double-bookings prevented)", region = var.region, view = "timeSeries", period = 60
        metrics = local.per_table["ConditionalCheckFailedRequests"]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title   = "Transaction conflicts (hold + patient record)", region = var.region, view = "timeSeries", period = 60
        metrics = local.per_table["TransactionConflict"]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title   = "DynamoDB throttles", region = var.region, view = "timeSeries", period = 60
        metrics = concat(local.per_table["WriteThrottleEvents"], local.per_table["ReadThrottleEvents"])
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title = "Slots table latency by operation (ms)", region = var.region, view = "timeSeries", period = 60
        metrics = [for op in ["GetItem", "Query", "UpdateItem", "TransactWriteItems"] :
          ["AWS/DynamoDB", "SuccessfulRequestLatency", "TableName", var.table_names["slots"], "Operation", op, { stat = "Average", label = op }]
        ]
      } },

      # ---- SQS: the waiting room
      { type = "metric", width = 8, height = 6, properties = {
        title = "Waiting room: tickets waiting / dead-lettered", region = var.region, view = "timeSeries", period = 60
        metrics = [
          ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", var.queue_name, { stat = "Maximum", label = "waiting" }],
          ["AWS/SQS", "ApproximateNumberOfMessagesNotVisible", "QueueName", var.queue_name, { stat = "Maximum", label = "being admitted" }],
          ["AWS/SQS", "ApproximateNumberOfMessagesVisible", "QueueName", var.dlq_name, { stat = "Maximum", label = "dead-lettered" }],
        ]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title   = "Waiting room: oldest ticket age (s)", region = var.region, view = "timeSeries", period = 60
        metrics = [["AWS/SQS", "ApproximateAgeOfOldestMessage", "QueueName", var.queue_name, { stat = "Maximum", label = "oldest ticket" }]]
      } },

      # ---- Redis: the slot-list cache
      { type = "metric", width = 8, height = 6, properties = {
        title = "Redis hits / misses (per minute)", region = var.region, view = "timeSeries", period = 60
        metrics = [
          concat(["AWS/ElastiCache", "CacheHits"], local.node, [{ stat = "Sum", label = "hits" }]),
          concat(["AWS/ElastiCache", "CacheMisses"], local.node, [{ stat = "Sum", label = "misses" }]),
        ]
      } },
      { type = "metric", width = 8, height = 6, properties = {
        title = "Redis CPU (%) and connections", region = var.region, view = "timeSeries", period = 60
        metrics = [
          concat(["AWS/ElastiCache", "EngineCPUUtilization"], local.node, [{ stat = "Maximum", label = "engine CPU" }]),
          concat(["AWS/ElastiCache", "CurrConnections"], local.node, [{ stat = "Maximum", label = "connections", yAxis = "right" }]),
        ]
      } },
    ],
  )
}

resource "aws_cloudwatch_dashboard" "this" {
  dashboard_name = "${var.name}-booking"
  dashboard_body = jsonencode({ widgets = local.widgets })
}
