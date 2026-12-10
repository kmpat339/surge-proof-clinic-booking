# Target-tracking autoscaling, only when enabled (E4). E1, E2 and E5 keep it off so the
# task count is fixed and results show the system, not the autoscaler.
# "requests" scales on ALB requests per task, which reacts faster than CPU (HW6: 3-6 min).

locals {
  scaling_metric = {
    cpu      = "ECSServiceAverageCPUUtilization"
    requests = "ALBRequestCountPerTarget"
  }
}

resource "aws_appautoscaling_target" "this" {
  count              = var.autoscaling_enabled ? 1 : 0
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.this.name}/${aws_ecs_service.this.name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = var.autoscaling_min
  max_capacity       = var.autoscaling_max
}

resource "aws_appautoscaling_policy" "this" {
  count              = var.autoscaling_enabled ? 1 : 0
  name               = "${var.name}-booking-${var.autoscaling_metric}"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.this[0].service_namespace
  resource_id        = aws_appautoscaling_target.this[0].resource_id
  scalable_dimension = aws_appautoscaling_target.this[0].scalable_dimension

  target_tracking_scaling_policy_configuration {
    predefined_metric_specification {
      predefined_metric_type = local.scaling_metric[var.autoscaling_metric]
      resource_label         = var.autoscaling_metric == "requests" ? "${aws_lb.this.arn_suffix}/${aws_lb_target_group.this.arn_suffix}" : null
    }
    target_value       = var.autoscaling_target
    scale_out_cooldown = var.scale_out_cooldown
    scale_in_cooldown  = var.scale_in_cooldown
  }
}
