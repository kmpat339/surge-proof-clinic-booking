output "vpc_id" {
  value = aws_vpc.this.id
}

output "public_subnet_ids" {
  value = aws_subnet.public[*].id
}

output "private_subnet_ids" {
  value = aws_subnet.private[*].id
}

output "private_route_table_id" {
  value = aws_route_table.private.id
}

output "alb_security_group_id" {
  value = aws_security_group.alb.id
}

output "booking_security_group_id" {
  value = aws_security_group.booking.id
}

output "redis_security_group_id" {
  value = aws_security_group.redis.id
}

output "monitoring_security_group_id" {
  value = aws_security_group.monitoring.id
}
